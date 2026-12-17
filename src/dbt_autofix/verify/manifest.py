"""Read v1 and v2 manifests and compare what each node does, beyond its SQL.

Manifests are read as plain JSON on purpose: v1 projects span manifest schema versions, and v2 adds fields
a strict schema model would reject. Only the fields below are compared.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from dbt_autofix.verify.mask import Masker
from dbt_autofix.verify.models import FieldDifference

COMPARED_RESOURCE_TYPES = {"model", "seed", "snapshot", "test", "analysis", "operation"}
# Compiled but never built: only their SQL and dependencies matter, not where or how they would materialize.
UNBUILT_RESOURCE_TYPES = {"analysis", "operation"}

# Config keys whose change alters what gets built or how. Others (v2-only bookkeeping keys, docs) are ignored.
COMPARED_CONFIG_KEYS = (
    "materialized",
    "incremental_strategy",
    "unique_key",
    "on_schema_change",
    "full_refresh",
    "enabled",
    "grants",
    "persist_docs",
    "pre-hook",
    "post-hook",
    # snapshots
    "strategy",
    "updated_at",
    "check_cols",
    "invalidate_hard_deletes",
    "hard_deletes",
    # warehouse-specific physical layout
    "partition_by",
    "cluster_by",
    "require_partition_filter",
    "partition_expiration_days",
    "transient",
    "copy_grants",
    "file_format",
    "location_root",
    "sort",
    "dist",
    "indexes",
)
COMPARED_NODE_KEYS = ("relation_name", "database", "schema", "alias")

_TARGET_DEPENDENT = re.compile(
    r"\btarget\s*\.\s*(name|schema|database|dataset|project|profile_name|type)\b|\benv_var\s*\("
)
_NAMING_MACROS = ("generate_schema_name", "generate_database_name", "generate_alias_name")


@dataclass
class Manifest:
    path: Path
    data: dict[str, Any]

    @classmethod
    def load(cls, target_path: Path) -> "Manifest":
        path = target_path / "manifest.json"
        with path.open() as f:
            return cls(path=path, data=json.load(f))

    @property
    def dbt_version(self) -> Optional[str]:
        return self.data.get("metadata", {}).get("dbt_version")

    @property
    def adapter_type(self) -> Optional[str]:
        return self.data.get("metadata", {}).get("adapter_type")

    @property
    def project_name(self) -> Optional[str]:
        name = self.data.get("metadata", {}).get("project_name")
        if name:
            return name
        packages = Counter(n.get("package_name") for n in self.data.get("nodes", {}).values())
        return packages.most_common(1)[0][0] if packages else None

    def nodes(self) -> dict[str, dict[str, Any]]:
        return {
            uid: node
            for uid, node in self.data.get("nodes", {}).items()
            if node.get("resource_type") in COMPARED_RESOURCE_TYPES
        }

    def disabled_ids(self) -> set[str]:
        return set(self.data.get("disabled", {}) or {})

    def macros(self) -> dict[str, dict[str, Any]]:
        return self.data.get("macros", {}) or {}


def _empty(value: Any) -> bool:
    return value is None or value in ([], {}, "")


# One engine may write a default value while the other leaves the key out. Both mean the same thing.
CONFIG_DEFAULTS: dict[str, Any] = {
    "on_schema_change": "ignore",
    "hard_deletes": "ignore",
    "invalidate_hard_deletes": False,
    "require_partition_filter": False,
    "copy_grants": False,
}
MATERIALIZED_DEFAULTS = {"model": "view", "seed": "seed", "snapshot": "snapshot", "test": "test"}


def _normalize(key: str, value: Any, resource_type: str = "") -> Any:
    if _empty(value):
        return None
    if key in CONFIG_DEFAULTS and value == CONFIG_DEFAULTS[key]:
        return None
    if key == "materialized" and value == MATERIALIZED_DEFAULTS.get(resource_type):
        return None
    if key == "unique_key" and isinstance(value, str):
        return [value]
    if key in ("pre-hook", "post-hook"):
        hooks = value if isinstance(value, list) else [value]
        sqls = [" ".join(str(h.get("sql", h) if isinstance(h, dict) else h).split()) for h in hooks]
        return [s for s in sqls if s] or None
    if key == "enabled" and value is True:
        return None  # enabled is the default; only an explicit False matters
    if key == "persist_docs" and isinstance(value, dict) and not any(value.values()):
        return None
    if key == "grants" and isinstance(value, dict):
        return {k: sorted(v) if isinstance(v, list) else v for k, v in value.items()} or None
    if key == "partition_by" and isinstance(value, dict):
        return _normalize_partition_by(value)
    return value


# dbt-bigquery's partition_by defaults. v2 writes them out; v1 leaves them implicit.
_PARTITION_BY_DEFAULTS = {
    "data_type": "date",
    "granularity": "day",
    "time_ingestion_partitioning": False,
    "copy_partitions": False,
}


def _normalize_partition_by(value: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, raw in value.items():
        v = raw.lower() if isinstance(raw, str) and k in ("data_type", "granularity") else raw
        if _empty(v) or _PARTITION_BY_DEFAULTS.get(k, object()) == v:
            continue
        out[k] = v
    return out


def _cosmetic(a: Any, b: Any) -> bool:
    def fold(x: Any) -> str:
        text = x if isinstance(x, str) else json.dumps(x, sort_keys=True, default=str).replace('\\"', "")
        return re.sub(r"[\"`\[\]]", "", text).casefold()

    return fold(a) == fold(b)


LOCATION_KEYS = ("relation_name", "database", "schema")


def diff_node(
    v1: dict[str, Any], v2: dict[str, Any], masker: Masker, expect_location_change: bool = False
) -> list[FieldDifference]:
    """Compare the settings that decide what gets built and how.

    With expect_location_change (v1 and v2 compiled for different targets on purpose), database, schema and
    relation differences are reported as cosmetic instead of escalated.
    """

    diffs: list[FieldDifference] = []

    def check(field: str, a: Any, b: Any) -> None:
        if isinstance(a, str):
            a = masker.rewrite_v1(a)
        elif a is not None and not isinstance(a, bool):
            a = json.loads(masker.rewrite_v1(json.dumps(a, default=str)))
        if a == b:
            return
        expected = expect_location_change and field in LOCATION_KEYS
        diffs.append(FieldDifference(field=field, v1=a, v2=b, cosmetic=expected or _cosmetic(a, b)))

    rtype = v1.get("resource_type", "")
    c1, c2 = v1.get("config") or {}, v2.get("config") or {}

    if rtype not in UNBUILT_RESOURCE_TYPES:
        for key in COMPARED_NODE_KEYS:
            check(key, _normalize(key, v1.get(key)), _normalize(key, v2.get(key)))

    for key in () if rtype in UNBUILT_RESOURCE_TYPES else COMPARED_CONFIG_KEYS:
        check(f"config.{key}", _normalize(key, c1.get(key), rtype), _normalize(key, c2.get(key), rtype))

    contract1 = bool((c1.get("contract") or {}).get("enforced"))
    contract2 = bool((c2.get("contract") or {}).get("enforced"))
    if contract1 != contract2:
        diffs.append(FieldDifference(field="config.contract.enforced", v1=contract1, v2=contract2))

    deps1 = sorted((v1.get("depends_on") or {}).get("nodes") or [])
    deps2 = sorted((v2.get("depends_on") or {}).get("nodes") or [])
    if deps1 != deps2:
        diffs.append(
            FieldDifference(
                field="depends_on.nodes",
                v1=sorted(set(deps1) - set(deps2)),
                v2=sorted(set(deps2) - set(deps1)),
            )
        )
    return diffs


def _project_macros(manifest: Manifest) -> dict[str, dict[str, Any]]:
    project = manifest.project_name
    return {uid: m for uid, m in manifest.macros().items() if m.get("package_name") == project}


def target_dependence(manifests: Iterable[Manifest]) -> tuple[dict[str, list[str]], list[str]]:
    """Find nodes whose compiled SQL depends on the target or environment.

    A dev compile never runs a node's prod-only branch, so for these nodes "identical in dev" says nothing about prod.
    Only the project's own macros are scanned: dbt's built-in macros read `target` everywhere and would flag every node.
    """

    reasons: dict[str, set[str]] = {}
    project_notes: set[str] = set()

    for manifest in manifests:
        macros = _project_macros(manifest)
        dependent_macros: dict[str, str] = {}
        for uid, macro in macros.items():
            m = _TARGET_DEPENDENT.search(macro.get("macro_sql") or "")
            if m:
                dependent_macros[uid] = m.group(0)

        # Propagate through macros calling macros.
        changed = True
        while changed:
            changed = False
            for uid, macro in macros.items():
                if uid in dependent_macros:
                    continue
                for dep in (macro.get("depends_on") or {}).get("macros") or []:
                    if dep in dependent_macros:
                        dependent_macros[uid] = f"calls {dep.split('.')[-1]}"
                        changed = True
                        break

        for uid, macro in macros.items():
            name = macro.get("name")
            if name in _NAMING_MACROS and uid in dependent_macros:
                project_notes.add(
                    f"The project overrides {name} and it depends on the target or environment, so relation names "
                    "differ between dev and prod. Use --replace to compare prod against dev."
                )

        for uid, node in manifest.nodes().items():
            found = reasons.setdefault(uid, set())
            m = _TARGET_DEPENDENT.search(node.get("raw_code") or "")
            if m:
                found.add(f"uses `{' '.join(m.group(0).split())}` directly")
            for dep in (node.get("depends_on") or {}).get("macros") or []:
                if dep in dependent_macros:
                    macro_name = dep.split(".")[-1]
                    if macro_name not in _NAMING_MACROS:
                        found.add(f"macro {macro_name} reads the target or environment")

    return {uid: sorted(r) for uid, r in reasons.items() if r}, sorted(project_notes)
