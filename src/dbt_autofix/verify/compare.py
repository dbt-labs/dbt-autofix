"""Compare two compiled target directories node by node and build the report."""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from dbt_autofix.verify import __version__
from dbt_autofix.verify.manifest import Manifest, diff_node, target_dependence
from dbt_autofix.verify.mask import Masker
from dbt_autofix.verify.models import (
    CompileRun,
    NodeResult,
    Report,
    SchemaProbeResult,
    SpeedComparison,
    SqlComparison,
    Summary,
    SystematicDifference,
    Verdict,
)
from dbt_autofix.verify.probe import ProbeOutcome, SchemaProbe, normalize_columns
from dbt_autofix.verify.progress import Progress
from dbt_autofix.verify.sqlcompare import compare_sql, dialect_for

PROBED_RESOURCE_TYPES = {"model", "snapshot"}

# When to tell the user about speed. Small changes are noise; only report what a person would notice.
CELEBRATE_MIN_RATIO = 2.0
CELEBRATE_MIN_FRACTION_SAVED = 0.25
CELEBRATE_MIN_SECONDS_SAVED = 10.0
REGRESSION_MIN_FRACTION = 0.20
REGRESSION_MIN_SECONDS = 5.0


SYSTEMATIC_MIN_NODES = 10
SYSTEMATIC_MIN_FRACTION = 0.05


def find_systematic(results: list[NodeResult]) -> list[SystematicDifference]:
    """Group identical build-setting changes that hit many nodes, so one cause is reported once."""

    groups: Counter[tuple[str, str, str]] = Counter()
    values: dict[tuple[str, str, str], tuple[object, object]] = {}
    for r in results:
        for d in r.manifest_differences:
            if d.cosmetic:
                continue
            key = (
                d.field,
                json.dumps(d.v1, sort_keys=True, default=str),
                json.dumps(d.v2, sort_keys=True, default=str),
            )
            groups[key] += 1
            values[key] = (d.v1, d.v2)

    threshold = max(SYSTEMATIC_MIN_NODES, int(len(results) * SYSTEMATIC_MIN_FRACTION))
    out = []

    # Tables read from a different schema on v2, counted once per node and grouped by the v1 schema:
    # deferral spreads one dev schema across many prod schemas.
    moved: Counter[str] = Counter()
    targets: dict[str, Counter[str]] = {}
    for r in results:
        if r.sql and r.sql.relation_substitutions:
            pairs = {(a.rsplit(".", 1)[0], b.rsplit(".", 1)[0]) for a, b in r.sql.relation_substitutions}
            for s1 in {p[0] for p in pairs}:
                moved[s1] += 1
            for s1, s2 in pairs:
                targets.setdefault(s1, Counter())[s2] += 1
    for s1, count in moved.most_common():
        if count < threshold:
            break
        top = [name for name, _ in targets[s1].most_common(5)]
        more = len(targets[s1]) - len(top)
        v2_desc = ", ".join(top) + (f" and {more} more" if more > 0 else "")
        out.append(
            SystematicDifference(
                field="sql.table_schema",
                v1=s1,
                v2=v2_desc,
                nodes=count,
                suggestion=(
                    f"v2 reads tables from {v2_desc} where v1 reads them from {s1}, with otherwise identical SQL. "
                    "This is usually deferral or dbt State (v2 can defer automatically). Compile both sides "
                    "with the same state, for example --v2-arg=--no-manage-state, unless this is intended."
                ),
            )
        )

    for key, count in groups.most_common():
        if count < threshold:
            break
        field = key[0]
        v1, v2 = values[key]
        suggestion = None
        if field in ("schema", "database") and isinstance(v1, str) and isinstance(v2, str):
            suggestion = (
                f"If this difference is expected, re-run with --replace {v1}={v2} to see what else differs. "
                "If it is not, check what sets the schema name on each engine (env vars, macros, plugins)."
            )
        out.append(SystematicDifference(field=field, v1=v1, v2=v2, nodes=count, suggestion=suggestion))
    return out


def compare_speed(v1: CompileRun, v2: CompileRun) -> Optional[SpeedComparison]:
    if v1.exit_code != 0 or v2.exit_code != 0 or v2.wall_seconds <= 0:
        return None
    saved = v1.wall_seconds - v2.wall_seconds
    ratio = v1.wall_seconds / v2.wall_seconds
    celebrate = ratio >= CELEBRATE_MIN_RATIO or (
        saved >= CELEBRATE_MIN_SECONDS_SAVED and saved / v1.wall_seconds >= CELEBRATE_MIN_FRACTION_SAVED
    )
    regression = -saved >= REGRESSION_MIN_SECONDS and -saved / v1.wall_seconds >= REGRESSION_MIN_FRACTION
    if celebrate:
        headline = f"v2 compiled in {v2.wall_seconds:.1f}s vs {v1.wall_seconds:.1f}s on v1: " + (
            f"{ratio:.1f}x faster" if ratio >= CELEBRATE_MIN_RATIO else f"{saved / v1.wall_seconds:.0%} faster"
        )
    elif regression:
        headline = (
            f"v2 compiled in {v2.wall_seconds:.1f}s vs {v1.wall_seconds:.1f}s on v1: "
            f"{-saved / v1.wall_seconds:.0%} slower. Worth investigating before cutover."
        )
    else:
        change = f"{abs(saved) / v1.wall_seconds:.0%} {'faster' if saved >= 0 else 'slower'}"
        headline = f"v2 compiled in {v2.wall_seconds:.1f}s vs {v1.wall_seconds:.1f}s on v1 ({change})."
    return SpeedComparison(
        v1_seconds=v1.wall_seconds,
        v2_seconds=v2.wall_seconds,
        ratio=ratio,
        v1_max_rss_bytes=v1.max_rss_bytes,
        v2_max_rss_bytes=v2.max_rss_bytes,
        headline=headline,
        celebrate=celebrate,
        regression=regression,
    )


def apply_probe(result: NodeResult, probe_name: str, v1: Optional[ProbeOutcome], v2: Optional[ProbeOutcome]) -> None:
    """Attach the probe outcome. A mismatch escalates; a probe error (missing table, permissions) never changes it."""

    probe = SchemaProbeResult(probe=probe_name)
    errors = [
        f"{side}: {'no result' if outcome is None else outcome}"
        for side, outcome in (("v1", v1), ("v2", v2))
        if outcome is None or isinstance(outcome, str)
    ]
    if errors or v1 is None or v2 is None or isinstance(v1, str) or isinstance(v2, str):
        probe.error = "; ".join(errors)[:500]
    else:
        probe.v1_columns, probe.v2_columns = normalize_columns(v1), normalize_columns(v2)
        probe.matched = probe.v1_columns == probe.v2_columns
    result.schema_probe = probe
    if probe.matched is False:
        result.verdict = Verdict.worst(result.verdict, Verdict.DIFFERENT)
        result.notes.append("output columns or types differ")
    elif probe.matched and result.verdict.escalate:
        result.notes.append("output columns and types match, so the difference is in the rows, if anywhere")


def probe_queries(
    uid: str, v1: Optional[dict], v2: Optional[dict], result: NodeResult, masker: Masker, probe_all: bool
) -> list[tuple[str, str]]:
    """The (key, SQL) pairs to probe for one node: both sides, when the node is a changed model or snapshot."""

    if v1 is None or v2 is None or result.resource_type not in PROBED_RESOURCE_TYPES:
        return []
    sql1, sql2 = v1.get("compiled_code"), v2.get("compiled_code")
    if sql1 is None or sql2 is None or (not probe_all and result.verdict == Verdict.IDENTICAL):
        return []
    return [(f"{uid}|v1", masker.rewrite_v1(sql1)), (f"{uid}|v2", sql2)]


def compare_node(
    uid: str,
    v1: Optional[dict],
    v2: Optional[dict],
    v2_disabled: set[str],
    masker: Masker,
    dialect: Optional[str],
    expect_location_change: bool = False,
) -> NodeResult:
    resource_type = (v1 or v2 or {}).get("resource_type", "unknown")

    if v2 is None:
        reason = "disabled in v2" if uid in v2_disabled else "missing in v2"
        return NodeResult(unique_id=uid, resource_type=resource_type, verdict=Verdict.DIFFERENT, notes=[reason])
    if v1 is None:
        return NodeResult(unique_id=uid, resource_type=resource_type, verdict=Verdict.DIFFERENT, notes=["new in v2"])

    result = NodeResult(unique_id=uid, resource_type=resource_type, verdict=Verdict.IDENTICAL)

    result.manifest_differences = diff_node(v1, v2, masker, expect_location_change)
    if any(not d.cosmetic for d in result.manifest_differences):
        result.verdict = Verdict.DIFFERENT
    elif result.manifest_differences:
        result.verdict = Verdict.SEMANTICALLY_SAME

    sql1, sql2 = v1.get("compiled_code"), v2.get("compiled_code")
    if sql1 is None and sql2 is None:
        if resource_type not in ("seed",):
            result.notes.append("no compiled SQL on either side")
    elif sql1 is None or sql2 is None:
        missing = "v1" if sql1 is None else "v2"
        result.sql = SqlComparison(verdict=Verdict.UNVERIFIABLE, reasons=[f"compiled SQL missing on {missing}"])
    else:
        m1, m2 = masker.mask(masker.rewrite_v1(sql1)), masker.mask(sql2)
        result.sql = compare_sql(m1, m2, dialect)

    if result.sql:
        result.verdict = Verdict.worst(result.verdict, result.sql.verdict)

    return result


def compare_targets(
    v1_target: Path,
    v2_target: Path,
    masker: Masker,
    progress: Progress,
    dialect: Optional[str] = None,
    probe: Optional[SchemaProbe] = None,
    probe_all: bool = False,
    compiles: Optional[list[CompileRun]] = None,
    v1_label: str = "v1",
    v2_label: str = "v2",
    expect_location_change: bool = False,
) -> Report:
    m1, m2 = Manifest.load(v1_target), Manifest.load(v2_target)
    dialect = dialect or dialect_for(m1.adapter_type or m2.adapter_type)
    n1, n2 = m1.nodes(), m2.nodes()
    v2_disabled = m2.disabled_ids()
    uids = sorted(set(n1) | set(n2))
    total = len(uids)
    progress.log(f"comparing {total} nodes (dialect: {dialect or 'generic'})", 0, total)

    dependent, project_notes = target_dependence([m1, m2])

    results: list[NodeResult] = []
    step = max(1, total // 10)
    for i, uid in enumerate(uids, 1):
        r = compare_node(uid, n1.get(uid), n2.get(uid), v2_disabled, masker, dialect, expect_location_change)
        r.target_dependent = dependent.get(uid, [])
        results.append(r)
        if i % step == 0 or i == total:
            progress.log("compared", i, total)

    if probe is not None:
        queries = [
            q
            for r in results
            for q in probe_queries(r.unique_id, n1.get(r.unique_id), n2.get(r.unique_id), r, masker, probe_all)
        ]
        if not queries:
            progress.log("probe: every model and snapshot is identical; nothing to check")
        else:
            progress.log(f"probe: checking output columns of {len(queries) // 2} nodes with {probe.name}")
        outcomes = probe.describe_many(queries) if queries else {}
        probed = {key for key, _ in queries}
        for r in results:
            if f"{r.unique_id}|v1" in probed:
                apply_probe(r, probe.name, outcomes.get(f"{r.unique_id}|v1"), outcomes.get(f"{r.unique_id}|v2"))
        mismatched = sum(1 for r in results if r.schema_probe and r.schema_probe.matched is False)
        failed = sum(1 for r in results if r.schema_probe and r.schema_probe.error)
        if queries:
            progress.log(f"probe: done; {mismatched} with different columns, {failed} could not be checked")

    counts = Counter(r.verdict.value for r in results)
    summary = Summary(
        total=total,
        counts={v.value: counts.get(v.value, 0) for v in Verdict},
        escalations=sum(1 for r in results if r.verdict.escalate),
        flagged=counts.get(Verdict.SEMANTICALLY_SAME.value, 0),
        target_dependent=sum(1 for r in results if r.target_dependent),
    )

    speed = None
    if compiles:
        by_side = {c.side: c for c in compiles}
        if "v1" in by_side and "v2" in by_side:
            speed = compare_speed(by_side["v1"], by_side["v2"])

    if m1.adapter_type and m2.adapter_type and m1.adapter_type != m2.adapter_type:
        project_notes.append(f"Adapter differs: v1 {m1.adapter_type}, v2 {m2.adapter_type}.")

    return Report(
        dbt_autofix_version=__version__,
        created_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        dialect=dialect,
        v1_label=v1_label,
        v2_label=v2_label,
        v1_dbt_version=m1.dbt_version,
        v2_dbt_version=m2.dbt_version,
        compiles=compiles or [],
        speed=speed,
        summary=summary,
        project_notes=project_notes,
        systematic=find_systematic(results),
        nodes=results,
    )
