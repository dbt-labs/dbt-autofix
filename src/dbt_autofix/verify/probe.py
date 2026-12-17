"""Tier 3: ask the warehouse what columns and types a query returns, through the project's own dbt v2.

Runs dbt's own contract check: `get_empty_subquery_sql` wraps each query as `select * from (...) where false limit 0`,
and `adapter.get_column_schema_from_query` reads the result's columns. That is the query dbt runs to enforce model
contracts, so it works on every adapter, with the user's own profile and credentials, and reads no rows. Nothing extra
is installed: the user already has dbt v2 and a working profile, or they would not be migrating.

`dbt run-operation` parses the whole project each time, so queries go in batches through `--vars`. Results stream in
order and dbt stops at the first query that fails, so the first query without a result is the one that failed; it gets
that error, and the batch resumes after it.
"""

from __future__ import annotations

import json
import re
import shlex
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional, Protocol, Union

import yaml

from dbt_autofix.verify.progress import Progress

Columns = list[tuple[str, str]]
ProbeOutcome = Union[Columns, str]
"""Columns on success, or the error text."""

VAR_NAME = "dbt_autofix_verify_probe"
READY = "DBT_AUTOFIX_VERIFY_READY"
RESULT = "DBT_AUTOFIX_VERIFY_RESULT "
# Keep each command line well under ARG_MAX (macOS: 1 MiB, including the environment).
BATCH_CHARS = 200_000

TEMPLATE = (
    "{{ print('" + READY + "') }}"
    "{% for item in var('" + VAR_NAME + "') %}"
    "{% set cols = adapter.get_column_schema_from_query(get_empty_subquery_sql(item[1])) %}"
    "{{ print('" + RESULT + "' ~ tojson({'key': item[0], "
    "'names': cols | map(attribute='name') | list, 'types': cols | map(attribute='data_type') | list})) }}"
    "{% endfor %}"
)

Runner = Callable[[list[str], Path], tuple[int, str]]


def _subprocess_runner(cmd: list[str], cwd: Path) -> tuple[int, str]:
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, check=False)
    return proc.returncode, proc.stdout + "\n" + proc.stderr


class SchemaProbe(Protocol):
    name: str

    def describe_many(self, queries: list[tuple[str, str]]) -> dict[str, ProbeOutcome]:
        """Map each key to the (column name, type) pairs its query returns, or to an error."""
        ...


def normalize_columns(columns: Columns) -> Columns:
    return [(name.casefold(), " ".join(type_.upper().split())) for name, type_ in columns]


def _flags_in_help(help_text: str) -> set[str]:
    """Flags the help defines: the ones that start an option line, not ones mentioned in a description."""
    return set(re.findall(r"^\s*(?:-\w,\s+)?(--[a-z][a-z0-9-]*)", help_text, flags=re.MULTILINE))


def filter_args(args: list[str], accepted: set[str]) -> tuple[list[str], list[str]]:
    """Keep the args `run-operation` accepts. A dropped flag takes its separate value with it."""

    kept: list[str] = []
    dropped: list[str] = []
    i = 0
    while i < len(args):
        arg = args[i]
        flag = arg.split("=", 1)[0]
        takes_next = "=" not in arg and i + 1 < len(args) and not args[i + 1].startswith("-")
        group = [arg, args[i + 1]] if takes_next else [arg]
        if not arg.startswith("--") or flag in accepted:
            kept.append(arg)
            i += 1
            continue
        dropped.extend(group)
        i += len(group)
    return kept, dropped


def _error_text(output: str) -> str:
    lines = [ln.strip() for ln in output.splitlines() if "[error]" in ln.lower() or ln.lower().startswith("error")]
    text = " | ".join(lines[:3]) or (output.strip().splitlines() or ["no output"])[-1]
    return text[:500]


def _batches(queries: list[tuple[str, str]], limit: int) -> list[list[tuple[str, str]]]:
    batches: list[list[tuple[str, str]]] = []
    current: list[tuple[str, str]] = []
    size = 0
    for key, sql in queries:
        n = len(key) + len(sql) + 8
        if current and size + n > limit:
            batches.append(current)
            current, size = [], 0
        current.append((key, sql))
        size += n
    if current:
        batches.append(current)
    return batches


@dataclass
class DbtProbe:
    command: str
    """How to run dbt v2, e.g. 'dbt'."""
    project_dir: Path
    work_dir: Path
    """Where run-operation writes its target and logs, so the project's own target/ is untouched."""
    progress: Progress
    profiles_dir: Optional[Path] = None
    target: Optional[str] = None
    vars_: Optional[str] = None
    extra_args: list[str] = field(default_factory=list)
    batch_chars: int = BATCH_CHARS
    runner: Runner = _subprocess_runner
    name: str = "dbt v2 contract check (where false limit 0)"

    def _base(self) -> list[str]:
        return [*shlex.split(self.command), "run-operation"]

    def _args(self) -> list[str]:
        code, help_text = self.runner([*self._base(), "--help"], self.project_dir)
        if code != 0:
            return list(self.extra_args)
        kept, dropped = filter_args(list(self.extra_args), _flags_in_help(help_text))
        if dropped:
            self.progress.log(f"probe: run-operation does not take {shlex.join(dropped)}; leaving it out")
        return kept

    def _vars(self, batch: list[tuple[str, str]]) -> str:
        merged: dict = {}
        if self.vars_:
            loaded = yaml.safe_load(self.vars_)
            if isinstance(loaded, dict):
                merged.update(loaded)
        merged[VAR_NAME] = [[key, sql] for key, sql in batch]
        return json.dumps(merged)

    def _command(self, batch: list[tuple[str, str]], args: list[str]) -> list[str]:
        cmd = [*self._base(), "--sql", TEMPLATE, "--vars", self._vars(batch), "--project-dir", str(self.project_dir)]
        cmd += ["--target-path", str(self.work_dir / "target"), "--log-path", str(self.work_dir / "logs")]
        if self.profiles_dir:
            cmd += ["--profiles-dir", str(self.profiles_dir)]
        if self.target:
            cmd += ["--target", self.target]
        return cmd + args

    def describe_many(self, queries: list[tuple[str, str]]) -> dict[str, ProbeOutcome]:
        outcomes: dict[str, ProbeOutcome] = {}
        if not queries:
            return outcomes
        self.work_dir.mkdir(parents=True, exist_ok=True)
        args = self._args()
        batches = _batches(queries, self.batch_chars)
        calls = 0
        for b, batch in enumerate(batches, 1):
            pending = batch
            while pending:
                calls += 1
                code, output = self.runner(self._command(pending, args), self.project_dir)
                (self.work_dir / f"run_operation_{calls}.log").write_text(output)
                if READY not in output:
                    # dbt never reached the queries (bad flag, parse error, connection): every query gets the error.
                    error = f"run-operation failed before probing: {_error_text(output)}"
                    outcomes.update({key: error for key, _ in pending})
                    for later in batches[b:]:
                        outcomes.update({key: error for key, _ in later})
                    self.progress.log(f"probe: {error}")
                    return outcomes
                printed: dict[str, Columns] = {}
                for line in output.splitlines():
                    if line.startswith(RESULT):
                        data = json.loads(line[len(RESULT) :])
                        printed[data["key"]] = list(zip(data["names"], data["types"]))
                outcomes.update(printed)
                rest = [(k, s) for k, s in pending if k not in printed]
                if not rest:
                    break
                if code == 0:
                    outcomes.update({k: "no result returned" for k, _ in rest})
                    break
                outcomes[rest[0][0]] = _error_text(output)
                pending = rest[1:]
            self.progress.log(f"probe: batch {b}/{len(batches)} done ({calls} run-operation calls so far)")
        return outcomes
