"""Compile the project with each engine into its own target directory."""

from __future__ import annotations

import json
import shlex
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from dbt_autofix.verify.models import CompileRun
from dbt_autofix.verify.progress import Progress


@dataclass
class CompileSpec:
    side: str
    """'v1' or 'v2'."""
    command: str
    """How to invoke dbt for this side, e.g. "uvx --from 'dbt-core~=1.10.0' --with 'dbt-duckdb~=1.10.0' dbt"."""
    extra_args: list[str] = field(default_factory=list)


def build_command(
    spec: CompileSpec,
    project_dir: Path,
    target_path: Path,
    log_path: Path,
    profiles_dir: Optional[Path],
    target: Optional[str],
    vars_: Optional[str],
    select: Optional[str],
    exclude: Optional[str],
) -> list[str]:
    cmd = [*shlex.split(spec.command), "compile", "--project-dir", str(project_dir)]
    cmd += ["--target-path", str(target_path), "--log-path", str(log_path)]
    if profiles_dir:
        cmd += ["--profiles-dir", str(profiles_dir)]
    if target:
        cmd += ["--target", target]
    if vars_:
        cmd += ["--vars", vars_]
    if select:
        cmd += ["--select", select]
    if exclude:
        cmd += ["--exclude", exclude]
    return cmd + spec.extra_args


def run_compile(
    spec: CompileSpec,
    out_dir: Path,
    project_dir: Path,
    progress: Progress,
    profiles_dir: Optional[Path] = None,
    target: Optional[str] = None,
    vars_: Optional[str] = None,
    select: Optional[str] = None,
    exclude: Optional[str] = None,
) -> CompileRun:
    side_dir = out_dir / spec.side
    target_path = side_dir / "target"
    log_path = side_dir / "logs"
    log_path.mkdir(parents=True, exist_ok=True)
    cmd = build_command(
        spec,
        project_dir.resolve(),
        target_path.resolve(),
        log_path.resolve(),
        profiles_dir,
        target,
        vars_,
        select,
        exclude,
    )
    result_file = side_dir / "timing.json"
    log_file = side_dir / "compile.log"

    progress.log(f"{spec.side}: compiling: {shlex.join(cmd)} (output in {log_file})")
    subprocess.run(
        [sys.executable, "-m", "dbt_autofix.verify._timed", str(result_file), str(log_file), "--", *cmd],
        cwd=project_dir,
        check=True,
    )
    timing = json.loads(result_file.read_text())
    run = CompileRun(
        side=spec.side,
        command=cmd,
        exit_code=timing["exit_code"],
        wall_seconds=timing["wall_seconds"],
        max_rss_bytes=timing["max_rss_bytes"],
        target_path=str(target_path),
        log_file=str(log_file),
    )
    status = "ok" if run.exit_code == 0 else f"FAILED (exit {run.exit_code})"
    progress.log(f"{spec.side}: compile {status} in {run.wall_seconds:.1f}s")
    return run
