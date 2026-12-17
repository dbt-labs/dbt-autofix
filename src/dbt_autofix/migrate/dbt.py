"""Run dbt v1 or v2 and turn its JSON log into a list of problems the loop can group and track."""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import shutil
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

_ARROW = re.compile(r"-->\s*([^\s:]+(?:\.sql|\.yml|\.yaml|\.py|\.csv|\.md))(?::(\d+))?")
_PAREN = re.compile(r"\(((?:[\w./-]+/)?[\w.-]+\.(?:sql|yml|yaml|py|csv))\)")
_VOLATILE = re.compile(r"\d+|'[^']*'|`[^`]*`|\"[^\"]*\"")


@dataclass(frozen=True)
class Problem:
    code: str
    name: str
    message: str
    file: Optional[str] = None
    line: Optional[int] = None
    level: str = "error"

    @property
    def fingerprint(self) -> str:
        """Stable across runs: code, file and the message with numbers and quoted names folded away."""
        first = _VOLATILE.sub("_", self.message.splitlines()[0] if self.message else "")
        return hashlib.sha1(f"{self.code}|{self.file}|{first}".encode()).hexdigest()[:12]

    @property
    def group(self) -> str:
        """Problems fixed together: same error code in the same file."""
        return f"{self.code or self.name}:{self.file or '<project>'}"


@dataclass
class DbtRun:
    command: list[str]
    exit_code: int
    seconds: float
    problems: list[Problem] = field(default_factory=list)
    log_file: Optional[Path] = None

    @property
    def ok(self) -> bool:
        return self.exit_code == 0


def _file_and_line(msg: str) -> tuple[Optional[str], Optional[int]]:
    m = _ARROW.search(msg)
    if m:
        return m.group(1), int(m.group(2)) if m.group(2) else None
    m = _PAREN.search(msg)
    return (m.group(1), None) if m else (None, None)


def parse_problems(output: str, include_warnings: bool = False) -> list[Problem]:
    """Errors (and optionally warnings) from a `--log-format json` run of dbt v1 or v2."""

    problems: list[Problem] = []
    seen: set[tuple[str, str]] = set()
    levels = {"error", "warn", "warning"} if include_warnings else {"error"}
    for raw in output.splitlines():
        line = raw.strip()
        if not line.startswith("{"):
            continue
        try:
            info = json.loads(line).get("info", {})
        except (json.JSONDecodeError, AttributeError):
            continue
        level = str(info.get("level", "")).lower()
        msg = str(info.get("msg", ""))
        if level not in levels or not msg.strip():
            continue
        # v1 repeats every error in its end-of-run summary; keep one copy.
        key = (str(info.get("code", "")), msg.strip())
        if key in seen:
            continue
        seen.add(key)
        file, lineno = _file_and_line(msg)
        problems.append(
            Problem(
                code=str(info.get("code", "")),
                name=str(info.get("name", "")),
                message=msg.strip(),
                file=file,
                line=lineno,
                level=level,
            )
        )
    return [p for p in problems if not _is_summary_noise(p)]


def _is_summary_noise(p: Problem) -> bool:
    first = p.message.splitlines()[0].lower()
    return first.startswith(("encountered an error", "finished", "done.")) or "completed with" in first


@dataclass
class DbtCommand:
    """How to call one engine for this project."""

    command: str
    project_dir: Path
    profiles_dir: Optional[Path] = None
    target: Optional[str] = None
    vars_: Optional[str] = None
    extra_args: list[str] = field(default_factory=list)

    def run(self, subcommand: str, work_dir: Path, args: Optional[list[str]] = None, label: str = "") -> DbtRun:
        work_dir.mkdir(parents=True, exist_ok=True)
        cmd = [*shlex.split(self.command), subcommand, "--project-dir", str(self.project_dir)]
        cmd += ["--log-format", "json", "--target-path", str(work_dir / "target"), "--log-path", str(work_dir / "logs")]
        if self.profiles_dir:
            cmd += ["--profiles-dir", str(self.profiles_dir)]
        if self.target:
            cmd += ["--target", self.target]
        if self.vars_:
            cmd += ["--vars", self.vars_]
        cmd += [*self.extra_args, *(args or [])]
        start = time.monotonic()
        proc = subprocess.run(cmd, cwd=self.project_dir, capture_output=True, text=True, check=False)
        seconds = time.monotonic() - start
        output = proc.stdout + "\n" + proc.stderr
        log_file = work_dir / f"{label or subcommand}.log"
        log_file.write_text(output)
        problems = parse_problems(output)
        if proc.returncode != 0 and not problems:
            tail = "\n".join(output.strip().splitlines()[-15:])
            problems = [Problem(code="", name="CommandFailed", message=tail or f"exit {proc.returncode}")]
        return DbtRun(cmd, proc.returncode, seconds, problems, log_file)


def dbt_version(command: str) -> Optional[str]:
    """'1.10.4', '2.0.20', or None if the command does not run."""

    try:
        out = subprocess.run(
            [*shlex.split(command), "--version"], capture_output=True, text=True, timeout=120, check=False
        ).stdout
    except (OSError, subprocess.TimeoutExpired):
        return None
    m = re.search(r"dbt\s+(2\.\d+\.\d+\S*)", out) or re.search(r"installed:\s*(1\.\d+\.\d+\S*)", out)
    return m.group(1) if m else None


def find_v1_command(project_dir: Path) -> Optional[str]:
    """A dbt v1 near the project: its virtualenv, or a `dbt` on PATH that reports 1.x."""

    for venv in (".venv", "venv", "env"):
        for root in (project_dir, *project_dir.parents[:3]):
            candidate = root / venv / "bin" / "dbt"
            if candidate.exists() and (dbt_version(str(candidate)) or "").startswith("1."):
                return str(candidate)
    on_path = shutil.which("dbt")
    if on_path and (dbt_version(on_path) or "").startswith("1."):
        return on_path
    return None


def find_v2_command() -> Optional[str]:
    for name in ("dbt", "dbtf"):
        path = shutil.which(name)
        if path and (dbt_version(path) or "").startswith("2."):
            return path
    return None
