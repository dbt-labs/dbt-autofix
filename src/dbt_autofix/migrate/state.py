"""Everything a run decided or did, saved after every step so a stopped run resumes where it left off."""

from __future__ import annotations

import os
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal, Optional

from pydantic import BaseModel, Field

from dbt_autofix.verify.models import CompileRun

PHASES = ("autofix", "v2_compile", "verify", "static_analysis", "final_verify")
Phase = Literal["autofix", "v2_compile", "verify", "static_analysis", "final_verify"]


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Answers(BaseModel):
    """The kickoff questions. Asked once, up front; the rest of the run needs no one."""

    mode: Literal["straight", "staged"] = "straight"
    dev_target: Optional[str] = None
    prod_target: Optional[str] = None
    prod_command: str = "dbt build"
    """How production runs today, e.g. 'dbt build --select tag:nightly'."""
    prod_notes: str = ""
    check_prod_compile: bool = False
    """Also compile on v2 against the prod target (read-only metadata queries)."""
    static_analysis_goal: Literal["strict", "baseline", "off"] = "strict"


class Blocked(BaseModel):
    group: str
    phase: str
    reason: str
    problems: list[str] = Field(default_factory=list)


class UpstreamIssue(BaseModel):
    group: str
    summary: str
    issue_url: Optional[str] = None


class Decision(BaseModel):
    """One reviewed answer the run reuses for every later problem it covers, instead of asking an agent again.

    It covers a problem when the error code matches (if given) and `match` appears in the problem's text (if given).
    """

    id: str
    status: Literal["needs_human", "expected"]
    code: Optional[str] = None
    match: Optional[str] = None
    reason: str
    phase: str
    source_group: str
    covered: list[str] = Field(default_factory=list)
    """Groups this decision answered without an agent call."""


class CommitRecord(BaseModel):
    sha: str
    phase: str
    group: str
    message: str
    branch: str


class State(BaseModel):
    version: int = 1
    started_at: str = Field(default_factory=now)
    updated_at: str = Field(default_factory=now)
    project_dir: str
    base_branch: str
    base_commit: str
    v1_command: str
    v2_command: str
    agent: str
    answers: Answers
    baseline: Optional[CompileRun] = None
    """dbt v1 compile of the project before any change: what every verify compares v2 against."""
    single_branch: Optional[str] = None
    """Put every commit on this one branch instead of one stacked branch per phase."""
    completed_phases: list[str] = Field(default_factory=list)
    phase_branches: dict[str, str] = Field(default_factory=dict)
    attempts: dict[str, int] = Field(default_factory=dict)
    blocked: dict[str, Blocked] = Field(default_factory=dict)
    accepted_differences: dict[str, str] = Field(default_factory=dict)
    verify_replacements: list[str] = Field(default_factory=list)
    """OLD=NEW names applied to the v1 side before comparing, from shared differences accepted after review
    (e.g. a schema suffix only v1's environment sets), so the real per-node differences show through."""
    preexisting_changes: list[str] = Field(default_factory=list)
    """Uncommitted changes outside the project when the run started: never committed, never rolled back."""
    upstream_issues: list[UpstreamIssue] = Field(default_factory=list)
    decisions: list[Decision] = Field(default_factory=list)
    """Reviewed answers that cover a whole kind of problem, reused so no agent pays to rediscover them."""
    commits: list[CommitRecord] = Field(default_factory=list)
    agent_calls: int = 0
    agent_seconds: float = 0.0
    agent_cost_usd: float = 0.0
    finished: Optional[str] = None
    outcome: Optional[str] = None

    @classmethod
    def load(cls, path: Path) -> Optional["State"]:
        return cls.model_validate_json(path.read_text()) if path.exists() else None

    def save(self, path: Path) -> None:
        self.updated_at = now()
        path.parent.mkdir(parents=True, exist_ok=True)
        # Unique per save: reviewers run in parallel, and a shared temp file would be renamed out from under one.
        tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        tmp.write_text(self.model_dump_json(indent=2))
        tmp.replace(path)
