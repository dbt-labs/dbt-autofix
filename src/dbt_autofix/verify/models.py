"""Data models shared across dbt-autofix verify."""

from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class Verdict(str, Enum):
    """How a node compares between the two compiles, from best to worst."""

    IDENTICAL = "identical"
    """Same SQL after masking run-specific values, or differing only in whitespace/comments. Let it go."""

    SEMANTICALLY_SAME = "semantically_same"
    """Different text, but the normalized syntax trees match. Flag: the user MAY want to look."""

    DIFFERENT = "different"
    """Not shown to be equivalent. Escalate to the user."""

    UNVERIFIABLE = "unverifiable"
    """Could not be compared (parse failure, missing SQL). Escalate to the user."""

    @property
    def rank(self) -> int:
        return _RANK[self]

    @property
    def escalate(self) -> bool:
        return self.rank >= _RANK[Verdict.DIFFERENT]

    @classmethod
    def worst(cls, *verdicts: "Verdict") -> "Verdict":
        return max(verdicts, key=lambda v: v.rank)


_RANK = {
    Verdict.IDENTICAL: 0,
    Verdict.SEMANTICALLY_SAME: 1,
    Verdict.DIFFERENT: 2,
    Verdict.UNVERIFIABLE: 3,
}


class SqlComparison(BaseModel):
    verdict: Verdict
    reasons: list[str] = Field(default_factory=list)
    diff: Optional[str] = None
    """Unified diff of the normalized SQL, only for different/unverifiable nodes."""
    relation_substitutions: list[tuple[str, str]] = Field(default_factory=list)
    """When only table locations differ: (v1 table, v2 table) pairs."""


class FieldDifference(BaseModel):
    field: str
    v1: object = None
    v2: object = None
    cosmetic: bool = False
    """True when the values only differ in quoting or case."""


class SchemaProbeResult(BaseModel):
    probe: str
    matched: Optional[bool] = None
    v1_columns: Optional[list[tuple[str, str]]] = None
    v2_columns: Optional[list[tuple[str, str]]] = None
    error: Optional[str] = None


class NodeResult(BaseModel):
    unique_id: str
    resource_type: str
    verdict: Verdict
    sql: Optional[SqlComparison] = None
    manifest_differences: list[FieldDifference] = Field(default_factory=list)
    schema_probe: Optional[SchemaProbeResult] = None
    target_dependent: list[str] = Field(default_factory=list)
    """Why this node may behave differently in prod than in the dev compile (e.g. 'target.name' in a macro)."""
    notes: list[str] = Field(default_factory=list)


class CompileRun(BaseModel):
    side: str
    command: list[str]
    exit_code: int
    wall_seconds: float
    max_rss_bytes: Optional[int] = None
    target_path: str
    log_file: str
    engine_version: Optional[str] = None


class SpeedComparison(BaseModel):
    v1_seconds: float
    v2_seconds: float
    ratio: float
    """v1_seconds / v2_seconds: above 1 means v2 is faster."""
    v1_max_rss_bytes: Optional[int] = None
    v2_max_rss_bytes: Optional[int] = None
    headline: str
    celebrate: bool = False
    regression: bool = False


class SystematicDifference(BaseModel):
    """The same change on many nodes: one cause to look at, not many."""

    field: str
    v1: object = None
    v2: object = None
    nodes: int
    suggestion: Optional[str] = None


class Summary(BaseModel):
    total: int
    counts: dict[str, int]
    escalations: int
    flagged: int
    target_dependent: int


class Report(BaseModel):
    dbt_autofix_version: str
    created_at: str
    dialect: Optional[str]
    v1_label: str
    v2_label: str
    v1_dbt_version: Optional[str] = None
    v2_dbt_version: Optional[str] = None
    compiles: list[CompileRun] = Field(default_factory=list)
    speed: Optional[SpeedComparison] = None
    summary: Summary
    project_notes: list[str] = Field(default_factory=list)
    systematic: list[SystematicDifference] = Field(default_factory=list)
    nodes: list[NodeResult]
