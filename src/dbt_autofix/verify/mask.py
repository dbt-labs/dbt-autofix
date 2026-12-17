"""Mask values that legitimately change between any two compiles (timestamps, invocation ids)."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field

# A timestamp needs a time part: a bare date like '2018-01-01' is usually a real literal and must stay visible.
_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:\s?(?:Z|UTC|[+-]\d{2}:?\d{2}))?",
)
_UUID = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")

DEFAULT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("<TIMESTAMP>", _TIMESTAMP),
    ("<UUID>", _UUID),
)


@dataclass
class Masker:
    """Masks run-specific values in both sides, and rewrites v1 names to v2 names (e.g. prod schema -> dev schema)."""

    extra_patterns: list[re.Pattern[str]] = field(default_factory=list)
    replacements: list[tuple[re.Pattern[str], str]] = field(default_factory=list)

    @classmethod
    def build(cls, extra_patterns: Iterable[str] = (), replacements: Iterable[str] = ()) -> "Masker":
        pairs = []
        for item in replacements:
            if "=" not in item:
                raise ValueError(f"Replacement must look like OLD=NEW, got {item!r}")
            old, new = item.split("=", 1)
            pairs.append((old, new))
        # Longest first so 'analytics_prod' is replaced before 'analytics'.
        pairs.sort(key=lambda p: len(p[0]), reverse=True)
        # Whole names only: 'prod' rewrites "prod" and prod.orders but not product or prod_audit.
        compiled = [(re.compile(rf"(?<![A-Za-z0-9_]){re.escape(old)}(?![A-Za-z0-9_])"), new) for old, new in pairs]
        return cls(extra_patterns=[re.compile(p) for p in extra_patterns], replacements=compiled)

    def mask(self, sql: str) -> str:
        for placeholder, pattern in DEFAULT_PATTERNS:
            sql = pattern.sub(placeholder, sql)
        for pattern in self.extra_patterns:
            sql = pattern.sub("<MASKED>", sql)
        return sql

    def rewrite_v1(self, text: str) -> str:
        """Apply OLD=NEW replacements. Only the v1 side is rewritten, so prod (v1) can be compared to dev (v2)."""
        for pattern, new in self.replacements:
            text = pattern.sub(new, text)
        return text
