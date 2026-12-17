"""Compare two compiled SQL strings and classify the difference.

The ladder, cheapest first:

1. Byte-equal after masking                               -> identical
2. Token streams equal (whitespace/comments only differ)  -> identical
3. Token streams equal ignoring keyword case              -> semantically_same
4. Canonical syntax trees equal (sqlglot, adapter dialect,
   identifiers normalized and uniformly quoted)            -> semantically_same
5. Same, after sqlglot's semantics-preserving simplify    -> semantically_same
6. Anything else                                          -> different
   A parse failure on either side                         -> unverifiable

A parse failure never makes a node look the same: gaps in dialect support make the tool cautious, not wrong.
"""

from __future__ import annotations

import difflib
from decimal import Decimal, InvalidOperation
from typing import Optional

import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel, ParseError, TokenError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify_columns import quote_identifiers
from sqlglot.optimizer.simplify import simplify
from sqlglot.tokens import TokenType

from dbt_autofix.verify.models import SqlComparison, Verdict

# dbt adapter type -> sqlglot dialect.
ADAPTER_DIALECTS: dict[str, Optional[str]] = {
    "athena": "athena",
    "bigquery": "bigquery",
    "clickhouse": "clickhouse",
    "databricks": "databricks",
    "duckdb": "duckdb",
    "fabric": "tsql",
    "postgres": "postgres",
    "redshift": "redshift",
    "snowflake": "snowflake",
    "spark": "spark",
    "sqlserver": "tsql",
    "synapse": "tsql",
    "trino": "trino",
}

_LITERAL_TOKENS = {
    TokenType.STRING,
    TokenType.NATIONAL_STRING,
    TokenType.RAW_STRING,
    TokenType.HEREDOC_STRING,
    TokenType.BIT_STRING,
    TokenType.HEX_STRING,
    TokenType.BYTE_STRING,
    TokenType.NUMBER,
    TokenType.IDENTIFIER,
    TokenType.VAR,
}

MAX_DIFF_LINES = 120

# Dialects where a decimal literal (0.000058) and an exponent literal (5.8e-05) have the same type.
# In BigQuery both are FLOAT64. In Snowflake, DuckDB or Postgres the first is DECIMAL/NUMBER and the second is
# floating point, so rewriting one into the other changes the type and can change results.
SAME_TYPE_FLOAT_LITERAL_DIALECTS = {"bigquery"}


def dialect_for(adapter_type: Optional[str]) -> Optional[str]:
    if not adapter_type:
        return None
    return ADAPTER_DIALECTS.get(adapter_type.lower(), adapter_type.lower())


def _tokens(sql: str, dialect: Optional[str]) -> list[tuple[TokenType, str]]:
    return [(t.token_type, t.text) for t in sqlglot.tokenize(sql, read=dialect)]


def _keyword_folded(tokens: list[tuple[TokenType, str]]) -> list[tuple[TokenType, str]]:
    return [(tt, text if tt in _LITERAL_TOKENS else text.upper()) for tt, text in tokens]


def _identifier_folded(tokens: list[tuple[TokenType, str]]) -> list[tuple[str, str]]:
    folded = []
    for tt, text in tokens:
        if tt in (TokenType.IDENTIFIER, TokenType.VAR):
            folded.append(("ident", text.casefold()))
        elif tt in _LITERAL_TOKENS:
            folded.append((tt.name, text))
        else:
            folded.append((tt.name, text.upper()))
    return folded


def _parse(sql: str, dialect: Optional[str]) -> list[exp.Expr]:
    return [e for e in sqlglot.parse(sql, read=dialect, error_level=ErrorLevel.RAISE) if e is not None]


def _normalize_float_literals(e: exp.Expr) -> exp.Expr:
    """Rewrite non-integer numeric literals to one spelling: 5.8e-05 and 0.000058 both become 0.000058.

    Integer literals are left alone: 1e3 is a float and 1000 an integer in most dialects.
    """

    for lit in e.find_all(exp.Literal):
        text = lit.this if lit.is_number else None
        if isinstance(text, str) and any(c in text for c in ".eE"):
            try:
                lit.set("this", "F" + format(Decimal(text).normalize(), "f"))
            except InvalidOperation:
                continue
    return e


def _canonical(
    expressions: list[exp.Expr], dialect: Optional[str], simplified: bool = False, float_literals: bool = False
) -> list[str]:
    out = []
    for expression in expressions:
        e = expression.copy()
        e = normalize_identifiers(e, dialect=dialect)
        e = quote_identifiers(e, dialect=dialect, identify=True)
        if simplified:
            e = simplify(e, dialect=dialect)
        if float_literals:
            e = _normalize_float_literals(e)
        out.append(e.sql(dialect=dialect, comments=False))
    return out


def _pretty(expressions: list[exp.Expr], dialect: Optional[str]) -> str:
    parts = []
    for expression in expressions:
        e = normalize_identifiers(expression.copy(), dialect=dialect)
        parts.append(e.sql(dialect=dialect, pretty=True, comments=False))
    return ";\n".join(parts)


def _qualified(table: exp.Table) -> str:
    return ".".join(part.name for part in table.parts)


def _tables_by_name(expressions: list[exp.Expr]) -> dict[str, list[exp.Table]]:
    out: dict[str, list[exp.Table]] = {}
    for e in expressions:
        for t in e.find_all(exp.Table):
            # Only schema-qualified references: an unqualified name is usually a CTE, which can share a table's name.
            if t.name and t.args.get("db") is not None:
                out.setdefault(t.name.casefold(), []).append(t)
    return out


def relation_substitutions(
    e1: list[exp.Expr], e2: list[exp.Expr], dialect: Optional[str]
) -> Optional[list[tuple[str, str]]]:
    """If the two queries differ only in which database/schema their tables come from, return the moves.

    Matches tables by name. Returns None when other things differ too, or when a table name is ambiguous.
    """

    t1, t2 = _tables_by_name(e1), _tables_by_name(e2)
    if set(t1) != set(t2):
        return None
    source: dict[str, exp.Table] = {}
    moves: set[tuple[str, str]] = set()
    for name, tables in t1.items():
        q1 = {_qualified(t).casefold() for t in tables}
        q2 = {_qualified(t).casefold() for t in t2[name]}
        if len(q1) != 1 or len(q2) != 1:
            return None
        source[name] = tables[0]
        if q1 != q2:
            moves.add((_qualified(tables[0]), _qualified(t2[name][0])))
    if not moves:
        return None

    rewritten = [e.copy() for e in e2]
    for e in rewritten:
        for t in e.find_all(exp.Table):
            src = source.get(t.name.casefold()) if t.name and t.args.get("db") is not None else None
            if src is not None:
                for arg in ("db", "catalog"):
                    value = src.args.get(arg)
                    t.set(arg, value.copy() if value is not None else None)
    if _canonical(e1, dialect) != _canonical(rewritten, dialect):
        return None
    return sorted(moves)


def unified_diff(a: str, b: str, a_label: str = "v1", b_label: str = "v2") -> str:
    lines = list(difflib.unified_diff(a.splitlines(), b.splitlines(), a_label, b_label, lineterm="", n=2))
    if len(lines) > MAX_DIFF_LINES:
        lines = [*lines[:MAX_DIFF_LINES], f"... ({len(lines) - MAX_DIFF_LINES} more diff lines)"]
    return "\n".join(lines)


def compare_sql(v1_sql: str, v2_sql: str, dialect: Optional[str]) -> SqlComparison:
    """Classify two already-masked SQL strings."""

    if v1_sql == v2_sql:
        return SqlComparison(verdict=Verdict.IDENTICAL, reasons=["byte_equal"])

    try:
        t1, t2 = _tokens(v1_sql, dialect), _tokens(v2_sql, dialect)
    except TokenError as e:
        return SqlComparison(
            verdict=Verdict.UNVERIFIABLE,
            reasons=[f"tokenize_failed: {e}"[:300]],
            diff=unified_diff(v1_sql, v2_sql),
        )

    if t1 == t2:
        return SqlComparison(verdict=Verdict.IDENTICAL, reasons=["whitespace_or_comments_only"])
    if _keyword_folded(t1) == _keyword_folded(t2):
        return SqlComparison(verdict=Verdict.SEMANTICALLY_SAME, reasons=["keyword_case"])

    try:
        e1, e2 = _parse(v1_sql, dialect), _parse(v2_sql, dialect)
    except (ParseError, TokenError) as e:
        return SqlComparison(
            verdict=Verdict.UNVERIFIABLE,
            reasons=[f"parse_failed: {e}"[:300]],
            diff=unified_diff(v1_sql, v2_sql),
        )

    unparsed = any(isinstance(node, exp.Command) for e in (*e1, *e2) for node in e.walk())

    try:
        if _canonical(e1, dialect) == _canonical(e2, dialect):
            reasons = (
                ["identifier_quoting_or_case"]
                if _identifier_folded(t1) == _identifier_folded(t2)
                else ["normalized_syntax_equal"]
            )
            if unparsed:
                reasons.append("contains_unparsed_statement")
            return SqlComparison(verdict=Verdict.SEMANTICALLY_SAME, reasons=reasons)
        if _canonical(e1, dialect, simplified=True) == _canonical(e2, dialect, simplified=True):
            return SqlComparison(verdict=Verdict.SEMANTICALLY_SAME, reasons=["equal_after_simplify"])
        floats_only = _canonical(e1, dialect, float_literals=True) == _canonical(e2, dialect, float_literals=True)
        diff = unified_diff(_pretty(e1, dialect), _pretty(e2, dialect))
        moves = None if floats_only else relation_substitutions(e1, e2, dialect)
    except Exception as e:  # sqlglot optimizer rules can raise on unusual trees; never let that read as "same"
        return SqlComparison(
            verdict=Verdict.UNVERIFIABLE,
            reasons=[f"normalize_failed: {type(e).__name__}: {e}"[:300]],
            diff=unified_diff(v1_sql, v2_sql),
        )

    if floats_only:
        if dialect in SAME_TYPE_FLOAT_LITERAL_DIALECTS:
            return SqlComparison(verdict=Verdict.SEMANTICALLY_SAME, reasons=["float_literal_spelling"], diff=diff)
        return SqlComparison(
            verdict=Verdict.DIFFERENT,
            reasons=["only_float_literal_spelling_differs (decimal vs exponent can change the type in this dialect)"],
            diff=diff,
        )
    if moves:
        # Same logic, different source tables: the rows can still differ, so this stays escalated.
        return SqlComparison(
            verdict=Verdict.DIFFERENT,
            reasons=["only_table_locations_differ"],
            diff=diff,
            relation_substitutions=moves,
        )
    return SqlComparison(verdict=Verdict.DIFFERENT, reasons=["syntax_differs"], diff=diff)
