import pytest

from dbt_autofix.verify.models import Verdict
from dbt_autofix.verify.sqlcompare import compare_sql, dialect_for


@pytest.mark.parametrize(
    ("v1", "v2", "verdict", "reason"),
    [
        ("select 1", "select 1", Verdict.IDENTICAL, "byte_equal"),
        ("select a,\n  b from t", "select a, b\nfrom t", Verdict.IDENTICAL, "whitespace_or_comments_only"),
        ("select a -- note\nfrom t", "select a from t /* other */", Verdict.IDENTICAL, "whitespace_or_comments_only"),
        ("SELECT a FROM t", "select a from t", Verdict.SEMANTICALLY_SAME, "keyword_case"),
        (
            'select "a" from "db"."sch"."t"',
            "select a from db.sch.t",
            Verdict.SEMANTICALLY_SAME,
            "identifier_quoting_or_case",
        ),
        ("select a from t as x", "select a from t x", Verdict.SEMANTICALLY_SAME, "normalized_syntax_equal"),
        ("select cast(a as int) from t", "select a::int from t", Verdict.SEMANTICALLY_SAME, "normalized_syntax_equal"),
        (
            "select a from t where 1 = 1 and b > 2",
            "select a from t where b > 2",
            Verdict.SEMANTICALLY_SAME,
            "equal_after_simplify",
        ),
        ("select a from t", "select b from t", Verdict.DIFFERENT, "syntax_differs"),
        ("select a from t where b > 1", "select a from t", Verdict.DIFFERENT, "syntax_differs"),
    ],
)
def test_ladder(v1, v2, verdict, reason):
    result = compare_sql(v1, v2, "duckdb")
    assert result.verdict == verdict
    assert reason in result.reasons


def test_string_literal_whitespace_is_not_ignored():
    # Whitespace inside a string literal changes the data, so it must not read as identical.
    result = compare_sql("select 'a b' as x", "select 'a  b' as x", "duckdb")
    assert result.verdict == Verdict.DIFFERENT


def test_string_literal_case_is_not_ignored():
    result = compare_sql("select 'Completed' as s", "select 'completed' as s", "duckdb")
    assert result.verdict == Verdict.DIFFERENT


def test_quoted_identifier_case_matters_in_case_sensitive_dialect():
    # In Postgres "Foo" and foo are different columns.
    result = compare_sql('select "Foo" from t', "select foo from t", "postgres")
    assert result.verdict.escalate


def test_unparseable_sql_is_unverifiable_not_same():
    result = compare_sql("select (((a from t", "select ((( a from t where", "duckdb")
    assert result.verdict == Verdict.UNVERIFIABLE
    assert result.diff


def test_multiple_statements():
    v1 = "create table x as select 1; insert into x select 2"
    v2 = "CREATE TABLE x AS SELECT 1;\nINSERT INTO x SELECT 2"
    assert compare_sql(v1, v2, "duckdb").verdict == Verdict.SEMANTICALLY_SAME


def test_different_includes_readable_diff():
    result = compare_sql("select a from t", "select a from t where b = 1", "bigquery")
    assert result.verdict == Verdict.DIFFERENT
    assert "+WHERE" in result.diff or "+  b = 1" in result.diff


@pytest.mark.parametrize(
    ("adapter", "dialect"),
    [("snowflake", "snowflake"), ("BigQuery", "bigquery"), ("sqlserver", "tsql"), (None, None), ("newdb", "newdb")],
)
def test_dialect_for(adapter, dialect):
    assert dialect_for(adapter) == dialect


def test_only_table_locations_differ_is_named_but_still_escalated():
    v1 = "select a from `p`.`dev`.`orders` o join `p`.`dev`.`customers` c on o.id = c.id"
    v2 = "select a from `p`.`staging`.`orders` o join `p`.`dev`.`customers` c on o.id = c.id"
    result = compare_sql(v1, v2, "bigquery")
    assert result.verdict == Verdict.DIFFERENT
    assert result.reasons == ["only_table_locations_differ"]
    assert result.relation_substitutions == [("p.dev.orders", "p.staging.orders")]


def test_table_move_plus_logic_change_is_plain_syntax_difference():
    v1 = "select a from `p`.`dev`.`orders`"
    v2 = "select a from `p`.`staging`.`orders` where a > 1"
    result = compare_sql(v1, v2, "bigquery")
    assert result.reasons == ["syntax_differs"]
    assert result.relation_substitutions == []


def test_cte_sharing_a_table_name_does_not_block_table_move_detection():
    v1 = "with orders as (select * from `p`.`dev`.`orders`) select * from orders"
    v2 = "with orders as (select * from `p`.`prod`.`orders`) select * from orders"
    result = compare_sql(v1, v2, "bigquery")
    assert result.reasons == ["only_table_locations_differ"]
    assert result.relation_substitutions == [("p.dev.orders", "p.prod.orders")]


def test_float_literal_spelling_is_same_in_bigquery():
    result = compare_sql("select 5.8e-05 * x + 778 from t", "select 0.000058 * x + 778 from t", "bigquery")
    assert result.verdict == Verdict.SEMANTICALLY_SAME
    assert result.reasons == ["float_literal_spelling"]


def test_float_literal_spelling_escalates_where_types_differ():
    result = compare_sql("select 5.8e-05 * x from t", "select 0.000058 * x from t", "snowflake")
    assert result.verdict == Verdict.DIFFERENT
    assert result.reasons[0].startswith("only_float_literal_spelling_differs")


def test_integer_vs_exponent_literal_is_not_normalized():
    assert compare_sql("select 1e3 from t", "select 1000 from t", "bigquery").verdict == Verdict.DIFFERENT
