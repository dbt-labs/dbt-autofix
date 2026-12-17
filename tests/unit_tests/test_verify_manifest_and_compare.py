import json
from pathlib import Path

import pytest

from dbt_autofix.verify.compare import compare_node, compare_speed, compare_targets, find_systematic
from dbt_autofix.verify.manifest import Manifest, diff_node, target_dependence
from dbt_autofix.verify.mask import Masker
from dbt_autofix.verify.models import CompileRun, Verdict
from dbt_autofix.verify.progress import Progress

MASK = Masker.build()


def node(uid="model.p.m", sql="select 1 as a", **config):
    rtype = uid.split(".")[0]
    return {
        "unique_id": uid,
        "resource_type": rtype,
        "package_name": "p",
        "relation_name": '"db"."dev"."m"',
        "database": "db",
        "schema": "dev",
        "alias": "m",
        "raw_code": "select 1 as a",
        "compiled_code": sql,
        "config": {"materialized": "table", **config},
        "depends_on": {"nodes": [], "macros": []},
    }


# --- masking ---------------------------------------------------------------------------------------------------


def test_mask_timestamps_and_uuids_but_not_dates():
    sql = "select '2026-12-16 10:11:12.123+00:00' as ts, 'a3b8f042-1e2d-4c3b-9a8e-123456789abc' as id, '2018-01-01' d"
    masked = MASK.mask(sql)
    assert "<TIMESTAMP>" in masked
    assert "<UUID>" in masked
    assert "'2018-01-01'" in masked


def test_replace_matches_whole_names_only():
    masker = Masker.build(replacements=["prod=dev"])
    assert masker.rewrite_v1('from "db"."prod"."t" join prod.x') == 'from "db"."dev"."t" join dev.x'
    assert masker.rewrite_v1("product, prod_audit") == "product, prod_audit"


def test_replace_requires_equals():
    with pytest.raises(ValueError):
        Masker.build(replacements=["prod"])


# --- manifest diff -----------------------------------------------------------------------------------------------


def test_defaults_written_by_one_engine_are_not_differences():
    v1 = node(on_schema_change="ignore", enabled=True, grants={}, persist_docs={})
    v2 = node()
    assert diff_node(v1, v2, MASK) == []


def test_seed_default_materialization_is_not_a_difference():
    v1 = node("seed.p.s", sql=None, materialized="seed")
    v2 = node("seed.p.s", sql=None)
    v2["config"].pop("materialized")
    assert diff_node(v1, v2, MASK) == []


def test_materialization_change_escalates():
    result = compare_node("model.p.m", node(), node(materialized="view"), set(), MASK, "duckdb")
    assert result.verdict == Verdict.DIFFERENT
    assert result.manifest_differences[0].field == "config.materialized"


def test_quoting_only_relation_difference_is_cosmetic():
    v2 = node()
    v2["relation_name"] = "db.dev.m"
    result = compare_node("model.p.m", node(), v2, set(), MASK, "duckdb")
    assert result.verdict == Verdict.SEMANTICALLY_SAME
    assert result.manifest_differences[0].cosmetic


def test_unique_key_string_equals_single_item_list():
    assert diff_node(node(unique_key="id"), node(unique_key=["id"]), MASK) == []


def test_hook_whitespace_is_ignored_but_content_is_not():
    v1 = node(**{"post-hook": [{"sql": "grant  select on {{ this }}", "transaction": True}]})
    v2 = node(**{"post-hook": [{"sql": "grant select on {{ this }}"}]})
    assert diff_node(v1, v2, MASK) == []
    v3 = node(**{"post-hook": [{"sql": "grant insert on {{ this }}"}]})
    assert diff_node(v1, v3, MASK)[0].field == "config.post-hook"


def test_location_change_expected_when_targets_differ():
    v1 = node()
    v1["schema"] = "prod"
    diffs = diff_node(v1, node(), MASK, expect_location_change=True)
    assert diffs
    assert all(d.cosmetic for d in diffs)
    assert not all(d.cosmetic for d in diff_node(v1, node(), MASK))


def test_dependency_change_escalates():
    v2 = node()
    v2["depends_on"]["nodes"] = ["model.p.other"]
    result = compare_node("model.p.m", node(), v2, set(), MASK, "duckdb")
    assert result.verdict == Verdict.DIFFERENT


# --- node presence ---------------------------------------------------------------------------------------------


def test_disabled_in_v2_escalates():
    result = compare_node("model.p.m", node(), None, {"model.p.m"}, MASK, "duckdb")
    assert result.verdict == Verdict.DIFFERENT
    assert result.notes == ["disabled in v2"]


def test_missing_and_new_nodes_escalate():
    assert compare_node("model.p.m", node(), None, set(), MASK, None).notes == ["missing in v2"]
    assert compare_node("model.p.m", None, node(), set(), MASK, None).notes == ["new in v2"]


def test_compiled_sql_missing_on_one_side_is_unverifiable():
    result = compare_node("model.p.m", node(), node(sql=None), set(), MASK, "duckdb")
    assert result.verdict == Verdict.UNVERIFIABLE


# --- schema probe ------------------------------------------------------------------------------------------------


class FakeProbe:
    name = "fake"

    def __init__(self, columns_by_sql=None, error=None):
        self.columns_by_sql = columns_by_sql or {}
        self.error = error
        self.calls = []

    def describe_many(self, queries):
        self.calls.append(queries)
        if self.error:
            return {key: self.error for key, _ in queries}
        return {key: self.columns_by_sql[sql] for key, sql in queries}


def _compare_pair(tmp_path, v1, v2, probe, probe_all=False):
    _manifest(tmp_path / "v1", {v1["unique_id"]: v1}, {})
    _manifest(tmp_path / "v2", {v2["unique_id"]: v2}, {})
    report = compare_targets(
        tmp_path / "v1",
        tmp_path / "v2",
        MASK,
        Progress(tmp_path / "progress.log", quiet=True),
        probe=probe,
        probe_all=probe_all,
    )
    return report.nodes[0]


def test_probe_mismatch_escalates_semantic_node(tmp_path):
    v1, v2 = node(sql="SELECT a FROM t"), node(sql="select a from t")
    probe = FakeProbe({"SELECT a FROM t": [("a", "INTEGER")], "select a from t": [("a", "BIGINT")]})
    result = _compare_pair(tmp_path, v1, v2, probe)
    assert result.verdict == Verdict.DIFFERENT
    assert result.schema_probe.matched is False
    assert "output columns or types differ" in result.notes


def test_probe_match_annotates_different_node(tmp_path):
    v1, v2 = node(sql="select a from t"), node(sql="select a from t where a > 0")
    cols = [("A", "integer")]
    probe = FakeProbe({"select a from t": cols, "select a from t where a > 0": cols})
    result = _compare_pair(tmp_path, v1, v2, probe)
    assert result.verdict == Verdict.DIFFERENT
    assert result.schema_probe.matched
    assert any("rows" in n for n in result.notes)


def test_probe_error_never_changes_verdict(tmp_path):
    v1, v2 = node(sql="SELECT a FROM t"), node(sql="select a from t")
    result = _compare_pair(tmp_path, v1, v2, FakeProbe(error="Not found"))
    assert result.verdict == Verdict.SEMANTICALLY_SAME
    assert "Not found" in result.schema_probe.error
    assert result.schema_probe.matched is None


def test_probe_skipped_for_identical_unless_probe_all(tmp_path):
    probe = FakeProbe({"select 1 as a": [("a", "INT")]})
    assert _compare_pair(tmp_path / "a", node(), node(), probe).schema_probe is None
    assert probe.calls == []
    assert _compare_pair(tmp_path / "b", node(), node(), probe, probe_all=True).schema_probe.matched


def test_probe_sends_all_nodes_in_one_call_with_v1_rewritten(tmp_path):
    masker = Masker.build(replacements=["prod=dev"])
    v1 = {f"model.p.m{i}": node(f"model.p.m{i}", sql=f"select {i} as a from prod.t") for i in range(3)}
    v2 = {f"model.p.m{i}": node(f"model.p.m{i}", sql=f"select {i} as a from dev.t where 1 = 1") for i in range(3)}
    v2["model.p.m0"] = node("model.p.m0", sql="select 0 as a from dev.t")  # identical after rewrite: not probed
    _manifest(tmp_path / "v1", v1, {})
    _manifest(tmp_path / "v2", v2, {})
    probe = FakeProbe(
        {
            sql: [("a", "int")]
            for sql in [*(f"select {i} as a from dev.t" for i in range(3)), *(n["compiled_code"] for n in v2.values())]
        }
    )
    compare_targets(tmp_path / "v1", tmp_path / "v2", masker, Progress(tmp_path / "log", quiet=True), probe=probe)
    assert len(probe.calls) == 1
    assert sorted(k for k, _ in probe.calls[0]) == ["model.p.m1|v1", "model.p.m1|v2", "model.p.m2|v1", "model.p.m2|v2"]
    assert dict(probe.calls[0])["model.p.m1|v1"] == "select 1 as a from dev.t"


# --- target dependence -------------------------------------------------------------------------------------------


def _manifest(tmp_path: Path, nodes: dict, macros: dict) -> Manifest:
    data = {
        "metadata": {"project_name": "p", "adapter_type": "duckdb", "dbt_version": "1.10.0"},
        "nodes": nodes,
        "macros": macros,
        "disabled": {},
    }
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "manifest.json").write_text(json.dumps(data))
    return Manifest.load(tmp_path)


def test_target_dependence_direct_and_through_macros(tmp_path):
    direct = node("model.p.direct")
    direct["raw_code"] = "select 1 {% if target.name == 'prod' %} where x {% endif %}"
    via_macro = node("model.p.via")
    via_macro["depends_on"]["macros"] = ["macro.p.outer"]
    plain = node("model.p.plain")
    plain["depends_on"]["macros"] = ["macro.dbt.is_incremental"]
    macros = {
        "macro.p.outer": {
            "name": "outer",
            "package_name": "p",
            "macro_sql": "{{ inner() }}",
            "depends_on": {"macros": ["macro.p.inner"]},
        },
        "macro.p.inner": {
            "name": "inner",
            "package_name": "p",
            "macro_sql": "{{ env_var('X') }}",
            "depends_on": {"macros": []},
        },
        "macro.dbt.is_incremental": {
            "name": "is_incremental",
            "package_name": "dbt",
            "macro_sql": "{{ target.name }}",
            "depends_on": {"macros": []},
        },
        "macro.p.generate_schema_name": {
            "name": "generate_schema_name",
            "package_name": "p",
            "macro_sql": "{% if target.name == 'prod' %}",
            "depends_on": {"macros": []},
        },
    }
    m = _manifest(tmp_path, {n["unique_id"]: n for n in (direct, via_macro, plain)}, macros)
    reasons, notes = target_dependence([m])
    assert "model.p.direct" in reasons
    assert reasons["model.p.via"] == ["macro outer reads the target or environment"]
    assert "model.p.plain" not in reasons  # dbt's own macros are not scanned
    assert any("generate_schema_name" in n for n in notes)


# --- speed -------------------------------------------------------------------------------------------------------


def run(side, seconds, exit_code=0):
    return CompileRun(side=side, command=[], exit_code=exit_code, wall_seconds=seconds, target_path="", log_file="")


@pytest.mark.parametrize(
    ("v1", "v2", "celebrate", "regression"),
    [
        (94.0, 3.0, True, False),  # 31x
        (4.0, 1.9, True, False),  # 2.1x on a tiny project is still a real ratio
        (60.0, 44.0, True, False),  # 27% and 16s saved
        (20.0, 14.0, False, False),  # 30% but only 6s: not worth celebrating
        (100.0, 99.0, False, False),  # 1%
        (30.0, 40.0, False, True),  # 33% and 10s slower
        (3.0, 4.0, False, False),  # 33% slower but only 1s
    ],
)
def test_speed_thresholds(v1, v2, celebrate, regression):
    speed = compare_speed(run("v1", v1), run("v2", v2))
    assert speed.celebrate is celebrate
    assert speed.regression is regression


def test_no_speed_when_a_compile_failed():
    assert compare_speed(run("v1", 10, exit_code=1), run("v2", 1)) is None


# --- end to end over two target folders --------------------------------------------------------------------------


def test_compare_targets_summary(tmp_path):
    same, quoted, changed = node("model.p.same"), node("model.p.quoted"), node("model.p.changed")
    v2_quoted = node("model.p.quoted", sql='select 1 as "a"')
    v2_changed = node("model.p.changed", sql="select 2 as a")
    m1 = tmp_path / "v1"
    m2 = tmp_path / "v2"
    _manifest(m1, {n["unique_id"]: n for n in (same, quoted, changed)}, {})
    _manifest(m2, {n["unique_id"]: n for n in (same, v2_quoted, v2_changed)}, {})
    report = compare_targets(m1, m2, MASK, Progress(tmp_path / "progress.log", quiet=True))
    assert report.summary.counts == {"identical": 1, "semantically_same": 1, "different": 1, "unverifiable": 0}
    assert report.summary.escalations == 1
    assert report.dialect == "duckdb"
    log = (tmp_path / "progress.log").read_text()
    assert "[3/3] compared" in log


# --- calibration fixes -------------------------------------------------------------------------------------------


def test_partition_by_defaults_written_by_v2_are_not_differences():
    v1 = node(partition_by={"field": "d", "granularity": "month"})
    v2 = node(
        partition_by={
            "field": "d",
            "data_type": "date",
            "granularity": "MONTH",
            "time_ingestion_partitioning": False,
            "copy_partitions": False,
        }
    )
    assert diff_node(v1, v2, MASK) == []
    v3 = node(partition_by={"field": "d", "data_type": "timestamp", "granularity": "month"})
    assert diff_node(v1, v3, MASK)[0].field == "config.partition_by"


def test_analysis_build_settings_are_not_compared():
    v1 = node("analysis.p.a", materialized="view", persist_docs={"relation": True})
    v1["relation_name"] = None
    v1["schema"] = "dev_main"
    v2 = node("analysis.p.a")
    v2["config"].pop("materialized")
    assert diff_node(v1, v2, MASK) == []


def test_systematic_difference_reported_once_with_replace_hint(tmp_path):
    results = []
    for i in range(20):
        v1 = node(f"model.p.m{i}")
        v1["schema"] = "dev_main"
        results.append(compare_node(f"model.p.m{i}", v1, node(f"model.p.m{i}"), set(), MASK, None))
    systematic = find_systematic(results)
    assert len(systematic) == 1
    assert systematic[0].field == "schema"
    assert systematic[0].nodes == 20
    assert "--replace dev_main=dev" in systematic[0].suggestion


def test_no_systematic_difference_below_threshold():
    v1 = node()
    v1["schema"] = "other"
    assert find_systematic([compare_node("model.p.m", v1, node(), set(), MASK, None)]) == []


def test_systematic_table_schema_move_suggests_state():
    results = [
        compare_node(
            f"model.p.m{i}",
            node(f"model.p.m{i}", sql="select a from `p`.`dev`.`up`"),
            node(f"model.p.m{i}", sql="select a from `p`.`prod`.`up`"),
            set(),
            MASK,
            "bigquery",
        )
        for i in range(12)
    ]
    systematic = find_systematic(results)
    assert [(d.field, d.v1, d.v2, d.nodes) for d in systematic] == [("sql.table_schema", "p.dev", "p.prod", 12)]
    assert "--no-manage-state" in systematic[0].suggestion


def test_table_moves_to_many_schemas_group_by_v1_schema():
    results = [
        compare_node(
            f"model.p.m{i}",
            node(f"model.p.m{i}", sql="select a from `p`.`dev`.`up`"),
            node(f"model.p.m{i}", sql=f"select a from `p`.`prod_{i % 4}`.`up`"),
            set(),
            MASK,
            "bigquery",
        )
        for i in range(12)
    ]
    systematic = find_systematic(results)
    assert len(systematic) == 1
    assert systematic[0].v1 == "p.dev"
    assert systematic[0].nodes == 12
    assert "p.prod_0" in systematic[0].v2
