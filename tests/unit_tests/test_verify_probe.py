import json

from dbt_autofix.verify.probe import READY, RESULT, TEMPLATE, VAR_NAME, DbtProbe, filter_args, normalize_columns
from dbt_autofix.verify.progress import Progress

HELP = """Usage: dbt run-operation [OPTIONS] [MACRO]
      --sql <SQL>
      --vars <VARS>
      --no-manage-state
  -t, --target <TARGET>
      --target-path <TARGET_PATH>
      --write-info-schema
          Write the information schema. With --static-analysis strict, also writes column types
"""


class FakeDbt:
    """Stands in for `dbt run-operation`: answers --help, then prints results until a query in `failing`."""

    def __init__(self, failing=(), broken=False):
        self.failing = set(failing)
        self.broken = broken
        self.calls = []

    def __call__(self, cmd, cwd):
        if cmd[-1] == "--help":
            return 0, HELP
        self.calls.append(cmd)
        if self.broken:
            return 1, "error: unexpected argument '--bogus' found"
        items = json.loads(cmd[cmd.index("--vars") + 1])[VAR_NAME]
        lines = [READY]
        for key, sql in items:
            if sql in self.failing:
                lines.append(f"[error] [DbDriverFailed (dbt1308)]: table missing for {key}")
                return 1, "\n".join(lines)
            lines.append(RESULT + json.dumps({"key": key, "names": ["a"], "types": [f"int /* {sql} */"]}))
        return 0, "\n".join(lines)


def _probe(tmp_path, runner, **kwargs):
    return DbtProbe(
        command="dbt",
        project_dir=tmp_path,
        work_dir=tmp_path / "probe",
        progress=Progress(tmp_path / "progress.log", quiet=True),
        runner=runner,
        **kwargs,
    )


def test_batches_and_parses_results(tmp_path):
    fake = FakeDbt()
    queries = [(f"k{i}", f"select {i}") for i in range(10)]
    out = _probe(tmp_path, fake, batch_chars=60).describe_many(queries)
    assert set(out) == {f"k{i}" for i in range(10)}
    assert out["k3"] == [("a", "int /* select 3 */")]
    assert len(fake.calls) > 1  # split into several batches
    cmd = fake.calls[0]
    assert cmd[:4] == ["dbt", "run-operation", "--sql", TEMPLATE]
    assert str(tmp_path / "probe" / "target") in cmd


def test_failing_query_gets_its_error_and_the_rest_resume(tmp_path):
    fake = FakeDbt(failing={"select 1", "select 3"})
    out = _probe(tmp_path, fake).describe_many([(f"k{i}", f"select {i}") for i in range(5)])
    assert "table missing for k1" in out["k1"]
    assert "table missing for k3" in out["k3"]
    assert all(isinstance(out[k], list) for k in ("k0", "k2", "k4"))
    assert len(fake.calls) == 3  # one call per failure plus the last stretch, no per-query calls


def test_failure_before_any_query_marks_all_and_stops(tmp_path):
    fake = FakeDbt(broken=True)
    out = _probe(tmp_path, fake, batch_chars=30).describe_many([(f"k{i}", f"select {i}") for i in range(6)])
    assert len(fake.calls) == 1
    assert len(out) == 6
    assert all("failed before probing" in v and "--bogus" in v for v in out.values())


def test_drops_flags_run_operation_does_not_take(tmp_path):
    fake = FakeDbt()
    probe = _probe(
        tmp_path, fake, extra_args=["--static-analysis", "off", "--no-manage-state", "--static-analysis=strict"]
    )
    probe.describe_many([("k", "select 1")])
    cmd = fake.calls[0]
    assert "--no-manage-state" in cmd
    assert not any(a.startswith("--static-analysis") for a in cmd)
    assert "off" not in cmd
    assert "--static-analysis off --static-analysis=strict" in (tmp_path / "progress.log").read_text()


def test_filter_args_keeps_values_of_kept_flags():
    kept, dropped = filter_args(["--target", "dev", "--bogus", "x", "-q", "--vars={a: 1}"], {"--target", "--vars"})
    assert kept == ["--target", "dev", "-q", "--vars={a: 1}"]
    assert dropped == ["--bogus", "x"]


def test_user_vars_are_kept_alongside_the_queries(tmp_path):
    fake = FakeDbt()
    _probe(tmp_path, fake, vars_="{run_date: '2026-01-01'}", target="dev").describe_many([("k", "select '{{ x }}'")])
    cmd = fake.calls[0]
    sent = json.loads(cmd[cmd.index("--vars") + 1])
    assert sent["run_date"] == "2026-01-01"
    assert sent[VAR_NAME] == [["k", "select '{{ x }}'"]]
    assert cmd[cmd.index("--target") + 1] == "dev"


def test_no_queries_no_calls(tmp_path):
    fake = FakeDbt()
    assert _probe(tmp_path, fake).describe_many([]) == {}
    assert fake.calls == []


def test_normalize_columns():
    assert normalize_columns([("ID", "character  varying(256)")]) == [("id", "CHARACTER VARYING(256)")]
