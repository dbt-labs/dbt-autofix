"""End-to-end `dbt-autofix migrate` on a small DuckDB project, with a scripted stand-in for the agent.

Real dbt v1 (via uvx) and real dbt v2 do the compiling; the "agent" is a script that applies one known fix and
approves as reviewer, so the test checks the orchestration (phases, review, checks, commits, rollback, report)
without calling a model. Skipped unless `uvx` and a dbt v2 binary named `dbt` are on PATH.
"""

import json
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from test_verify_duckdb import PROJECT, V1_CMD, _dbt_v2_available
from typer.testing import CliRunner

from dbt_autofix.main import app

pytestmark = pytest.mark.skipif(not _dbt_v2_available(), reason="needs uvx and a dbt v2 binary on PATH")

FAKE_AGENT = textwrap.dedent(
    """
    import json, sys
    from pathlib import Path

    prompt = Path(sys.argv[1]).read_text()
    mode = sys.argv[2]
    if mode == "read":
        print(json.dumps({"approve": True, "issues": []}))
        sys.exit(0)
    target = Path("models/marts/capped.sql")
    if "names relations differently" in prompt:
        print(json.dumps({"status": "expected", "summary": "JAFFLE_SUFFIX is set only in the v1 job; set it for v2."}))
    elif "model.jaffle_verify.capped" in prompt and "ORIGINAL project" in prompt:
        print(json.dumps({"status": "expected", "summary": "DuckDB casts '100' to the same decimal as 100."}))
    elif "dbt0209" in prompt and target.exists():
        target.write_text(target.read_text().replace("'100'", "100"))
        print(json.dumps({"status": "fixed", "summary": "Compare amount with a number, not a string."}))
    else:
        print(json.dumps({"status": "needs_human", "summary": "The script only knows one fix."}))
    """
)


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


@pytest.fixture
def broken_project(tmp_path, monkeypatch):
    project = tmp_path / "project"
    shutil.copytree(PROJECT, project, ignore=shutil.ignore_patterns("target", "logs", "*.duckdb"))
    # v1 accepts both of these; v2 rejects the custom key at parse time, and strict static analysis rejects least().
    schema = project / "models" / "marts" / "schema.yml"
    schema.write_text(
        schema.read_text().replace(
            "  - name: customers\n", "  - name: customers\n    config:\n      my_custom_key: 1\n", 1
        )
    )
    (project / "models" / "marts" / "capped.sql").write_text(
        "select\n  order_id,\n  least(amount, '100') as capped\nfrom {{ ref('stg_orders') }}\n"
    )
    _git(project, "init", "-q", "-b", "main")
    _git(project, "config", "user.email", "test@example.com")
    _git(project, "config", "user.name", "Test")
    _git(project, "add", "-A")
    _git(project, "commit", "-q", "-m", "broken on v2")
    (tmp_path / "fake_agent.py").write_text(FAKE_AGENT)
    monkeypatch.setenv("JAFFLE_VERIFY_DB", str(tmp_path / "jaffle.duckdb"))
    return project


def _migrate(project: Path, *extra: str, v1_cmd: str = V1_CMD):
    agent = f"{sys.executable} {project.parent / 'fake_agent.py'} {{prompt_file}} {{mode}}"
    return CliRunner().invoke(
        app,
        [
            "migrate",
            "-p",
            str(project),
            "--profiles-dir",
            str(project),
            "--v1-cmd",
            v1_cmd,
            "--v2-cmd",
            "dbt",
            "--agent-cmd",
            agent,
            "--target",
            "dev",
            "--mode",
            "straight",
            "--prod-command",
            "dbt build",
            "--no-check-prod",
            "--yes",
            *extra,
        ],
    )


def test_migrates_hands_off_with_review_and_commits(broken_project):
    result = _migrate(broken_project, "--branch", "v2-migration")
    run_dir = broken_project / ".dbt-autofix" / "migrate"
    assert result.exit_code == 0, result.output + (run_dir / "progress.log").read_text()

    state = json.loads((run_dir / "state.json").read_text())
    assert state["outcome"] == "done"
    assert state["completed_phases"] == ["autofix", "v2_compile", "verify", "static_analysis", "final_verify"]
    assert {c["phase"] for c in state["commits"]} == {"autofix", "static_analysis"}

    # Every commit is on the one local branch; main is untouched and nothing was pushed.
    assert _git(broken_project, "rev-parse", "--abbrev-ref", "HEAD").strip() == "v2-migration"
    assert _git(broken_project, "log", "--oneline", "main").count("\n") == 1
    assert "least(amount, 100) as capped" in (broken_project / "models" / "marts" / "capped.sql").read_text()
    assert "my_custom_key" in (broken_project / "models" / "marts" / "schema.yml").read_text()  # moved under meta
    assert _git(broken_project, "status", "--porcelain").strip() == ""  # the run's own files are excluded locally

    # Verify compares the migrated project on v2 with the ORIGINAL project on v1, so the agent's '100' -> 100 change
    # is caught, and it is accepted only with a reason the reviewers approved.
    assert "verify:model.jaffle_verify.capped" in state["accepted_differences"]

    log = (run_dir / "progress.log").read_text()
    assert "review round 1: approved" in log
    assert "verify final_verify-000" in log
    report = (run_dir / "MIGRATION_REPORT.md").read_text()
    assert report.startswith("# dbt v2 migration report")
    assert "Done:" in report


def test_staged_mode_pauses_after_autofix_then_resumes(broken_project):
    first = _migrate(broken_project, "--mode", "staged")
    run_dir = broken_project / ".dbt-autofix" / "migrate"
    assert first.exit_code == 0, first.output + (run_dir / "progress.log").read_text()
    state = json.loads((run_dir / "state.json").read_text())
    assert state["outcome"] == "paused"
    assert state["completed_phases"] == ["autofix"]
    assert _git(broken_project, "rev-parse", "--abbrev-ref", "HEAD").strip() == "dbt-autofix/v2-1-autofix"

    second = _migrate(broken_project)
    assert second.exit_code == 0, second.output + (run_dir / "progress.log").read_text()
    state = json.loads((run_dir / "state.json").read_text())
    assert state["outcome"] == "done"
    assert "phase autofix already done; skipping" in (run_dir / "progress.log").read_text()


def test_shared_schema_difference_is_one_task_and_unmasks_the_rest(broken_project):
    # Like a dbt v1 plugin that sets an env var the project's schema naming reads: only v1 gets the suffix.
    (broken_project / "macros" / "generate_schema_name.sql").write_text(
        "{% macro generate_schema_name(custom_schema_name, node) -%}\n"
        "{{ target.schema }}{{ env_var('JAFFLE_SUFFIX', '') }}\n"
        "{%- endmacro %}\n"
    )
    _git(broken_project, "add", "-A")
    _git(broken_project, "commit", "-q", "-m", "schema suffix from the environment")

    result = _migrate(broken_project, v1_cmd=f"env JAFFLE_SUFFIX=_main {V1_CMD}")
    run_dir = broken_project / ".dbt-autofix" / "migrate"
    assert result.exit_code == 0, result.output + (run_dir / "progress.log").read_text()
    state = json.loads((run_dir / "state.json").read_text())
    shared = [g for g in state["accepted_differences"] if g.startswith("verify-shared:schema:")]
    assert len(shared) == 1, state["accepted_differences"]
    assert state["verify_replacements"] == ["dev_main=dev"]
    # After the shared cause is accepted, the one real per-node difference still surfaces and is handled.
    assert "verify:model.jaffle_verify.capped" in state["accepted_differences"]
    log = (run_dir / "progress.log").read_text()
    assert "comparing with dev_main read as dev from now on" in log
