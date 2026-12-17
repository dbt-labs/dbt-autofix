"""End-to-end `dbt-autofix verify` run: dbt 1.10 (via uvx) vs dbt v2 on a small DuckDB project.

Skipped unless `uvx` and a dbt v2 binary named `dbt` are on PATH.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
from typer.testing import CliRunner

from dbt_autofix.verify.cli import EXIT_NEEDS_REVIEW, EXIT_OK, app

PROJECT = Path(__file__).parent / "dbt_projects_verify" / "jaffle_verify"
# duckdb<2: dbt v2 2.0.x bundles a DuckDB that cannot read files written by DuckDB 2.x.
V1_CMD = "uvx --python 3.12 --from 'dbt-core~=1.10.0' --with 'dbt-duckdb~=1.10.0' --with 'duckdb<2' dbt"


def _dbt_v2_available() -> bool:
    if not shutil.which("dbt") or not shutil.which("uvx"):
        return False
    out = subprocess.run(["dbt", "--version"], capture_output=True, text=True, check=False).stdout
    return out.strip().startswith("dbt 2")


pytestmark = pytest.mark.skipif(not _dbt_v2_available(), reason="needs uvx and a dbt v2 binary on PATH")


def _run(tmp_path: Path, monkeypatch, *args: str):
    monkeypatch.setenv("JAFFLE_VERIFY_DB", str(tmp_path / "jaffle.duckdb"))
    out = tmp_path / "out"
    result = CliRunner().invoke(
        app,
        ["run", "--v1-cmd", V1_CMD, "-p", str(PROJECT), "--profiles-dir", str(PROJECT), "--out", str(out), "-q", *args],
    )
    report = json.loads((out / "report.json").read_text()) if (out / "report.json").exists() else None
    return result, report, out


def test_dev_vs_dev_is_identical(tmp_path, monkeypatch):
    result, report, out = _run(tmp_path, monkeypatch, "--target", "dev")
    assert result.exit_code == EXIT_OK, result.output
    assert report["summary"]["counts"]["identical"] == report["summary"]["total"]
    assert report["summary"]["target_dependent"] == 1
    assert report["speed"] is not None
    assert "[" in (out / "progress.log").read_text()


def test_prod_vs_dev_escalates_prod_only_branch(tmp_path, monkeypatch):
    result, report, _ = _run(tmp_path, monkeypatch, "--v1-target", "prod", "--target", "dev", "--replace", "prod=dev")
    assert result.exit_code == EXIT_NEEDS_REVIEW, result.output
    escalated = [n["unique_id"] for n in report["nodes"] if n["verdict"] in ("different", "unverifiable")]
    assert escalated == ["model.jaffle_verify.stg_orders"]


def test_probe_checks_columns_through_dbt_v2(tmp_path, monkeypatch):
    # The probe reads columns from the warehouse, so dev's upstream tables have to exist first.
    db = tmp_path / "jaffle.duckdb"
    monkeypatch.setenv("JAFFLE_VERIFY_DB", str(db))
    for command in ("seed", "run"):
        subprocess.run(
            [
                "dbt",
                command,
                "--project-dir",
                str(PROJECT),
                "--profiles-dir",
                str(PROJECT),
                "--target",
                "dev",
                "--no-manage-state",
                "--target-path",
                str(tmp_path / "build"),
                "--log-path",
                str(tmp_path / "build_logs"),
            ],
            check=True,
            capture_output=True,
        )
    result, report, out = _run(
        tmp_path,
        monkeypatch,
        "--v1-target",
        "prod",
        "--target",
        "dev",
        "--replace",
        "prod=dev",
        "--probe",
        "--v2-arg=--no-manage-state",
        "--v2-arg=--static-analysis=off",
    )
    assert result.exit_code == EXIT_NEEDS_REVIEW, result.output
    by_id = {n["unique_id"]: n for n in report["nodes"]}
    stg_orders = by_id["model.jaffle_verify.stg_orders"]
    # Prod drops a WHERE clause: the rows differ, but the columns and types match.
    assert stg_orders["schema_probe"]["matched"] is True, stg_orders["schema_probe"]
    assert any("rows" in note for note in stg_orders["notes"])
    log = (out / "progress.log").read_text()
    assert "--static-analysis=off" in log  # dropped for run-operation, and said so
    assert "probe: done; 0 with different columns, 0 could not be checked" in log
