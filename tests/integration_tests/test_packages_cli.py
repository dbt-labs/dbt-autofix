import json
from pathlib import Path

from typer.testing import CliRunner

from dbt_autofix.main import app


def test_packages_json_without_installed_packages(tmp_path: Path):
    (tmp_path / "dbt_project.yml").write_text("name: test_project\n")
    (tmp_path / "packages.yml").write_text("packages:\n  - local: ../shared\n")

    result = CliRunner().invoke(app, ["packages", "--path", str(tmp_path), "--force-upgrade", "--json"])

    assert result.exit_code == 0, result.output
    report, completion = [json.loads(line) for line in result.stdout.splitlines()]
    assert report["command"] == "packages"
    assert report["force_upgrade"] is True
    assert report["unchanged"][0]["id"] == "../shared"
    assert completion == {"mode": "complete"}
    assert "package-lock.yml" in result.stderr
    assert "No packages installed" in result.stderr


def test_packages_json_without_dependency_file(tmp_path: Path):
    result = CliRunner().invoke(app, ["packages", "--path", str(tmp_path), "--json"])

    assert json.loads(result.stdout) == {"mode": "complete"}
    assert "No package YML files found" in result.stderr
