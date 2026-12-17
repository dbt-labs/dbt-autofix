"""dbt-autofix verify: compile a project on dbt v1 and dbt v2 and say which nodes changed.

Exit codes: 0 nothing needs review, 3 some nodes need review, 2 a compile failed or the run errored.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import typer
from rich.console import Console
from rich.table import Table
from typing_extensions import Annotated

from dbt_autofix.verify.compare import compare_targets
from dbt_autofix.verify.mask import Masker
from dbt_autofix.verify.models import Report
from dbt_autofix.verify.probe import DbtProbe
from dbt_autofix.verify.progress import Progress
from dbt_autofix.verify.report import render_markdown, write_json
from dbt_autofix.verify.runner import CompileSpec, run_compile

EXIT_OK = 0
EXIT_ERROR = 2
EXIT_NEEDS_REVIEW = 3

console = Console(soft_wrap=True)
app = typer.Typer(
    help="Compare a dbt project compiled on dbt v1 and dbt v2: identical, semantically the same, or different.",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
    context_settings={"help_option_names": ["-h", "--help"]},
)

ReplaceOpt = Annotated[
    Optional[list[str]],
    typer.Option(
        "--replace",
        help="OLD=NEW text replacement applied to the v1 side before comparing, e.g. a prod schema name to the dev "
        "one. Repeatable.",
    ),
]
MaskOpt = Annotated[
    Optional[list[str]],
    typer.Option("--mask", help="Extra regex to mask on both sides before comparing. Repeatable."),
]
DialectOpt = Annotated[
    Optional[str],
    typer.Option("--dialect", help="sqlglot dialect. Defaults to the adapter type in the manifest."),
]
ProbeOpt = Annotated[
    bool,
    typer.Option(
        "--probe",
        help="Check output columns and types of nodes that are not identical, through dbt v2 and your profile. "
        "Runs dbt's model-contract query (where false limit 0): it reads no rows, but it does connect, and some "
        "warehouses wake compute for it. Upstream tables must exist in the target.",
    ),
]
ProbeAllOpt = Annotated[bool, typer.Option("--probe-all", help="Run the probe on every model, not just changed ones.")]
OutOpt = Annotated[
    Optional[Path],
    typer.Option(
        "--out",
        help="Where to write compiles, the progress log, and reports. Default: a timestamped "
        "folder under <project>/target/dbt_autofix_verify/",
    ),
]
QuietOpt = Annotated[bool, typer.Option("--quiet", "-q", help="Only print the summary.")]


def _default_out(project_dir: Path) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return project_dir / "target" / "dbt_autofix_verify" / stamp


def _finish(report: Report, out: Path, progress: Progress) -> int:
    json_path, md_path = out / "report.json", out / "report.md"
    write_json(report, json_path)
    md_path.write_text(render_markdown(report))
    progress.log(f"wrote {json_path} and {md_path}")

    s = report.summary
    table = Table(title=f"{s.total} nodes compared")
    table.add_column("Verdict")
    table.add_column("Nodes", justify="right")
    for verdict, n in s.counts.items():
        table.add_row(verdict, str(n))
    console.print(table)
    if report.speed:
        prefix = "🎉 " if report.speed.celebrate else ("⚠️  " if report.speed.regression else "")
        console.print(f"{prefix}{report.speed.headline}")
    for d in report.systematic:
        console.print(f"Systematic: {d.field} {d.v1!r} -> {d.v2!r} on {d.nodes} nodes. {d.suggestion or ''}")
    if s.target_dependent:
        console.print(f"{s.target_dependent} nodes depend on the target or environment (prod branches not checked).")
    console.print(f"Report: {md_path}")

    if any(c.exit_code != 0 for c in report.compiles):
        return EXIT_ERROR
    return EXIT_NEEDS_REVIEW if s.escalations else EXIT_OK


@app.command()
def run(
    v1_cmd: Annotated[
        str,
        typer.Option(
            "--v1-cmd",
            help="How to run dbt v1, e.g. \"uvx --from 'dbt-core~=1.10.0' --with 'dbt-duckdb~=1.10.0' dbt\" or "
            "'.venv/bin/dbt'.",
        ),
    ],
    v2_cmd: Annotated[str, typer.Option("--v2-cmd", help="How to run dbt v2.")] = "dbt",
    project_dir: Annotated[Path, typer.Option("--project-dir", "-p", help="The dbt project.")] = Path.cwd(),
    profiles_dir: Annotated[Optional[Path], typer.Option("--profiles-dir")] = None,
    target: Annotated[
        Optional[str], typer.Option("--target", "-t", help="Target for both compiles. Use a dev target.")
    ] = None,
    v1_target: Annotated[
        Optional[str],
        typer.Option("--v1-target", help="Different target for v1 only, e.g. prod, to compare prod (v1) to dev (v2)."),
    ] = None,
    vars_: Annotated[Optional[str], typer.Option("--vars")] = None,
    select: Annotated[Optional[str], typer.Option("--select", "-s")] = None,
    exclude: Annotated[Optional[str], typer.Option("--exclude")] = None,
    v1_arg: Annotated[
        Optional[list[str]], typer.Option("--v1-arg", help="Extra arg for v1 compile. Repeatable.")
    ] = None,
    v2_arg: Annotated[
        Optional[list[str]],
        typer.Option("--v2-arg", help="Extra arg for v2 compile, e.g. --v2-arg=--static-analysis=off. Repeatable."),
    ] = None,
    replace: ReplaceOpt = None,
    mask: MaskOpt = None,
    dialect: DialectOpt = None,
    probe: ProbeOpt = False,
    probe_all: ProbeAllOpt = False,
    out: OutOpt = None,
    quiet: QuietOpt = False,
) -> None:
    """Compile with both engines against the same target, then compare."""

    project_dir = project_dir.resolve()
    profiles_dir = profiles_dir.resolve() if profiles_dir else None
    out = (out or _default_out(project_dir)).resolve()
    out.mkdir(parents=True, exist_ok=True)
    progress = Progress(out / "progress.log", quiet=quiet)
    progress.log(f"dbt-autofix verify run: project {project_dir}, output {out}")

    masker = Masker.build(mask or [], replace or [])

    compiles = []
    for spec, side_target in (
        (CompileSpec("v1", v1_cmd, list(v1_arg or [])), v1_target or target),
        (CompileSpec("v2", v2_cmd, list(v2_arg or [])), target),
    ):
        compiles.append(
            run_compile(spec, out, project_dir, progress, profiles_dir, side_target, vars_, select, exclude)
        )

    failed = [c for c in compiles if c.exit_code != 0]
    if failed:
        # A failed compile leaves a parse-only manifest without compiled SQL; comparing it would be misleading.
        for c in failed:
            progress.log(f"{c.side} compile failed (exit {c.exit_code}); see {c.log_file}. Nothing compared.")
        console.print(f"Compile failed on {', '.join(c.side for c in failed)}. Logs: {out}")
        raise typer.Exit(EXIT_ERROR)

    schema_probe = (
        DbtProbe(v2_cmd, project_dir, out / "probe", progress, profiles_dir, target, vars_, list(v2_arg or []))
        if probe
        else None
    )

    report = compare_targets(
        Path(compiles[0].target_path),
        Path(compiles[1].target_path),
        masker,
        progress,
        dialect=dialect,
        probe=schema_probe,
        probe_all=probe_all,
        compiles=compiles,
        v1_label=f"v1 ({v1_target or target or 'default target'})",
        v2_label=f"v2 ({target or 'default target'})",
        expect_location_change=bool(v1_target) and v1_target != target,
    )
    raise typer.Exit(_finish(report, out, progress))


@app.command()
def compare(
    v1_target_path: Annotated[Path, typer.Argument(help="v1 target directory containing manifest.json")],
    v2_target_path: Annotated[Path, typer.Argument(help="v2 target directory containing manifest.json")],
    replace: ReplaceOpt = None,
    mask: MaskOpt = None,
    dialect: DialectOpt = None,
    probe: ProbeOpt = False,
    probe_all: ProbeAllOpt = False,
    project_dir: Annotated[
        Optional[Path], typer.Option("--project-dir", "-p", help="The dbt project. Needed with --probe.")
    ] = None,
    v2_cmd: Annotated[str, typer.Option("--v2-cmd", help="How to run dbt v2, for --probe.")] = "dbt",
    profiles_dir: Annotated[Optional[Path], typer.Option("--profiles-dir")] = None,
    target: Annotated[Optional[str], typer.Option("--target", "-t", help="Target to probe against.")] = None,
    vars_: Annotated[Optional[str], typer.Option("--vars")] = None,
    v2_arg: Annotated[
        Optional[list[str]], typer.Option("--v2-arg", help="Extra arg for dbt v2 when probing. Repeatable.")
    ] = None,
    different_targets: Annotated[
        bool,
        typer.Option(
            "--different-targets",
            help="The two folders were compiled for different targets (e.g. prod vs dev): report database/schema "
            "differences instead of escalating them.",
        ),
    ] = False,
    out: Annotated[Path, typer.Option("--out", help="Where to write the progress log and reports.")] = Path(
        "verify_report"
    ),
    quiet: QuietOpt = False,
) -> None:
    """Compare two existing target directories, e.g. a prod v1 artifact against a dev v2 compile."""

    out = out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    progress = Progress(out / "progress.log", quiet=quiet)
    schema_probe = None
    if probe:
        if project_dir is None:
            console.print("--probe needs --project-dir: the probe runs through the project's dbt v2.")
            raise typer.Exit(EXIT_ERROR)
        schema_probe = DbtProbe(
            v2_cmd,
            project_dir.resolve(),
            out / "probe",
            progress,
            profiles_dir.resolve() if profiles_dir else None,
            target,
            vars_,
            list(v2_arg or []),
        )
    report = compare_targets(
        v1_target_path,
        v2_target_path,
        Masker.build(mask or [], replace or []),
        progress,
        dialect=dialect,
        probe=schema_probe,
        probe_all=probe_all,
        expect_location_change=different_targets,
    )
    raise typer.Exit(_finish(report, out, progress))


if __name__ == "__main__":
    app()
