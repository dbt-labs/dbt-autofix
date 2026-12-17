"""`dbt-autofix migrate`: take a dbt v1 project to dbt v2, hands-off after a few kickoff questions."""

from __future__ import annotations

import os
import shlex
import subprocess
from pathlib import Path
from typing import Annotated, Optional

import typer
import yaml
from rich.console import Console

from dbt_autofix.migrate.agents import KNOWN_AGENTS, Agent, detect_agent
from dbt_autofix.migrate.dbt import DbtCommand, dbt_version, find_v1_command, find_v2_command
from dbt_autofix.migrate.gitops import Git
from dbt_autofix.migrate.loop import Workbench
from dbt_autofix.migrate.pipeline import Pipeline
from dbt_autofix.migrate.report import render, write
from dbt_autofix.migrate.state import Answers, State, now
from dbt_autofix.verify.progress import Progress

console = Console(soft_wrap=True)

RUN_DIR = ".dbt-autofix/migrate"
# Agent calls per problem group, roughly: implement, two reviews, sometimes a fixer and another review round,
# and some groups take more than one attempt.
CALLS_PER_GROUP = 5


def _targets(project_dir: Path, profiles_dir: Optional[Path]) -> tuple[Optional[str], list[str]]:
    """The profile's default target and all its target names, if the profile can be read."""

    try:
        project = yaml.safe_load((project_dir / "dbt_project.yml").read_text()) or {}
    except OSError:
        return None, []
    profile_name = project.get("profile")
    candidates = [profiles_dir, project_dir, Path(os.environ.get("DBT_PROFILES_DIR", "")) or None, Path.home() / ".dbt"]
    for folder in filter(None, candidates):
        path = folder / "profiles.yml"
        if not path.is_file():
            continue
        try:
            profile = (yaml.safe_load(path.read_text()) or {}).get(profile_name) or {}
        except yaml.YAMLError:
            continue
        outputs = list((profile.get("outputs") or {}).keys())
        default = profile.get("target")
        return (default if isinstance(default, str) and "{{" not in default else None), outputs
    return None, []


def _last_error(log_file: Path) -> str:
    """The most telling line of a failed dbt run: the last line that names an error."""

    try:
        lines = [ln.strip() for ln in log_file.read_text(errors="replace").splitlines() if ln.strip()]
    except OSError:
        return ""
    for line in reversed(lines):
        if "error" in line.lower() or "exception" in line.lower():
            return line[:400]
    return lines[-1][:400] if lines else ""


def _ask(question: str, default: str, yes: bool, choices: Optional[list[str]] = None) -> str:
    if yes:
        return default
    hint = f" ({'/'.join(choices)})" if choices else ""
    while True:
        answer = typer.prompt(f"{question}{hint}", default=default).strip()
        if not choices or answer in choices:
            return answer
        console.print(f"Please answer one of: {', '.join(choices)}")


def migrate(
    project_dir: Annotated[Path, typer.Option("--project-dir", "--path", "-p", help="The dbt project.")] = Path.cwd(),
    profiles_dir: Annotated[Optional[Path], typer.Option("--profiles-dir")] = None,
    v1_cmd: Annotated[
        Optional[str], typer.Option("--v1-cmd", help="How to run dbt v1. Default: the project's virtualenv, or PATH.")
    ] = None,
    v2_cmd: Annotated[
        Optional[str], typer.Option("--v2-cmd", help="How to run dbt v2. Default: `dbt` 2.x on PATH.")
    ] = None,
    agent: Annotated[
        Optional[str],
        typer.Option("--agent", help=f"Agent CLI for fixes: {', '.join(KNOWN_AGENTS)}. Default: first found."),
    ] = None,
    agent_cmd: Annotated[
        Optional[str],
        typer.Option(
            "--agent-cmd",
            help="Any other agent: a command template with {prompt_file}, {cwd} and {mode} (edit or read), "
            'e.g. "myagent --file {prompt_file}".',
        ),
    ] = None,
    model: Annotated[Optional[str], typer.Option("--model", help="Model to ask the agent CLI for.")] = None,
    mode: Annotated[Optional[str], typer.Option("--mode", help="staged or straight (asked if not given).")] = None,
    dev_target: Annotated[
        Optional[str], typer.Option("--target", "-t", help="Dev target (asked if not given).")
    ] = None,
    prod_target: Annotated[Optional[str], typer.Option("--prod-target", help="Target production runs with.")] = None,
    prod_command: Annotated[
        Optional[str], typer.Option("--prod-command", help="How production runs today, e.g. 'dbt build -s tag:daily'.")
    ] = None,
    check_prod: Annotated[
        Optional[bool],
        typer.Option("--check-prod/--no-check-prod", help="Also compile on v2 against the prod target (read-only)."),
    ] = None,
    static_analysis: Annotated[
        Optional[str], typer.Option("--static-analysis", help="Goal: strict (default), baseline, or off.")
    ] = None,
    vars_: Annotated[Optional[str], typer.Option("--vars")] = None,
    v2_arg: Annotated[
        Optional[list[str]],
        typer.Option("--v2-arg", help="Extra arg for every dbt v2 dev compile. Default: --no-manage-state."),
    ] = None,
    max_attempts: Annotated[int, typer.Option("--max-attempts", help="Attempts per problem group.")] = 3,
    agent_timeout: Annotated[int, typer.Option("--agent-timeout", help="Seconds per agent call.")] = 1800,
    branch: Annotated[
        Optional[str],
        typer.Option(
            "--branch",
            help="Put every commit on this one new local branch, instead of one stacked branch per phase.",
        ),
    ] = None,
    open_pr: Annotated[
        bool,
        typer.Option(
            "--open-pr",
            help="At the end, push and open draft PRs with gh. Off by default: the run only commits to local "
            "branches and never pushes.",
        ),
    ] = False,
    yes: Annotated[
        bool, typer.Option("--yes", "-y", help="Take defaults for unanswered questions; do not ask.")
    ] = False,
    restart: Annotated[bool, typer.Option("--restart", help="Ignore a previous run's saved state.")] = False,
) -> None:
    """Migrate a dbt v1 project to dbt v2, hands-off: fix, review, verify and commit in a loop until done.

    Asks a few questions first, then runs without anyone: deterministic autofix, then an agent loop until dbt v2
    compiles, then compiled-SQL verification against dbt v1, then static analysis. Every fix is reviewed by two
    independent agent calls and checked by the script before it is committed. Progress: .dbt-autofix/migrate/progress.log
    """

    project_dir = project_dir.resolve()
    profiles_dir = profiles_dir.resolve() if profiles_dir else None
    if not (project_dir / "dbt_project.yml").exists():
        console.print(f"No dbt_project.yml in {project_dir}")
        raise typer.Exit(2)

    git = Git(project_dir)
    if not git.is_repo():
        console.print("The project must be in a git repository: every fix is a commit you can review or revert.")
        raise typer.Exit(2)
    git = Git(git.root)
    run_dir = project_dir / RUN_DIR
    own_dir = run_dir.parent.relative_to(git.root.resolve()).as_posix()  # e.g. ".dbt-autofix" or "proj/.dbt-autofix"
    git.exclude_locally(f"/{own_dir}/")
    ignore = (f"{own_dir}/",)
    project_rel = project_dir.relative_to(git.root.resolve()).as_posix()
    inside = "" if project_rel == "." else f"{project_rel}/"
    dirty = [p for p in git.changed_files() if not p.startswith(ignore)]
    dirty_inside = [p for p in dirty if p.startswith(inside)]
    dirty_outside = [p for p in dirty if not p.startswith(inside)]
    if dirty_inside:
        console.print(
            "Commit or stash your changes in the project first: the run commits fixes and rolls back failed "
            f"attempts. Uncommitted: {', '.join(dirty_inside[:5])}"
        )
        raise typer.Exit(2)
    if dirty_outside:
        console.print(f"Leaving {len(dirty_outside)} uncommitted change(s) outside the project alone.")

    run_dir.mkdir(parents=True, exist_ok=True)
    progress = Progress(run_dir / "progress.log")
    state_path = run_dir / "state.json"
    state = None if restart else State.load(state_path)

    if state is None:
        v1 = v1_cmd or find_v1_command(project_dir)
        v2 = v2_cmd or find_v2_command()
        if not v1:
            console.print("Could not find dbt v1. Pass --v1-cmd, e.g. --v1-cmd .venv/bin/dbt")
            raise typer.Exit(2)
        if not v2:
            console.print("Could not find dbt v2. Install it (https://docs.getdbt.com/docs/fusion) or pass --v2-cmd.")
            raise typer.Exit(2)
        agent_name = "custom" if agent_cmd else detect_agent(agent)
        if not agent_name:
            console.print(f"No agent CLI found ({', '.join(KNOWN_AGENTS)}). Install one, or pass --agent-cmd.")
            raise typer.Exit(2)

        v1_version, v2_version = dbt_version(v1), dbt_version(v2)
        console.print(f"dbt v1: {v1} ({v1_version}); dbt v2: {v2} ({v2_version}); agent: {agent_name}")
        if v1_version and tuple(int(x) for x in v1_version.split(".")[:2]) < (1, 10):
            console.print(
                f"dbt {v1_version} predates the dbt 1.10 deprecations autofix targets. Staged mode is recommended: "
                "upgrade dbt v1 first (dbt-migrate-1x helps), merge, then continue to v2."
            )

        default_target, targets = _targets(project_dir, profiles_dir)
        if targets:
            console.print(f"Targets in your profile: {', '.join(targets)}")
        answers = Answers(
            mode=_ask(
                "Go in stages (pause after the v1-compatible fixes so they can merge first) or straight to v2?",
                mode or "straight",
                yes,
                ["staged", "straight"],
            ),  # type: ignore[arg-type]
            dev_target=_ask("Dev target to migrate and verify against", dev_target or default_target or "dev", yes),
            prod_target=_ask("Target production runs with", prod_target or ("prod" if "prod" in targets else ""), yes)
            or None,
            prod_command=_ask("How does production run today?", prod_command or "dbt build", yes),
            static_analysis_goal=_ask(
                "Static analysis goal on dev", static_analysis or "strict", yes, ["strict", "baseline", "off"]
            ),  # type: ignore[arg-type]
        )
        answers.check_prod_compile = bool(answers.prod_target) and (
            check_prod
            if check_prod is not None
            else (not yes and typer.confirm("Also compile on v2 against the prod target (read-only)?", default=False))
        )
        state = State(
            project_dir=str(project_dir),
            base_branch=git.current_branch(),
            base_commit=git.head(),
            v1_command=v1,
            v2_command=v2,
            preexisting_changes=dirty_outside,
            agent=agent_cmd or agent_name,
            answers=answers,
            single_branch=branch,
        )
    else:
        console.print(
            f"Resuming the run started {state.started_at} (completed: {', '.join(state.completed_phases) or 'none'})"
        )
        if state.finished and state.outcome == "paused":
            state.answers.mode = "straight"  # the staged pause happened; carry on to v2
        state.finished = None

    state.save(state_path)
    dev_args = list(v2_arg) if v2_arg is not None else ["--no-manage-state"]
    v1_dbt = DbtCommand(state.v1_command, project_dir, profiles_dir, state.answers.dev_target, vars_)
    v2_dbt = DbtCommand(state.v2_command, project_dir, profiles_dir, state.answers.dev_target, vars_)
    prod_v2 = (
        DbtCommand(state.v2_command, project_dir, profiles_dir, state.answers.prod_target, vars_, dev_args)
        if state.answers.check_prod_compile
        else None
    )
    the_agent = Agent(
        name="custom" if agent_cmd else state.agent, model=model, custom_cmd=agent_cmd, timeout_seconds=agent_timeout
    )
    bench = Workbench(
        project_dir=project_dir,
        git=git,
        agent=the_agent,
        state=state,
        state_path=state_path,
        run_dir=run_dir,
        progress=progress,
        max_attempts=max_attempts,
        ignore_prefixes=ignore,
    )
    pipeline = Pipeline(bench, v1_dbt, v2_dbt, dev_args, prod_v2)

    if not state.completed_phases:
        progress.log(f"preflight: dbt v1 compile of {state.answers.dev_target or 'the default target'}")
        if any((project_dir / f).exists() for f in ("packages.yml", "dependencies.yml")):
            v1_dbt.run("deps", run_dir / "dbt" / "v1-deps", label="v1-deps")
        baseline = pipeline.compile_baseline()
        if baseline.exit_code != 0:
            reason = _last_error(Path(baseline.log_file))
            console.print(
                "dbt v1 does not compile the dev target today, so there is nothing to compare against. "
                f"Fix that first.\n  {reason}\n  Log: {baseline.log_file}"
            )
            raise typer.Exit(2)
        v2_probe = v2_dbt.run(
            "compile", run_dir / "dbt" / "v2-off", [*dev_args, "--static-analysis", "off"], label="v2-compile-off"
        )
        groups = {p.group for p in v2_probe.problems}
        found = f"static analysis off: {len(v2_probe.problems)} problems in {len(groups)} groups"
        goal = state.answers.static_analysis_goal
        if goal != "off":
            sa_probe = v2_dbt.run(
                "compile", run_dir / "dbt" / f"v2-{goal}", [*dev_args, "--static-analysis", goal], label=f"v2-{goal}"
            )
            sa_groups = {p.group for p in sa_probe.problems}
            groups |= sa_groups
            found += f"; static analysis {goal}: {len(sa_probe.problems)} problems in {len(sa_groups)} groups"
        per_attempt = baseline.wall_seconds + v2_probe.seconds
        calls = max(len(groups), 1) * CALLS_PER_GROUP
        console.print(
            f"\nFirst look, before any fix: dbt v2 reports {found}. More usually appear as earlier ones are fixed, "
            "and verify adds a task per node that compiles differently.\n"
            f"Estimate: at least ~{calls} agent calls ({CALLS_PER_GROUP} per group: implement, two reviewers, fixer, "
            f"retries), each fix checked by a v1 and a v2 compile (~{per_attempt:.0f}s per check). Answers that cover "
            "a whole kind of problem are reused, so groups with the same cause cost less. The run logs real time, "
            f"calls and, when the agent reports it, cost.\nThis can be expensive on a large project. "
            f"Progress: {run_dir / 'progress.log'}"
        )
        if not yes and not typer.confirm("Start? After this the run needs no one until it is done.", default=True):
            raise typer.Exit(0)

    console.print(f"Running hands-off. Follow along: tail -f {shlex.quote(str(run_dir / 'progress.log'))}")
    try:
        outcome = pipeline.run()
    except KeyboardInterrupt:
        progress.log("interrupted; rerun `dbt-autofix migrate` to resume")
        bench.git.discard(bench.changed())
        raise typer.Exit(130) from None
    except Exception as e:  # leave a trail: state, log and report say how it ended
        progress.log(f"stopped by an error: {e!r}; rerun `dbt-autofix migrate` to resume")
        bench.git.discard(bench.changed())
        state.outcome = "error"
        state.save(state_path)
        console.print(f"Stopped by an error: {e}\nReport: {write(state, pipeline.last_verify, run_dir)}")
        raise
    state.outcome = outcome

    state.finished = now()
    state.save(state_path)

    if open_pr and outcome != "paused":
        _open_prs(git, state, progress)
    report_path = write(state, pipeline.last_verify, run_dir)
    console.print(render(state, pipeline.last_verify, brief=True))
    console.print(f"Full report: {report_path}")
    raise typer.Exit(0 if outcome in ("done", "paused") else 3)


def _open_prs(git: Git, state: State, progress: Progress) -> None:
    """Push each branch that has commits and open a draft PR, each stacked on the one before."""

    base = state.base_branch
    seen: set[str] = set()
    for phase, branch in state.phase_branches.items():
        if branch in seen or not any(c.branch == branch for c in state.commits):
            continue
        seen.add(branch)
        push = subprocess.run(
            ["git", "push", "-u", "origin", branch], cwd=git.root, check=False, capture_output=True, text=True
        )
        if push.returncode != 0:
            progress.log(f"could not push {branch}: {push.stderr.strip()}")
            return
        title = "dbt v2 migration" if state.single_branch else f"dbt v2 migration: {phase.replace('_', ' ')}"
        body = (
            "Opened by `dbt-autofix migrate`. Each commit was reviewed by two independent agent reviewers and "
            "checked by dbt v1 and v2 before it was made. See the migration report for anything left for a person."
        )
        proc = subprocess.run(
            ["gh", "pr", "create", "--draft", "--base", base, "--head", branch, "--title", title, "--body", body],
            cwd=git.root,
            check=False,
            capture_output=True,
            text=True,
        )
        progress.log(f"PR for {branch}: {(proc.stdout or proc.stderr).strip()}")
        base = branch
