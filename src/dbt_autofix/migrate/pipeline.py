"""The whole migration, hands-off after kickoff.

Phases, each on its own branch stacked on the last (each depends on the one before):

1. autofix          deterministic `dbt-autofix packages` and `deprecations`; dbt v1 must still compile.
2. v2_compile       loop until dbt v2 compiles the dev target with static analysis off: how production can run first.
3. verify           compare dev on v1 with dev on v2; fix or explain every node that is not the same.
4. static_analysis  loop until v2 compiles with the static analysis goal (strict by default). A dbt v2 bug gets
                    static analysis off for that node, with the issue linked, never a workaround.
5. final_verify     verify again with static analysis on, since its fixes touch SQL.

Every fix goes through implement -> two adversarial reviews -> apply feedback -> orchestrator check -> commit.
Groups that keep failing are set aside for a person and the run moves on. State is saved after every step, so
rerunning the command resumes. In staged mode the run pauses after phase 1 so that branch can merge first.
"""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Optional

from dbt_autofix.migrate.dbt import DbtCommand, Problem
from dbt_autofix.migrate.loop import CheckResult, Task, Workbench, attempt
from dbt_autofix.migrate.state import Blocked, CommitRecord
from dbt_autofix.verify.compare import compare_targets
from dbt_autofix.verify.manifest import Manifest
from dbt_autofix.verify.mask import Masker
from dbt_autofix.verify.models import CompileRun, NodeResult, Report
from dbt_autofix.verify.progress import Progress
from dbt_autofix.verify.report import render_markdown, write_json
from dbt_autofix.verify.runner import CompileSpec, run_compile

BRANCH_PREFIX = "dbt-autofix/v2"
MAX_TASKS_PER_PHASE = 200
MAX_PROBLEMS_IN_PROMPT = 30


class Pipeline:
    def __init__(
        self,
        bench: Workbench,
        v1: DbtCommand,
        v2: DbtCommand,
        v2_dev_args: list[str],
        prod_v2: Optional[DbtCommand] = None,
    ) -> None:
        self.bench = bench
        self.v1 = v1
        self.v2 = v2
        self.v2_dev_args = v2_dev_args
        """Args every v2 dev compile gets, e.g. --no-manage-state so v2 does not defer to prod."""
        self.prod_v2 = prod_v2
        self.last_verify: Optional[Report] = None

    @property
    def st(self):
        return self.bench.state

    @property
    def log(self) -> Progress:
        return self.bench.progress

    # --- branches ------------------------------------------------------------------------------------------------

    def _start_phase(self, phase: str, number: int) -> str:
        branch = self.st.single_branch or f"{BRANCH_PREFIX}-{number}-{phase.replace('_', '-')}"
        self.bench.git.checkout_new_branch(branch)
        self.st.phase_branches[phase] = branch
        self.bench.save()
        self.log.log(f"phase {number} {phase}: on branch {branch}")
        return branch

    def _finish_phase(self, phase: str) -> None:
        self.st.completed_phases.append(phase)
        self.bench.save()
        commits = sum(1 for c in self.st.commits if c.phase == phase)
        blocked = sum(1 for b in self.st.blocked.values() if b.phase == phase)
        self.log.log(f"phase {phase} done: {commits} commits, {blocked} set aside for a person")

    # --- checks --------------------------------------------------------------------------------------------------

    def _work(self, name: str) -> Path:
        return self.bench.run_dir / "dbt" / name

    def v1_compiles(self) -> CheckResult:
        run = self.v1.run("compile", self._work("v1"), label="v1-compile")
        if run.ok:
            return CheckResult(True)
        first = run.problems[0].message.splitlines()[0] if run.problems else f"exit {run.exit_code}"
        return CheckResult(False, f"dbt v1 no longer compiles: {first}")

    def v2_problems(self, static_analysis: str) -> list[Problem]:
        args = [*self.v2_dev_args, "--static-analysis", static_analysis]
        run = self.v2.run("compile", self._work(f"v2-{static_analysis}"), args, label=f"v2-compile-{static_analysis}")
        return [] if run.ok else run.problems

    # --- phase 1 -------------------------------------------------------------------------------------------------

    def autofix(self) -> None:
        self._start_phase("autofix", 1)
        project = str(self.bench.project_dir)
        for command in (["packages", "--path", project], ["deprecations", "--path", project]):
            self.log.log(f"running dbt-autofix {command[0]}")
            proc = subprocess.run(
                [sys.executable, "-m", "dbt_autofix.main", *command], capture_output=True, text=True, check=False
            )
            (self.bench.run_dir / f"autofix-{command[0]}.log").write_text(proc.stdout + "\n" + proc.stderr)
            if proc.returncode != 0:
                self.log.log(f"dbt-autofix {command[0]} exited {proc.returncode}; see autofix-{command[0]}.log")
        changed = self.bench.changed()
        if changed:
            check = self.v1_compiles()
            if check.ok:
                sha = self.bench.git.commit(
                    changed,
                    "dbt-autofix migrate (autofix): deterministic deprecation fixes\n\n"
                    "Ran `dbt-autofix packages` and `dbt-autofix deprecations`. dbt v1 still compiles.",
                )
                if sha:
                    self.st.commits.append(
                        CommitRecord(
                            sha=sha,
                            phase="autofix",
                            group="autofix",
                            message="deterministic fixes",
                            branch=self.bench.git.current_branch(),
                        )
                    )
                    self.log.log(f"[autofix] committed {sha[:10]}: {len(changed)} files")
            else:
                self.bench.git.discard(changed)
                self.log.log(f"[autofix] discarded: {check.reason}. The agent phases will handle these instead.")
        else:
            self.log.log("[autofix] nothing to change")
        self._finish_phase("autofix")

    # --- phases 2 and 4: fix until v2 compiles -------------------------------------------------------------------

    def compile_loop(self, phase: str, number: int, static_analysis: str, goal: str) -> None:
        self._start_phase(phase, number)
        tasks = 0
        while tasks < MAX_TASKS_PER_PHASE:
            problems = self.v2_problems(static_analysis)
            groups: dict[str, list[Problem]] = {}
            for p in problems:
                groups.setdefault(p.group, []).append(p)
            open_groups = [g for g in sorted(groups) if g not in self.st.blocked]
            self.log.log(
                f"[{phase}] dbt v2 (static analysis {static_analysis}): {len(problems)} problems in {len(groups)} "
                f"groups, {len(open_groups)} still to try"
            )
            if not open_groups:
                break
            group = open_groups[0]
            before = {p.fingerprint for p in groups[group]}
            task = Task(phase=phase, group=group, problems=_describe(groups[group]), goal=goal)

            def check(group: str = group, before: set[str] = before) -> CheckResult:
                after = self.v2_problems(static_analysis)
                still = [p for p in after if p.fingerprint in before]
                if still:
                    return CheckResult(False, f"dbt v2 still reports: {still[0].message.splitlines()[0][:200]}")
                changed = set(self.bench.changed())
                broke = [p for p in after if p.file and any(c.endswith(p.file) for c in changed)]
                if broke:
                    return CheckResult(
                        False, f"new problem in an edited file: {broke[0].message.splitlines()[0][:200]}"
                    )
                return self.v1_compiles()

            attempt(self.bench, task, check)
            tasks += 1
        if tasks >= MAX_TASKS_PER_PHASE:
            self.log.log(f"[{phase}] stopped after {MAX_TASKS_PER_PHASE} attempts; the rest are left for a person")
        self._finish_phase(phase)

    # --- phases 3 and 5: verify ----------------------------------------------------------------------------------

    def compile_baseline(self) -> CompileRun:
        """Compile the untouched project on dbt v1, once, before any change.

        Every verify compares v2 against this, so a fix that changes what a model computes shows up, not just a
        difference between the engines on the same code.
        """

        out = self.bench.run_dir / "baseline"
        run = run_compile(
            CompileSpec("v1", self.v1.command, list(self.v1.extra_args)),
            out,
            self.v1.project_dir,
            Progress(out / "progress.log", quiet=True),
            self.v1.profiles_dir,
            self.v1.target,
            self.v1.vars_,
        )
        if run.exit_code == 0:
            self.st.baseline = run
            self.bench.save()
        return run

    def run_verify(self, label: str, static_analysis: str) -> Report:
        baseline = self.st.baseline
        if baseline is None:
            raise RuntimeError("no dbt v1 baseline compile; it is taken at preflight")
        out = self.bench.run_dir / "verify" / label
        progress = Progress(out / "progress.log", quiet=True)
        v2_args = [*self.v2.extra_args, *self.v2_dev_args, "--static-analysis", static_analysis]
        v2_run = run_compile(
            CompileSpec("v2", self.v2.command, v2_args),
            out,
            self.v2.project_dir,
            progress,
            self.v2.profiles_dir,
            self.v2.target,
            self.v2.vars_,
        )
        if v2_run.exit_code != 0:
            raise RuntimeError(f"verify compile failed on dbt v2; see {v2_run.log_file}")
        report = compare_targets(
            Path(baseline.target_path),
            Path(v2_run.target_path),
            Masker.build(),
            progress,
            compiles=[baseline, v2_run],
            v1_label=f"original project on v1 ({self.v1.target or 'default target'})",
            v2_label=f"migrated project on v2 ({self.v2.target or 'default target'}, static analysis {static_analysis})",
        )
        write_json(report, out / "report.json")
        (out / "report.md").write_text(render_markdown(report))
        s = report.summary.counts
        self.log.log(
            f"verify {label}: {s['identical']} identical, {s['semantically_same']} semantically same, "
            f"{s['different']} different, {s['unverifiable']} unverifiable ({out / 'report.md'})"
        )
        self.last_verify = report
        return report

    def verify_loop(self, phase: str, number: int, static_analysis: str) -> None:
        self._start_phase(phase, number)
        tasks = 0
        while tasks < MAX_TASKS_PER_PHASE:
            report = self.run_verify(f"{phase}-{tasks:03d}", static_analysis)
            files = _node_files(Path(report.compiles[1].target_path))
            open_nodes = [
                n
                for n in report.nodes
                if n.verdict.escalate
                and _verify_group(n, files) not in self.st.blocked
                and _verify_group(n, files) not in self.st.accepted_differences
            ]
            if not open_nodes:
                break
            node = open_nodes[0]
            group = _verify_group(node, files)
            goal = (
                "dbt v2 already compiles. This node's compiled SQL (or settings) on dbt v2 differs from what the "
                "ORIGINAL project, before this migration, compiled to on dbt v1. Make the migrated project produce "
                "the same result on v2 as the original did on v1. If the difference is expected and "
                "harmless (for example it depends on warehouse state or the target, or both forms mean the same), "
                'change nothing and reply with status "expected" and the reason.'
            )
            task = Task(phase=phase, group=group, problems=_describe_node(node, files), goal=goal)

            def check(uid: str = node.unique_id) -> CheckResult:
                again = self.run_verify(f"{phase}-{tasks:03d}-check", static_analysis)
                still = next((n for n in again.nodes if n.unique_id == uid), None)
                if still is not None and still.verdict.escalate:
                    return CheckResult(False, f"{uid} is still {still.verdict.value}")
                return self.v1_compiles()

            attempt(self.bench, task, check)
            tasks += 1
        self._finish_phase(phase)

    # --- the run -------------------------------------------------------------------------------------------------

    def run(self) -> str:
        goal_off = (
            "Goal of this phase: make dbt v2 compile the project with static analysis off, the way production can "
            "run on day one."
        )
        sa = self.st.answers.static_analysis_goal
        goal_sa = (
            f"Goal of this phase: make dbt v2 compile the project with static analysis '{sa}'. Fix real SQL problems "
            "in the project; for a dbt v2 static-analysis bug, turn it off for that node only and link the issue."
        )
        steps: list[tuple[str, Callable[[], None]]] = [
            ("autofix", self.autofix),
            ("v2_compile", lambda: self.compile_loop("v2_compile", 2, "off", goal_off)),
            ("verify", lambda: self.verify_loop("verify", 3, "off")),
        ]
        if sa != "off":
            steps += [
                ("static_analysis", lambda: self.compile_loop("static_analysis", 4, sa, goal_sa)),
                ("final_verify", lambda: self.verify_loop("final_verify", 5, sa)),
            ]
        for phase, step in steps:
            if phase in self.st.completed_phases:
                self.log.log(f"phase {phase} already done; skipping")
                continue
            if phase == "verify" and self.st.blocked and any(b.phase == "v2_compile" for b in self.st.blocked.values()):
                self.log.log("dbt v2 does not compile yet (problems set aside for a person); stopping before verify")
                return "blocked"
            step()
            if phase == "autofix" and self.st.answers.mode == "staged":
                self.log.log("staged mode: pausing so the deterministic fixes can merge and deploy on dbt v1 first")
                return "paused"
            if phase == "v2_compile" and self.prod_v2 is not None:
                self._prod_compile()
        return "blocked" if self.st.blocked else "done"

    def _prod_compile(self) -> None:
        run = self.prod_v2.run("compile", self._work("v2-prod"), ["--static-analysis", "off"], label="v2-prod")  # type: ignore[union-attr]
        if run.ok:
            self.log.log("dbt v2 also compiles against the prod target (static analysis off)")
        else:
            first = run.problems[0].message.splitlines()[0] if run.problems else ""
            self.log.log(f"dbt v2 does not compile against the prod target yet: {first}")

            self.st.blocked["prod-compile"] = Blocked(
                group="prod-compile",
                phase="v2_compile",
                reason="v2 compile against the prod target fails",
                problems=[p.message.splitlines()[0] for p in run.problems[:20]],
            )
            self.bench.save()


def _describe(problems: list[Problem]) -> str:
    lines = []
    for p in problems[:MAX_PROBLEMS_IN_PROMPT]:
        where = f"{p.file}:{p.line}" if p.file and p.line else (p.file or "project")
        lines.append(f"- [{p.code or p.name}] at {where}:\n  {p.message.strip()[:1500]}")
    if len(problems) > MAX_PROBLEMS_IN_PROMPT:
        lines.append(f"- ... and {len(problems) - MAX_PROBLEMS_IN_PROMPT} more of the same kind")
    return "\n".join(lines)


def _node_files(target_path: Path) -> dict[str, str]:
    try:
        nodes = Manifest.load(target_path).nodes()
    except (OSError, ValueError):
        return {}
    return {uid: n.get("original_file_path", "") for uid, n in nodes.items()}


def _verify_group(node: NodeResult, files: dict[str, str]) -> str:
    return f"verify:{node.unique_id}"


def _describe_node(node: NodeResult, files: dict[str, str]) -> str:
    parts = [f"Node {node.unique_id} (file {files.get(node.unique_id) or 'unknown'}) is {node.verdict.value}."]
    if node.notes:
        parts.append("Notes: " + "; ".join(node.notes))
    if node.manifest_differences:
        parts.append(
            "Build settings that differ:\n"
            + "\n".join(f"- {d.field}: v1 {d.v1!r}, v2 {d.v2!r}" for d in node.manifest_differences[:20])
        )
    if node.sql:
        parts.append("SQL comparison: " + ", ".join(node.sql.reasons))
        if node.sql.diff:
            parts.append(f"Compiled SQL, v1 (-) vs v2 (+):\n```diff\n{node.sql.diff}\n```")
    if node.target_dependent:
        parts.append("Depends on the target or environment: " + ", ".join(node.target_dependent))
    return "\n\n".join(parts)
