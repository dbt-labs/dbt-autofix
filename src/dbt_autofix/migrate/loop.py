"""One fix attempt: implement -> two independent adversarial reviews -> apply feedback -> check -> commit or roll back.

The check is the orchestrator's, never the agent's word: the problem group must be gone, nothing new may break, and
dbt v1 must still compile, since production runs it until cutover. A failed attempt is rolled back to the last commit
and counted; after `max_attempts` the group is set aside for a person, and the loop moves on.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from dbt_autofix.migrate import prompts
from dbt_autofix.migrate.agents import Agent, AgentResult, extract_json
from dbt_autofix.migrate.gitops import Git
from dbt_autofix.migrate.state import Blocked, CommitRecord, State, UpstreamIssue
from dbt_autofix.verify.progress import Progress


@dataclass
class Task:
    phase: str
    group: str
    """What gets fixed together, e.g. 'dbt1060:models/staging/stg_orders.yml'."""
    problems: str
    """The problems, as the agent should read them."""
    goal: str
    context: str = ""


@dataclass
class CheckResult:
    ok: bool
    reason: str = ""


@dataclass
class Outcome:
    committed: Optional[str] = None
    blocked: Optional[str] = None
    status: str = ""
    summary: str = ""
    retry: bool = False


@dataclass
class Workbench:
    """What every phase shares: the project, git, the agent, the run's files and its state."""

    project_dir: Path
    git: Git
    agent: Agent
    state: State
    state_path: Path
    run_dir: Path
    progress: Progress
    max_attempts: int = 3
    reviewers: int = 2
    review_rounds: int = 2
    ignore_prefixes: tuple[str, ...] = field(default_factory=tuple)
    _calls: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def save(self) -> None:
        self.state.save(self.state_path)

    def call_agent(self, prompt: str, mode: str, label: str) -> AgentResult:
        with self._lock:
            self._calls += 1
            number = self._calls
        log_dir = self.run_dir / "agents"
        result = self.agent.run(prompt, self.project_dir, mode, log_dir, f"{number:04d}-{label}")  # type: ignore[arg-type]
        with self._lock:  # reviewers run in parallel
            self.state.agent_calls += 1
            self.state.agent_seconds += result.seconds
            if result.cost_usd:
                self.state.agent_cost_usd += result.cost_usd
            cost = f", ${self.state.agent_cost_usd:.2f} so far" if self.state.agent_cost_usd else ""
            self.progress.log(
                f"agent {label}: exit {result.exit_code} in {result.seconds:.0f}s ({self.state.agent_calls} calls{cost})"
            )
            self.save()
        return result

    def changed(self) -> list[str]:
        """Changes this run made: the run's own folder and changes that were there before it started are left out."""
        before = set(self.state.preexisting_changes)
        return [p for p in self.git.changed_files() if not p.startswith(self.ignore_prefixes) and p not in before]

    def outside_project(self, paths: list[str]) -> list[str]:
        root = self.git.root.resolve()
        project = self.project_dir.resolve()
        return [p for p in paths if not (root / p).resolve().is_relative_to(project)]


def _slug(text: str) -> str:
    return "".join(c if c.isalnum() else "-" for c in text)[:60].strip("-")


def attempt(bench: Workbench, task: Task, check: Callable[[], CheckResult]) -> Outcome:
    """Run one attempt at a task and leave the tree either committed or exactly as it was."""

    st = bench.state
    n = st.attempts.get(task.group, 0) + 1
    st.attempts[task.group] = n
    bench.save()
    label = _slug(f"{task.phase}-{task.group}")
    bench.progress.log(f"[{task.phase}] attempt {n}/{bench.max_attempts} at {task.group}")

    result = bench.call_agent(prompts.implement(task.goal, task.problems, task.context), "edit", f"implement-{label}")
    reply = extract_json(result.text) or {}
    status = str(reply.get("status", "fixed" if result.exit_code == 0 else "error"))
    summary = str(reply.get("summary", ""))[:500]

    changed = bench.changed()
    stray = bench.outside_project(changed)
    if stray:
        bench.progress.log(f"discarding edits outside the project: {', '.join(stray)}")
        bench.git.discard(stray)
        changed = bench.changed()

    if status == "needs_human" and not changed:
        return _block(bench, task, f"agent says this needs a person: {summary}", status, summary)
    if result.exit_code != 0 and not changed:
        return _fail(bench, task, f"agent exited {result.exit_code} without changes", status, summary)
    if not changed and status != "expected":
        return _fail(bench, task, "agent made no changes", status, summary)

    # Adversarial review: fresh processes that see only the problem and the diff.
    for round_ in range(1, bench.review_rounds + 1):
        diff = bench.git.diff(changed) if changed else "(no code change; the claim to review is: " + summary + ")"
        issues = _reviews(bench, task, diff, label, round_)
        if not issues:
            break
        if round_ == bench.review_rounds:
            bench.git.discard(changed)
            return _fail(bench, task, f"reviewers still object: {issues[0][:200]}", status, summary)
        fix = bench.call_agent(prompts.fix_feedback(task.goal, task.problems, diff, issues), "edit", f"fixer-{label}")
        fix_reply = extract_json(fix.text) or {}
        status = str(fix_reply.get("status", status))
        summary = str(fix_reply.get("summary", summary))[:500]
        changed = bench.changed()
        stray = bench.outside_project(changed)
        if stray:
            bench.git.discard(stray)
            changed = bench.changed()

    if status == "expected" and not changed:
        st.accepted_differences[task.group] = summary
        bench.progress.log(f"[{task.phase}] accepted as expected after review: {task.group}: {summary}")
        bench.save()
        return Outcome(status=status, summary=summary)

    verdict = check()
    if not verdict.ok:
        bench.git.discard(changed)
        return _fail(bench, task, f"check failed: {verdict.reason}", status, summary)

    message = f"dbt-autofix migrate ({task.phase}): {task.group}\n\n{summary}\n\nReviewed by {bench.reviewers} adversarial reviewers before commit."
    if status == "upstream_bug":
        url = reply.get("issue_url") or None
        st.upstream_issues.append(UpstreamIssue(group=task.group, summary=summary, issue_url=url))
        message += f"\nStatic analysis turned off for this node: dbt v2 bug{f' ({url})' if url else ''}."
    sha = bench.git.commit(changed, message)
    if sha:
        st.commits.append(
            CommitRecord(
                sha=sha, phase=task.phase, group=task.group, message=summary, branch=bench.git.current_branch()
            )
        )
        bench.progress.log(f"[{task.phase}] committed {sha[:10]}: {task.group}")
    st.blocked.pop(task.group, None)
    bench.save()
    return Outcome(committed=sha, status=status, summary=summary)


def _reviews(bench: Workbench, task: Task, diff: str, label: str, round_: int) -> list[str]:
    prompt = prompts.review(task.goal, task.problems, diff)

    def one(i: int) -> list[str]:
        r = bench.call_agent(prompt, "read", f"review{round_}.{i}-{label}")
        reply = extract_json(r.text)
        if reply is None:
            return [f"reviewer {i} gave no verdict (exit {r.exit_code})"]
        if reply.get("approve") is True:
            return []
        return [str(x) for x in reply.get("issues") or ["rejected without a reason"]]

    with ThreadPoolExecutor(max_workers=bench.reviewers) as pool:
        results = list(pool.map(one, range(1, bench.reviewers + 1)))
    issues = [i for r in results for i in r]
    bench.progress.log(f"[{task.phase}] review round {round_}: {'approved' if not issues else f'{len(issues)} issues'}")
    return issues


def _fail(bench: Workbench, task: Task, reason: str, status: str, summary: str) -> Outcome:
    bench.git.discard(bench.changed())
    bench.progress.log(f"[{task.phase}] attempt failed: {task.group}: {reason}")
    if bench.state.attempts.get(task.group, 0) >= bench.max_attempts:
        return _block(bench, task, f"gave up after {bench.max_attempts} attempts; last: {reason}", status, summary)
    return Outcome(status=status, summary=summary, retry=True)


def _block(bench: Workbench, task: Task, reason: str, status: str, summary: str) -> Outcome:
    bench.git.discard(bench.changed())
    bench.state.blocked[task.group] = Blocked(
        group=task.group, phase=task.phase, reason=reason, problems=task.problems.splitlines()[:20]
    )
    bench.progress.log(f"[{task.phase}] set aside for a person: {task.group}: {reason}")
    bench.save()
    return Outcome(blocked=reason, status=status, summary=summary)
