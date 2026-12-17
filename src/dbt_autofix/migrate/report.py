"""The end-of-run report: what changed, what needs a person, what to upvote, and how v2 compares."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from dbt_autofix.migrate.state import State
from dbt_autofix.verify.models import Report

OUTCOMES = {
    "done": "Done: dbt v2 compiles the dev target and every compiled node matches dbt v1 or was explained.",
    "blocked": "Finished with items set aside for a person (below). Everything else is committed.",
    "paused": "Paused after the dbt v1-compatible fixes (staged mode). Merge that branch, then rerun to continue.",
    "error": "Stopped by an error (see progress.log). Everything committed so far stays; rerun to resume.",
}


def render(state: State, verify: Optional[Report], brief: bool = False) -> str:
    a = state.answers
    lines = ["# dbt v2 migration report", "", OUTCOMES.get(state.outcome or "", f"Outcome: {state.outcome}"), ""]

    minutes = state.agent_seconds / 60
    cost = f", about ${state.agent_cost_usd:.2f} reported by the agent" if state.agent_cost_usd else ""
    lines.append(f"- Agent: {state.agent}, {state.agent_calls} calls, {minutes:.0f} agent-minutes{cost}")
    branches = sorted(set(state.phase_branches.values()))
    where = f"on branch {branches[0]}" if len(branches) == 1 else f"across {len(branches)} stacked branches"
    lines.append(f"- Commits: {len(state.commits)} {where}, from {state.base_branch}")
    lines.append(
        f"- Static analysis goal: {a.static_analysis_goal}; production today: `{a.prod_command}`"
        f"{f' on target {a.prod_target}' if a.prod_target else ''}"
    )

    if verify is not None:
        c = verify.summary.counts
        lines.append(
            f"- Last verify: {c['identical']} identical, {c['semantically_same']} semantically same, "
            f"{c['different']} different, {c['unverifiable']} unverifiable"
        )
        if verify.speed:
            prefix = "🎉 " if verify.speed.celebrate else ("⚠️ " if verify.speed.regression else "")
            lines.append(f"- {prefix}{verify.speed.headline}")
    lines.append("")

    if state.blocked:
        lines += ["## Needs a person", ""]
        for b in state.blocked.values():
            lines.append(f"- **{b.group}** ({b.phase}): {b.reason}")
        lines.append("")

    if state.decisions:
        saved = sum(len(d.covered) for d in state.decisions)
        lines += [
            "## Answers reused across problems",
            "",
            f"Each was checked by reviewers once, then applied to {saved} more problem(s) without asking an agent "
            "again. If one is wrong, every problem it covers is wrong the same way.",
            "",
        ]
        for d in state.decisions:
            scope = " and ".join(
                x for x in (f"code {d.code}" if d.code else "", f"`{d.match}`" if d.match else "") if x
            )
            lines.append(f"- **{d.id}** ({d.status}, covers {scope}; first for {d.source_group}): {d.reason}")
            lines += [f"  - also {g}" for g in d.covered]
        lines.append("")

    if state.upstream_issues:
        lines += [
            "## dbt v2 bugs worked around by turning static analysis off for one node",
            "",
            "Upvote these so they get fixed; then the node can go back to static analysis.",
            "",
        ]
        for u in state.upstream_issues:
            lines.append(
                f"- {u.group}: {u.summary}" + (f" — {u.issue_url}" if u.issue_url else " (no issue found yet)")
            )
        lines.append("")

    if state.accepted_differences:
        lines += ["## v1/v2 differences accepted after review", ""]
        lines += [f"- {group}: {why}" for group, why in state.accepted_differences.items()]
        lines.append("")

    if brief:
        return "\n".join(lines)

    lines += ["## Branches", ""]
    for branch in dict.fromkeys(state.phase_branches.values()):
        phases = ", ".join(p for p, b in state.phase_branches.items() if b == branch)
        n = sum(1 for c in state.commits if c.branch == branch)
        lines.append(f"- `{branch}` ({phases}): {n} commits")
    lines.append("")
    if state.commits:
        lines += ["## Commits", ""]
        lines += [f"- `{c.sha[:10]}` {c.phase}: {c.group} — {c.message}" for c in state.commits]
        lines.append("")
    lines += [
        "## Cutover",
        "",
        f"Production runs `{a.prod_command}` on dbt v1 today. After these branches merge, run the same command with "
        "dbt v2 in a staging job first. Nodes that depend on the target or environment were only checked on dev; "
        "the verify report lists them.",
        "",
    ]
    return "\n".join(lines)


def write(state: State, verify: Optional[Report], run_dir: Path) -> Path:
    path = run_dir / "MIGRATION_REPORT.md"
    path.write_text(render(state, verify))
    return path
