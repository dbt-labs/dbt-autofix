"""Render the report: JSON for agents, Markdown for the PR description."""

from __future__ import annotations

from collections import Counter, defaultdict
from pathlib import Path

from dbt_autofix.verify.models import NodeResult, Report, Verdict

MAX_ESCALATIONS_SHOWN = 100
MAX_FLAGGED_SHOWN = 200


def write_json(report: Report, path: Path) -> None:
    path.write_text(report.model_dump_json(indent=2))


def _mb(n: int | None) -> str:
    return f"{n / 1024 / 1024:,.0f} MB" if n else "n/a"


def _escalation(r: NodeResult) -> list[str]:
    lines = [f"#### `{r.unique_id}`: {r.verdict.value}", ""]
    for note in r.notes:
        lines.append(f"- {note}")
    if r.sql and r.sql.verdict.escalate:
        lines.append(f"- SQL: {', '.join(r.sql.reasons)}")
    for d in r.manifest_differences:
        if not d.cosmetic:
            lines.append(f"- `{d.field}`: v1 `{d.v1}` → v2 `{d.v2}`")
    if r.schema_probe:
        p = r.schema_probe
        if p.error:
            lines.append(f"- {p.probe} schema check failed: {p.error}")
        elif p.matched is False:
            lines.append(f"- {p.probe} output columns differ: v1 `{p.v1_columns}` vs v2 `{p.v2_columns}`")
    if r.target_dependent:
        lines.append(f"- Depends on the target/environment: {'; '.join(r.target_dependent)}")
    if r.sql and r.sql.diff:
        lines += ["", "<details><summary>SQL diff</summary>", "", "```diff", r.sql.diff, "```", "", "</details>"]
    lines.append("")
    return lines


def render_markdown(report: Report) -> str:
    s = report.summary
    c = s.counts
    out = [
        "## dbt v1 → v2 compile verification",
        "",
        f"Compared {s.total} nodes: {report.v1_label} (dbt {report.v1_dbt_version or '?'}) vs "
        f"{report.v2_label} (dbt {report.v2_dbt_version or '?'}), SQL dialect `{report.dialect or 'generic'}`.",
        "",
        "| Verdict | Nodes | What it means |",
        "|---|---:|---|",
        f"| ✅ Identical | {c['identical']} | Same SQL, or only whitespace/comments differ |",
        f"| 🔎 Semantically the same | {c['semantically_same']} | Text differs, normalized SQL matches. Worth a look |",
        f"| ❗ Different | {c['different']} | Not shown to be equivalent. Needs review |",
        f"| ❓ Unverifiable | {c['unverifiable']} | Could not be compared. Needs review |",
        "",
    ]

    if report.speed:
        sp = report.speed
        icon = "🎉 " if sp.celebrate else ("⚠️ " if sp.regression else "")
        out += [f"**Speed:** {icon}{sp.headline}", ""]
        if sp.v1_max_rss_bytes or sp.v2_max_rss_bytes:
            out += [f"Peak memory: v1 {_mb(sp.v1_max_rss_bytes)}, v2 {_mb(sp.v2_max_rss_bytes)}.", ""]
    failed = [cr for cr in report.compiles if cr.exit_code != 0]
    for cr in failed:
        out += [f"**{cr.side} compile failed** (exit {cr.exit_code}). See `{cr.log_file}`.", ""]

    for note in report.project_notes:
        out += [f"> {note}", ""]

    if report.systematic:
        out += [
            f"### Systematic differences ({len(report.systematic)})",
            "",
            "The same change on many nodes usually has one cause. Look at these first: they may explain most of "
            "the nodes listed below.",
            "",
            "| Setting | v1 | v2 | Nodes |",
            "|---|---|---|---:|",
        ]
        out += [f"| `{d.field}` | `{d.v1}` | `{d.v2}` | {d.nodes} |" for d in report.systematic]
        out += [""] + [f"- {d.suggestion}" for d in report.systematic if d.suggestion] + [""]

    escalations = [r for r in report.nodes if r.verdict.escalate]
    if escalations:
        out += [f"### Needs review ({len(escalations)})", ""]
        for r in escalations[:MAX_ESCALATIONS_SHOWN]:
            out += _escalation(r)
        if len(escalations) > MAX_ESCALATIONS_SHOWN:
            out += [f"... and {len(escalations) - MAX_ESCALATIONS_SHOWN} more in the JSON report.", ""]

    flagged = [r for r in report.nodes if r.verdict == Verdict.SEMANTICALLY_SAME]
    if flagged:
        by_reason: dict[str, list[str]] = defaultdict(list)
        for r in flagged:
            reasons = list(r.sql.reasons) if r.sql and r.sql.verdict == Verdict.SEMANTICALLY_SAME else []
            reasons += [f"cosmetic `{d.field}`" for d in r.manifest_differences if d.cosmetic]
            by_reason[", ".join(reasons) or "other"].append(r.unique_id)
        out += [f"### Semantically the same ({len(flagged)})", "", "| Why | Nodes |", "|---|---:|"]
        out += [f"| {why} | {len(ids)} |" for why, ids in sorted(by_reason.items(), key=lambda kv: -len(kv[1]))]
        out += ["", "<details><summary>Node list</summary>", ""]
        listed = [uid for ids in by_reason.values() for uid in ids]
        out += [f"- `{uid}`" for uid in listed[:MAX_FLAGGED_SHOWN]]
        if len(listed) > MAX_FLAGGED_SHOWN:
            out.append(f"- ... and {len(listed) - MAX_FLAGGED_SHOWN} more in the JSON report")
        out += ["", "</details>", ""]

    dependent = [r for r in report.nodes if r.target_dependent and not r.verdict.escalate]
    if dependent:
        reasons = Counter(reason for r in dependent for reason in r.target_dependent)
        out += [
            f"### Not checked for prod ({len(dependent)})",
            "",
            "These nodes passed, but their SQL depends on the target or environment. This compile used one target "
            "for both engines, so branches that only run in other targets (such as prod) were not checked. "
            "Re-run with that target, or compare against prod with `--replace`.",
            "",
            "| Why | Nodes |",
            "|---|---:|",
        ]
        out += [f"| {why} | {n} |" for why, n in reasons.most_common(15)]
        out.append("")

    return "\n".join(out)
