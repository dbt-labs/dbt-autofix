"""Prompts for the three agent roles: implementer, adversarial reviewer, fixer.

Each role runs in a fresh process. The implementer never reviews and the reviewers never implement; reviewers see
only the diff and the problem it was meant to fix, and are told to assume it is wrong.
"""

from __future__ import annotations

from pathlib import Path
from typing import Optional

import dbt_autofix

RULES = """\
Rules (the orchestrator enforces these; breaking one throws your change away):
- Only edit files inside the dbt project. Do not run git, dbt, or any shell command: the orchestrator runs dbt and
  commits for you, then tells the next step whether your fix worked.
- Production still runs on dbt v1 until cutover. Every change must keep the project working on dbt v1 AND fix it
  on dbt v2. Do not change what any model computes.
- Make the smallest change that fixes the root cause. Do not refactor, reformat, or touch unrelated files.
- No stubs, no deleting or disabling models or tests to make an error go away, no commented-out code. If you need a
  paragraph-long comment to justify why a workaround is OK, the change is wrong: fix the code instead.
- If the error comes from a feature dbt v2 does not support yet (not a deprecation), do not work around it: change
  nothing and report status "needs_human" with the reason.
- If dbt v2 static analysis is wrong about valid SQL (a bug in dbt v2, not in the project), do not rewrite the SQL to
  dodge it. Turn static analysis off for that one node only, with `static_analysis='off'` in its config() or
  `config: {static_analysis: 'off'}` in its YAML, with a one-line comment linking the dbt issue
  (github.com/dbt-labs/dbt/issues) if you know one. Report status "upstream_bug" with the issue URL.
"""

REPLY_FORMAT = """\
When you are done, end your reply with one JSON object and nothing after it:
{"status": "fixed" | "needs_human" | "upstream_bug" | "expected", "summary": "<one or two sentences>",
 "issue_url": "<dbt issue URL, upstream_bug only, or null>",
 "applies_to": {"code": "<error code, or null>", "match": "<text, or null>"} | null}

applies_to is for "needs_human" and "expected" only. If your answer is really about a whole kind of problem and
would be the same for every other problem with that error code whose text contains `match` (for example the
name of a function or macro that causes all of them), say so: the run then answers those the same way without
asking again, and lists them for the person. `match` must appear word for word in the problem text above. Give
null if you are not sure the answer carries over; a wrong scope sends fixable problems to a person.
"""

REVIEW_FORMAT = """\
End your reply with one JSON object and nothing after it:
{"approve": true | false, "issues": ["<specific problem, with file and line>", ...]}
Approve only if you find no real problem. Style nits are not problems.
"""


def _guides_dir() -> Optional[Path]:
    package = Path(dbt_autofix.__file__).parent / "manual_fixes"
    if package.is_dir():
        return package
    repo = Path(dbt_autofix.__file__).parents[2] / "manual_fixes"
    return repo if repo.is_dir() else None


def guides() -> str:
    """The repo's manual-fix guides: known problems autofix cannot fix, with the fix to use."""

    folder = _guides_dir()
    if folder is None:
        return ""
    parts = [f"### {p.stem}\n{p.read_text().strip()}" for p in sorted(folder.glob("*.md")) if p.name != "README.md"]
    return "Known fixes (follow these when they apply):\n\n" + "\n\n".join(parts) if parts else ""


def decisions(answers: list[tuple[str, str]]) -> str:
    """Earlier reviewed answers in this run, so an agent reuses them instead of working them out again."""

    if not answers:
        return ""
    listed = "\n".join(f"- {group}: {reason}" for group, reason in answers)
    return (
        "Earlier answers in this run, each checked by reviewers. If one already answers your problem, reuse it "
        f"rather than investigating again:\n{listed}\n"
    )


def implement(goal: str, problems: str, context: str = "") -> str:
    return f"""You are fixing one group of problems in a dbt project that is being migrated from dbt v1 to dbt v2
(the Fusion engine). {goal}

The problems to fix:

{problems}

{context}

{RULES}
Read the files involved before editing. Docs you may consult: https://docs.getdbt.com/docs/fusion/supported-features
and https://docs.getdbt.com/reference/deprecations.

{guides()}

{REPLY_FORMAT}"""


def review(goal: str, problems: str, diff: str) -> str:
    return f"""You are an adversarial code reviewer. Assume the change below is wrong until you have checked it.
You may read files in the project, but do not edit anything.

Context: a dbt project is being migrated from dbt v1 to dbt v2. {goal}
The change was meant to fix:

{problems}

The change:

```diff
{diff}
```

Check, in order:
1. Does it fix the root cause of each problem, rather than hiding it (deleting, disabling, stubbing, skipping)?
2. Would every model still compute exactly the same result as before, on both dbt v1 and dbt v2?
3. Does it still work on dbt v1, which production runs until cutover?
4. Is it the smallest change that works? Anything unrelated?
5. If it turns static analysis off for a node, is that really a dbt v2 bug rather than a project problem it should fix?
6. If it claims a v1/v2 difference is expected, is the explanation actually true?
7. If it says the same answer applies to other problems too, is that scope right: would every problem it covers
   really get the same answer? Reject a scope that is wider than the reason supports.

{RULES}
{REVIEW_FORMAT}"""


def fix_feedback(goal: str, problems: str, diff: str, issues: list[str]) -> str:
    listed = "\n".join(f"- {i}" for i in issues)
    return f"""You are applying code-review feedback to a change in a dbt project being migrated from dbt v1 to dbt v2.
{goal}

The change was meant to fix:

{problems}

The change as it stands (already applied to the files):

```diff
{diff}
```

Reviewers found these problems. Fix each one that is real; if one is wrong, leave it and say why in your summary:

{listed}

{RULES}
{REPLY_FORMAT}"""
