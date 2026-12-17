import json
import subprocess
from pathlib import Path

import pytest

from dbt_autofix.migrate.agents import Agent, AgentResult, extract_json
from dbt_autofix.migrate.dbt import Problem, parse_problems
from dbt_autofix.migrate.gitops import Git
from dbt_autofix.migrate.loop import CheckResult, Task, Workbench, attempt
from dbt_autofix.migrate.prompts import guides, implement, review
from dbt_autofix.migrate.state import Answers, State
from dbt_autofix.verify.progress import Progress


def _log(level, code, name, msg):
    return json.dumps({"info": {"level": level, "code": code, "name": name, "msg": msg}, "data": {}})


# --- parsing dbt's JSON log ---------------------------------------------------------------------------------------


def test_parse_v2_errors_with_file_and_line():
    out = "\n".join(
        [
            "not json",
            _log("info", "", "Hello", "Loading profiles.yml"),
            _log(
                "error",
                "1060",
                "UnusedConfigKey",
                "[error] [UnusedConfigKey (dbt1060)]: Ignored unexpected key `x`.\n  --> models/a.yml:4:7",
            ),
            _log(
                "error",
                "209",
                "FunctionResolutionFailed",
                "[error] Failed to resolve least\n  --> models/b.sql:3:3 (t/compiled/p/models/b.sql:3:3)",
            ),
            _log("warn", "", "W", "a warning --> models/c.sql:1:1"),
        ]
    )
    problems = parse_problems(out)
    assert [(p.code, p.file, p.line) for p in problems] == [("1060", "models/a.yml", 4), ("209", "models/b.sql", 3)]
    assert problems[0].group == "1060:models/a.yml"
    assert len(parse_problems(out, include_warnings=True)) == 3


def test_parse_v1_error_dedupes_summary_and_finds_file_in_parens():
    msg = "Compilation Error in model orders (models/orders.sql)\n  'foo' is undefined"
    out = "\n".join(
        [
            _log("error", "Z", "RunResultError", msg),
            _log("error", "Z", "RunResultError", msg),
            _log("error", "Z", "X", "Encountered an error:\nsomething"),
        ]
    )
    problems = parse_problems(out)
    assert len(problems) == 1
    assert problems[0].file == "models/orders.sql"


def test_fingerprint_ignores_numbers_and_quoted_names():
    a = Problem("1060", "U", "Ignored key `a` at line 4", "models/a.yml")
    b = Problem("1060", "U", "Ignored key `b` at line 9", "models/a.yml")
    c = Problem("1060", "U", "Ignored key `a` at line 4", "models/other.yml")
    assert a.fingerprint == b.fingerprint
    assert a.fingerprint != c.fingerprint


# --- agents -------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "mode", "expected"),
    [
        ("claude", "edit", ["--permission-mode", "acceptEdits"]),
        ("claude", "read", ["--permission-mode", "plan"]),
        ("codex", "edit", ["--sandbox", "workspace-write"]),
        ("codex", "read", ["--sandbox", "read-only"]),
        ("opencode", "read", ["--agent", "plan"]),
        ("agy", "edit", ["--mode", "accept-edits"]),
        ("agy", "read", ["--mode", "plan"]),
    ],
)
def test_agent_commands(name, mode, expected, tmp_path):
    cmd = Agent(name).command("do it", tmp_path / "p.md", tmp_path, mode)
    assert cmd[0] == name
    assert "do it" in cmd
    joined = " ".join(cmd)
    assert " ".join(expected) in joined


def test_claude_agents_never_get_bash(tmp_path):
    for mode in ("edit", "read"):
        cmd = Agent("claude").command("x", tmp_path / "p.md", tmp_path, mode)
        assert cmd[cmd.index("--disallowedTools") + 1] == "Bash"
        assert "Bash" not in cmd[cmd.index("--allowedTools") + 1 : cmd.index("--disallowedTools")]


def test_custom_agent_template(tmp_path):
    cmd = Agent("custom", custom_cmd="my-agent --file {prompt_file} --mode {mode}").command(
        "x", tmp_path / "p.md", tmp_path, "read"
    )
    assert cmd == ["my-agent", "--file", str(tmp_path / "p.md"), "--mode", "read"]


def test_unknown_agent_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="Unknown agent"):
        Agent("nope").command("x", tmp_path / "p.md", tmp_path, "edit")


def test_extract_json_takes_the_last_object():
    text = 'I looked at {"not": "this"} and then:\n```json\n{"status": "fixed", "summary": "ok {braces}"}\n```'
    assert extract_json(text) == {"status": "fixed", "summary": "ok {braces}"}
    assert extract_json("no json here") is None


# --- prompts ------------------------------------------------------------------------------------------------------


def test_prompts_carry_the_rules_and_guides():
    p = implement("Goal X.", "- problem")
    assert "Goal X." in p and "- problem" in p
    assert "Do not run git, dbt" in p
    assert "static_analysis='off'" in p
    assert "Custom configurations" in guides()  # the manual_fixes guides
    r = review("Goal X.", "- problem", "+ diff")
    assert "Assume the change below is wrong" in r
    assert "+ diff" in r


# --- git ----------------------------------------------------------------------------------------------------------


def _repo(tmp_path: Path) -> Git:
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=tmp_path, check=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=tmp_path, check=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=tmp_path, check=True)
    (tmp_path / "a.sql").write_text("select 1\n")
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=tmp_path, check=True)
    return Git(tmp_path)


def test_git_diff_includes_new_files_and_discard_removes_them(tmp_path):
    git = _repo(tmp_path)
    (tmp_path / "a.sql").write_text("select 2\n")
    (tmp_path / "new.sql").write_text("select 3\n")
    changed = git.changed_files()
    assert sorted(changed) == ["a.sql", "new.sql"]
    diff = git.diff(changed)
    assert "+select 2" in diff and "+select 3" in diff
    git.discard(changed)
    assert git.is_clean()
    assert not (tmp_path / "new.sql").exists()
    assert (tmp_path / "a.sql").read_text() == "select 1\n"


def test_git_commit_names_only_given_files(tmp_path):
    git = _repo(tmp_path)
    (tmp_path / "a.sql").write_text("select 2\n")
    (tmp_path / "other.sql").write_text("select 9\n")
    sha = git.commit(["a.sql"], "fix a")
    assert sha
    assert git.changed_files() == ["other.sql"]


def test_exclude_locally_is_idempotent(tmp_path):
    git = _repo(tmp_path)
    git.exclude_locally("/.dbt-autofix/")
    git.exclude_locally("/.dbt-autofix/")
    (tmp_path / ".dbt-autofix").mkdir()
    (tmp_path / ".dbt-autofix" / "x").write_text("y")
    assert git.is_clean()
    assert (tmp_path / ".git" / "info" / "exclude").read_text().count("/.dbt-autofix/") == 1


# --- the attempt loop, with a scripted agent ----------------------------------------------------------------------


class ScriptedAgent:
    """Edits a file on implement, and answers reviews from a queue of verdicts."""

    name = "scripted"

    def __init__(self, project: Path, reviews: list[bool], status: str = "fixed", edit: bool = True):
        self.project, self.reviews, self.status, self.edit = project, list(reviews), status, edit
        self.calls: list[str] = []

    def run(self, prompt, cwd, mode, log_dir, label):
        self.calls.append(label.split("-", 1)[1].split("-")[0])
        if mode == "read":
            ok = self.reviews.pop(0) if self.reviews else True
            body = {"approve": ok, "issues": [] if ok else ["changes the result in a.sql:1"]}
        else:
            if self.edit:
                (self.project / "a.sql").write_text(f"select {100 + len(self.calls)}\n")
            body = {"status": self.status, "summary": "did a thing"}
        return AgentResult(text=json.dumps(body), exit_code=0, seconds=0.1)


def _bench(tmp_path: Path, agent, max_attempts=2) -> Workbench:
    git = _repo(tmp_path)
    state = State(
        project_dir=str(tmp_path),
        base_branch="main",
        base_commit=git.head(),
        v1_command="v1",
        v2_command="v2",
        agent="scripted",
        answers=Answers(),
    )
    run_dir = tmp_path / ".dbt-autofix" / "migrate"
    git.exclude_locally("/.dbt-autofix/")
    return Workbench(
        project_dir=tmp_path,
        git=git,
        agent=agent,
        state=state,
        state_path=run_dir / "state.json",  # type: ignore[arg-type]
        run_dir=run_dir,
        progress=Progress(run_dir / "progress.log", quiet=True),
        max_attempts=max_attempts,
    )


TASK = Task(phase="v2_compile", group="1060:a.sql", problems="- bad", goal="Fix it.")


def test_approved_and_checked_fix_is_committed(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[True, True])
    bench = _bench(tmp_path, agent)
    outcome = attempt(bench, TASK, lambda: CheckResult(True))
    assert outcome.committed
    assert agent.calls == ["implement", "review1.1", "review1.2"]
    assert bench.git.is_clean(("." + "dbt-autofix/",))
    assert bench.state.commits[0].group == "1060:a.sql"


def test_review_objection_goes_to_the_fixer_then_rereview(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[False, True, True, True])
    bench = _bench(tmp_path, agent)
    outcome = attempt(bench, TASK, lambda: CheckResult(True))
    assert outcome.committed
    assert agent.calls == ["implement", "review1.1", "review1.2", "fixer", "review2.1", "review2.2"]


def test_failed_check_rolls_back_and_blocks_after_max_attempts(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[True] * 10)
    bench = _bench(tmp_path, agent, max_attempts=2)
    first = attempt(bench, TASK, lambda: CheckResult(False, "still broken"))
    assert first.retry and not first.committed
    assert (tmp_path / "a.sql").read_text() == "select 1\n"  # rolled back
    second = attempt(bench, TASK, lambda: CheckResult(False, "still broken"))
    assert second.blocked
    assert "gave up after 2 attempts" in bench.state.blocked["1060:a.sql"].reason


def test_needs_human_without_changes_is_set_aside_at_once(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[], status="needs_human", edit=False)
    bench = _bench(tmp_path, agent)
    outcome = attempt(bench, TASK, lambda: CheckResult(True))
    assert outcome.blocked
    assert agent.calls == ["implement"]


def test_upstream_bug_is_recorded_for_upvoting(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[True, True], status="upstream_bug")
    bench = _bench(tmp_path, agent)
    attempt(bench, TASK, lambda: CheckResult(True))
    assert bench.state.upstream_issues[0].group == "1060:a.sql"
    assert (
        "Static analysis turned off"
        in subprocess.run(
            ["git", "log", "-1", "--format=%B"], cwd=tmp_path, capture_output=True, text=True, check=True
        ).stdout
    )


def test_edits_outside_the_project_are_discarded(tmp_path):
    repo = tmp_path
    project = repo / "proj"
    project.mkdir()
    agent = ScriptedAgent(repo, reviews=[], edit=True)  # edits repo/a.sql, outside proj/
    bench = _bench(repo, agent)
    bench.project_dir = project
    outcome = attempt(bench, TASK, lambda: CheckResult(True))
    assert not outcome.committed
    assert (repo / "a.sql").read_text() == "select 1\n"


def test_changes_that_predate_the_run_are_never_touched(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[True, True])
    bench = _bench(tmp_path, agent)
    (tmp_path / "mine.txt").write_text("uncommitted, not ours\n")
    bench.state.preexisting_changes = ["mine.txt"]
    outcome = attempt(bench, TASK, lambda: CheckResult(False, "fail on purpose"))
    assert outcome.retry
    assert (tmp_path / "mine.txt").read_text() == "uncommitted, not ours\n"  # not rolled back
    attempt(bench, TASK, lambda: CheckResult(True))
    assert "mine.txt" in bench.git.changed_files()  # not committed either
