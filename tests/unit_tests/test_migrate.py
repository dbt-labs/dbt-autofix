import json
import subprocess
from pathlib import Path

import pytest

from dbt_autofix.migrate.agents import Agent, AgentResult, extract_json
from dbt_autofix.migrate.dbt import DbtCommand, Problem, parse_problems
from dbt_autofix.migrate.gitops import Git
from dbt_autofix.migrate.loop import CheckResult, Task, Workbench, attempt, covers, norm_code
from dbt_autofix.migrate.pipeline import Pipeline, VerifyCompileFailed
from dbt_autofix.migrate.prompts import guides, implement, review
from dbt_autofix.migrate.report import render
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

    def __init__(self, project: Path, reviews: list[bool], status: str = "fixed", edit: bool = True, applies_to=None):
        self.project, self.reviews, self.status, self.edit = project, list(reviews), status, edit
        self.applies_to = applies_to
        self.calls: list[str] = []
        self.prompts: list[str] = []

    def run(self, prompt, cwd, mode, log_dir, label):
        self.calls.append(label.split("-", 1)[1].split("-")[0])
        self.prompts.append(prompt)
        if mode == "read":
            ok = self.reviews.pop(0) if self.reviews else True
            body = {"approve": ok, "issues": [] if ok else ["changes the result in a.sql:1"]}
        else:
            if self.edit:
                (self.project / "a.sql").write_text(f"select {100 + len(self.calls)}\n")
            body = {"status": self.status, "summary": "did a thing", "applies_to": self.applies_to}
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


# --- decisions: an answer reviewed once covers every problem of its kind ------------------------------------------


def _udf_task(file: str, fn: str = "udfs.title_case", code: str = "dbt0209") -> Task:
    msg = f"Function `proj`.{fn} not found"
    return Task(
        phase="static_analysis",
        group=f"{code}:{file}",
        problems=f"- [{code}] at {file}:\n  {msg}",
        goal="Fix it.",
        items=[(code, msg)],
    )


def test_norm_code_treats_spellings_alike():
    assert norm_code("dbt0209") == norm_code("209") == norm_code("DBT209") == "209"
    assert norm_code("dbt1060") != norm_code("209")


def test_scoped_needs_human_is_reviewed_then_reused_without_agent_calls(tmp_path):
    agent = ScriptedAgent(
        tmp_path, reviews=[True, True], status="needs_human", edit=False, applies_to={"code": "209", "match": "udfs."}
    )
    bench = _bench(tmp_path, agent)
    first = attempt(bench, _udf_task("models/a.sql"), lambda: CheckResult(True))
    assert first.blocked
    assert agent.calls == ["implement", "review1.1", "review1.2"]
    assert "every problem with error code 209" in agent.prompts[1]
    [d] = bench.state.decisions
    assert (d.status, d.code, d.match) == ("needs_human", "209", "udfs.")

    second = attempt(bench, _udf_task("models/b.sql", fn="udfs.split_list"), lambda: CheckResult(True))
    assert second.blocked and "same answer as D1" in second.blocked
    assert agent.calls == ["implement", "review1.1", "review1.2"]  # no new call
    assert d.covered == ["dbt0209:models/b.sql"]
    assert "dbt0209:models/b.sql" in bench.state.blocked
    assert "b.sql" not in bench.state.attempts


def test_decision_does_not_cover_other_text_or_codes(tmp_path):
    agent = ScriptedAgent(
        tmp_path, reviews=[True] * 10, status="needs_human", edit=False, applies_to={"code": "209", "match": "udfs."}
    )
    bench = _bench(tmp_path, agent)
    attempt(bench, _udf_task("models/a.sql"), lambda: CheckResult(True))
    d = bench.state.decisions[0]
    assert not covers(d, _udf_task("models/c.sql", fn="other.fn"))
    assert not covers(d, _udf_task("models/c.sql", code="dbt0415"))
    assert covers(d, _udf_task("models/c.sql", code="209"))


def test_rejected_scope_blocks_only_this_problem(tmp_path):
    agent = ScriptedAgent(
        tmp_path, reviews=[False, True], status="needs_human", edit=False, applies_to={"code": "209", "match": None}
    )
    bench = _bench(tmp_path, agent)
    outcome = attempt(bench, _udf_task("models/a.sql"), lambda: CheckResult(True))
    assert outcome.blocked
    assert bench.state.decisions == []
    assert agent.calls == ["implement", "review1.1", "review1.2"]


def test_scope_that_does_not_fit_the_problem_is_ignored_without_review(tmp_path):
    agent = ScriptedAgent(
        tmp_path, reviews=[], status="needs_human", edit=False, applies_to={"code": "209", "match": "not there"}
    )
    bench = _bench(tmp_path, agent)
    attempt(bench, _udf_task("models/a.sql"), lambda: CheckResult(True))
    assert agent.calls == ["implement"]
    assert bench.state.decisions == []
    wrong_code = ScriptedAgent(tmp_path, reviews=[], status="needs_human", edit=False, applies_to={"code": "dbt1060"})
    (tmp_path / "x").mkdir()
    bench2 = _bench(tmp_path / "x", wrong_code)
    attempt(bench2, _udf_task("models/a.sql"), lambda: CheckResult(True))
    assert bench2.state.decisions == []


def _verify_task(uid: str, text: str, phase: str = "verify") -> Task:
    return Task(phase=phase, group=f"verify:{uid}", problems=f"Node {uid} is different.\n{text}", goal="Explain.")


def test_expected_verify_answer_is_reused_only_in_verify_phases(tmp_path):
    agent = ScriptedAgent(
        tmp_path, reviews=[True, True], status="expected", edit=False, applies_to={"match": "_loaded_at_col"}
    )
    bench = _bench(tmp_path, agent)
    attempt(bench, _verify_task("model.p.a", "+ _loaded_at_col,"), lambda: CheckResult(True))
    [d] = bench.state.decisions
    assert d.status == "expected"
    later = attempt(
        bench, _verify_task("model.p.b", "- _loaded_at_col", "final_verify"), lambda: CheckResult(True)
    )
    assert later.status == "expected"
    assert "same answer as D1" in bench.state.accepted_differences["verify:model.p.b"]
    assert agent.calls == ["implement", "review1.1", "review1.2"]
    compile_task = Task(phase="static_analysis", group="x", problems="_loaded_at_col", goal="")
    assert not covers(d, compile_task)


def test_expected_verify_answer_needs_a_match(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[True, True], status="expected", edit=False, applies_to={"code": "209"})
    bench = _bench(tmp_path, agent)
    attempt(bench, _verify_task("model.p.a", "diff"), lambda: CheckResult(True))
    assert bench.state.decisions == []


def test_later_prompts_carry_earlier_answers(tmp_path):
    agent = ScriptedAgent(tmp_path, reviews=[], status="needs_human", edit=False)
    bench = _bench(tmp_path, agent)
    attempt(bench, _udf_task("models/a.sql"), lambda: CheckResult(True))
    attempt(bench, _udf_task("models/b.sql", code="dbt0415"), lambda: CheckResult(True))
    assert "Earlier answers in this run" not in agent.prompts[0]
    assert "dbt0209:models/a.sql: did a thing" in agent.prompts[1]


def test_report_lists_decisions_and_what_they_covered(tmp_path):
    agent = ScriptedAgent(
        tmp_path, reviews=[True, True], status="needs_human", edit=False, applies_to={"code": "209", "match": "udfs."}
    )
    bench = _bench(tmp_path, agent)
    attempt(bench, _udf_task("models/a.sql"), lambda: CheckResult(True))
    attempt(bench, _udf_task("models/b.sql"), lambda: CheckResult(True))
    text = render(bench.state, None)
    assert "## Answers reused across problems" in text
    assert "**D1** (needs_human, covers code 209 and `udfs.`" in text
    assert "  - also dbt0209:models/b.sql" in text


def test_compile_loop_answers_a_whole_kind_after_one_agent_task_and_one_compile(tmp_path):
    agent = ScriptedAgent(
        tmp_path, reviews=[True, True], status="needs_human", edit=False, applies_to={"code": "209", "match": "udfs."}
    )
    bench = _bench(tmp_path, agent)
    v = DbtCommand("dbt", tmp_path)
    pipe = Pipeline(bench, v, v, [])
    problems = [
        Problem("dbt0209", "E", f"Function `p`.udfs.f{i} not found --> models/m{i}.sql:1", f"models/m{i}.sql", 1)
        for i in range(4)
    ]
    compiles = []

    def fake(static_analysis):
        compiles.append(static_analysis)
        return problems

    pipe.v2_problems = fake  # type: ignore[method-assign]
    pipe.compile_loop("static_analysis", 4, "strict", "Fix it.")
    assert compiles == ["strict"]
    assert agent.calls == ["implement", "review1.1", "review1.2"]
    assert len(bench.state.blocked) == 4
    assert len(bench.state.decisions[0].covered) == 3


def test_verify_steps_down_static_analysis_when_v2_cannot_compile_at_the_goal(tmp_path):
    bench = _bench(tmp_path, ScriptedAgent(tmp_path, reviews=[]))
    v = DbtCommand("dbt", tmp_path)
    pipe = Pipeline(bench, v, v, [])
    tried = []

    def fake(label, static_analysis):
        tried.append(static_analysis)
        if static_analysis != "off":
            raise VerifyCompileFailed("dbt0209")
        return "report"

    pipe.run_verify = fake  # type: ignore[method-assign]
    assert pipe._verify_at_best_level("x", "strict") == ("report", "off")
    assert tried == ["strict", "baseline", "off"]

    def never(label, static_analysis):
        raise VerifyCompileFailed("broken")

    pipe.run_verify = never  # type: ignore[method-assign]
    with pytest.raises(VerifyCompileFailed):
        pipe._verify_at_best_level("x", "strict")
