"""Run one headless agent turn with whichever coding-agent CLI the user has.

The migration is a plain script: it owns the loop, git, dbt and the verify gate. Agents are called only for steps
that need judgment (implement a fix, review a diff, apply review feedback). Each call is a fresh process, so the
implementer and its reviewers never share context. Agents edit files and nothing else: the script runs dbt and git.

Supported out of the box: Claude Code, Codex, OpenCode, Antigravity. Anything else works through --agent-cmd, a
command template that receives the prompt file path as {prompt_file} and the project as {cwd}.
"""

from __future__ import annotations

import json
import shlex
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Optional

Mode = Literal["edit", "read"]

# Tools a Claude Code agent may use. No Bash: the orchestrator runs dbt and git, agents only read and edit.
_CLAUDE_EDIT_TOOLS = "Read Edit Write Glob Grep WebFetch(domain:docs.getdbt.com) WebFetch(domain:github.com)"
_CLAUDE_READ_TOOLS = "Read Glob Grep WebFetch(domain:docs.getdbt.com) WebFetch(domain:github.com)"


@dataclass
class AgentResult:
    text: str
    exit_code: int
    seconds: float
    cost_usd: Optional[float] = None
    """Only when the CLI reports it (Claude Code's JSON output does)."""


@dataclass
class Agent:
    name: str
    model: Optional[str] = None
    custom_cmd: Optional[str] = None
    timeout_seconds: int = 1800

    def command(self, prompt: str, prompt_file: Path, cwd: Path, mode: Mode) -> list[str]:
        if self.custom_cmd:
            return shlex.split(self.custom_cmd.format(prompt_file=prompt_file, cwd=cwd, mode=mode))
        model = ["--model", self.model] if self.model else []
        if self.name == "claude":
            tools = _CLAUDE_EDIT_TOOLS if mode == "edit" else _CLAUDE_READ_TOOLS
            permission = "acceptEdits" if mode == "edit" else "plan"
            return [
                "claude",
                "-p",
                prompt,
                "--output-format",
                "json",
                "--permission-mode",
                permission,
                "--allowedTools",
                *tools.split(),
                "--disallowedTools",
                "Bash",
                *model,
            ]
        if self.name == "codex":
            sandbox = "workspace-write" if mode == "edit" else "read-only"
            return ["codex", "exec", "--sandbox", sandbox, "--cd", str(cwd), "--skip-git-repo-check", *model, prompt]
        if self.name == "opencode":
            agent = ["--agent", "plan"] if mode == "read" else []
            return ["opencode", "run", *agent, *model, prompt]
        if self.name == "agy":
            agy_mode = "accept-edits" if mode == "edit" else "plan"
            return ["agy", "-p", prompt, "--mode", agy_mode, *model]
        raise ValueError(f"Unknown agent {self.name!r}. Use one of {', '.join(KNOWN_AGENTS)} or --agent-cmd.")

    def run(self, prompt: str, cwd: Path, mode: Mode, log_dir: Path, label: str) -> AgentResult:
        log_dir.mkdir(parents=True, exist_ok=True)
        prompt_file = log_dir / f"{label}.prompt.md"
        prompt_file.write_text(prompt)
        cmd = self.command(prompt, prompt_file.resolve(), cwd, mode)
        start = time.monotonic()
        try:
            proc = subprocess.run(
                cmd, cwd=cwd, capture_output=True, text=True, timeout=self.timeout_seconds, check=False
            )
            code, out, err = proc.returncode, proc.stdout, proc.stderr
        except subprocess.TimeoutExpired as e:
            code, out, err = 124, _text(e.stdout), _text(e.stderr) + f"\ntimed out after {self.timeout_seconds}s"
        seconds = time.monotonic() - start
        (log_dir / f"{label}.out.txt").write_text(out + ("\n--- stderr ---\n" + err if err.strip() else ""))
        text, cost = out, None
        if self.name == "claude" and not self.custom_cmd:
            text, cost = _claude_json(out)
        return AgentResult(text=text, exit_code=code, seconds=seconds, cost_usd=cost)


KNOWN_AGENTS = ("claude", "codex", "opencode", "agy")


def _text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    return value if isinstance(value, str) else ""


def _claude_json(out: str) -> tuple[str, Optional[float]]:
    try:
        data = json.loads(out)
    except json.JSONDecodeError:
        return out, None
    if not isinstance(data, dict):
        return out, None
    return str(data.get("result", "")), data.get("total_cost_usd")


def detect_agent(preferred: Optional[str] = None) -> Optional[str]:
    """The agent CLI to use: the preferred one if installed, else the first installed in KNOWN_AGENTS order."""

    if preferred:
        return preferred if shutil.which(preferred) else None
    return next((name for name in KNOWN_AGENTS if shutil.which(name)), None)


def extract_json(text: str) -> Optional[dict]:
    """The last JSON object in an agent's reply (agents often wrap it in prose or a code fence)."""

    decoder = json.JSONDecoder()
    found: Optional[dict] = None
    i = text.find("{")
    while i != -1:
        try:
            obj, end = decoder.raw_decode(text, i)
        except json.JSONDecodeError:
            i = text.find("{", i + 1)
            continue
        if isinstance(obj, dict):
            found = obj
        i = text.find("{", end)
    return found
