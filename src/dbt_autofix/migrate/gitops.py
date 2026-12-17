"""The orchestrator owns git: agents never run it. Commits name only the files a fix touched."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Optional


class GitError(RuntimeError):
    pass


class Git:
    def __init__(self, repo_dir: Path) -> None:
        self.dir = repo_dir

    def _run(self, *args: str, check: bool = True) -> str:
        proc = subprocess.run(["git", *args], cwd=self.dir, capture_output=True, text=True, check=False)
        if check and proc.returncode != 0:
            raise GitError(f"git {' '.join(args)} failed: {proc.stderr.strip() or proc.stdout.strip()}")
        return proc.stdout

    @property
    def root(self) -> Path:
        return Path(self._run("rev-parse", "--show-toplevel").strip())

    def is_repo(self) -> bool:
        return subprocess.run(["git", "rev-parse"], cwd=self.dir, capture_output=True, check=False).returncode == 0

    def current_branch(self) -> str:
        return self._run("rev-parse", "--abbrev-ref", "HEAD").strip()

    def head(self) -> str:
        return self._run("rev-parse", "HEAD").strip()

    def changed_files(self) -> list[str]:
        """Paths (relative to the repo root) that differ from HEAD, untracked files included."""
        out = self._run("status", "--porcelain", "-z", "--untracked-files=all")
        paths = []
        entries = out.split("\0")
        i = 0
        while i < len(entries):
            entry = entries[i]
            if not entry:
                i += 1
                continue
            status, path = entry[:2], entry[3:]
            paths.append(path)
            if status.startswith("R"):
                i += 1  # the rename's source path follows
            i += 1
        return paths

    def is_clean(self, ignore: tuple[str, ...] = ()) -> bool:
        return not [p for p in self.changed_files() if not p.startswith(ignore)]

    def diff(self, paths: Optional[list[str]] = None) -> str:
        """Diff of the working tree against HEAD, new files included."""
        paths = paths if paths is not None else self.changed_files()
        if not paths:
            return ""
        self._run("add", "--intent-to-add", "--", *paths, check=False)
        return self._run("diff", "HEAD", "--", *paths)

    def checkout_new_branch(self, name: str) -> None:
        existing = self._run("branch", "--list", name).strip()
        if existing:
            self._run("checkout", name)
        else:
            self._run("checkout", "-b", name)

    def commit(self, paths: list[str], message: str) -> Optional[str]:
        if not paths:
            return None
        self._run("add", "-A", "--", *paths)
        if not self._run("diff", "--cached", "--name-only").strip():
            return None
        self._run("commit", "-m", message, "--", *paths)
        return self.head()

    def discard(self, paths: list[str]) -> None:
        """Throw away changes to these paths: tracked files go back to HEAD, new files are deleted."""
        if not paths:
            return
        # "In HEAD", not "in the index": diff() marks new files intent-to-add, which puts them in the index.
        tracked = set(self._run("ls-tree", "-r", "--name-only", "HEAD", "--", *paths).splitlines())
        restore = [p for p in paths if p in tracked]
        if restore:
            self._run("reset", "-q", "HEAD", "--", *restore, check=False)
            self._run("checkout", "HEAD", "--", *restore)
        for p in paths:
            if p not in tracked:
                self._run("rm", "-q", "--cached", "--ignore-unmatch", "--", p, check=False)
                target = self.root / p
                if target.is_file():
                    target.unlink()

    def exclude_locally(self, pattern: str) -> None:
        """Keep the run's own files out of git without touching the project's .gitignore."""
        info = Path(self._run("rev-parse", "--git-path", "info/exclude").strip())
        path = info if info.is_absolute() else self.dir / info
        path.parent.mkdir(parents=True, exist_ok=True)
        existing = path.read_text() if path.exists() else ""
        if pattern not in existing.splitlines():
            path.write_text(existing + ("" if existing.endswith("\n") or not existing else "\n") + pattern + "\n")
