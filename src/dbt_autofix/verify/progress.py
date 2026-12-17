"""A timestamped progress log at a known path, so a run can be checked from outside while it works."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from rich.console import Console

_console = Console(stderr=True)


class Progress:
    def __init__(self, log_file: Path, quiet: bool = False) -> None:
        self.log_file = log_file
        self.quiet = quiet
        log_file.parent.mkdir(parents=True, exist_ok=True)

    def log(self, message: str, done: Optional[int] = None, total: Optional[int] = None) -> None:
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        counter = f"[{done}/{total}] " if done is not None and total is not None else ""
        line = f"{stamp} {counter}{message}"
        with self.log_file.open("a") as f:
            f.write(line + "\n")
        if not self.quiet:
            _console.print(line, markup=False, highlight=False, soft_wrap=True)
