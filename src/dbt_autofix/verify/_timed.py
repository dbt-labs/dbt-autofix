"""Run one command and record its wall time and peak memory.

Runs in its own process so peak memory belongs to this command alone (getrusage reports the largest child so far).
Usage: python -m dbt_autofix.verify._timed RESULT_JSON LOG_FILE -- CMD...
"""

from __future__ import annotations

import json
import subprocess
import sys
import time


def main(argv: list[str]) -> int:
    result_path, log_path, sep, *cmd = argv
    if sep != "--" or not cmd:
        print("usage: python -m dbt_autofix.verify._timed RESULT_JSON LOG_FILE -- CMD...", file=sys.stderr)  # noqa: T201
        return 2
    start = time.perf_counter()
    with open(log_path, "w") as log:
        exit_code = subprocess.call(cmd, stdout=log, stderr=subprocess.STDOUT)
    wall = time.perf_counter() - start

    max_rss = None
    try:
        import resource

        raw = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        max_rss = raw if sys.platform == "darwin" else raw * 1024  # macOS reports bytes, Linux kilobytes
    except ImportError:  # Windows
        pass

    with open(result_path, "w") as f:
        json.dump({"exit_code": exit_code, "wall_seconds": wall, "max_rss_bytes": max_rss}, f)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
