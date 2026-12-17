"""Compare dbt v1 and dbt v2 compiles of the same project."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("dbt-autofix")
except PackageNotFoundError:  # pragma: no cover - running from a source tree
    __version__ = "0.0.0"
