"""Result object returned by collekt collection operations."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from collekt.core.changes import Changes
from collekt.core.reporting import Summary, describe_changes
from collekt.sources.base import SourceResult


@dataclass(frozen=True)
class Result:
    """Result returned by collekt fetch operations.

    `changes` tells what this run added, updated, or removed compared with the
    previous run of the same request (`None` for a dry run). Poll for new data
    by re-running a request and checking it.

    Example:
        ```python
        result = fetcher.download()
        for change in result.changes.added + result.changes.updated:
            print(change.source, change.path)
        ```
    """

    output_dir: Path
    manifest_path: Path
    files: tuple[Path, ...]
    results: tuple[SourceResult, ...]
    summary: Summary
    changes: Changes | None = None

    def __str__(self) -> str:
        """Return a compact human-readable rendering."""
        lines = [str(self.summary), f"manifest: {self.manifest_path}"]
        if self.changes is not None:
            lines.append(describe_changes(self.changes))
        for item in self.results:
            target = item.path if item.path is not None else item.message
            lines.append(f"  {item.source}: {item.status.value} -> {target}")
        return "\n".join(lines)

    __repr__ = __str__

    def render(self) -> None:
        """Print the result summary and per-source statuses.

        Example:
            ```python
            result = fetcher.plan()
            result.render()
            ```
        """
        print(self)
