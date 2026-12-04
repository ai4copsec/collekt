"""Detect what a re-executed request added, updated, or removed.

Every output a run keeps is described by a `key` (what it is) and a `revision`
(which version of it). The key is the adapter's `item_id` when it sets one (a
catalogue product id, say), else the output path relative to the request
directory. The revision is the adapter's `revision` when it sets one, else a
checksum of the output. Comparing these with the previous manifest of the same
request tells new data from data already collected, independently of the cache
policy or of whether a file was downloaded again.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from collekt.sources.base import SourceResult, SourceStatus

KEPT = (SourceStatus.DOWNLOADED, SourceStatus.REUSED)
_CHUNK = 1 << 20


@dataclass(frozen=True)
class Change:
    """One output that was added, updated, or removed.

    Attributes:
        source: Name of the source that produced the output.
        key: What the output is (see the module docstring).
        path: The output path relative to the request directory, if known.
    """

    source: str
    key: str
    path: str | None = None

    def as_dict(self) -> dict[str, Any]:
        """Return the change as a JSON-serializable mapping."""
        return {"source": self.source, "key": self.key, "path": self.path}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Change:
        """Read a change written by `as_dict`."""
        return cls(source=data["source"], key=data["key"], path=data.get("path"))


@dataclass(frozen=True)
class Changes:
    """What changed between a run and an earlier one.

    Example:

    ```python
    result = Fetcher(request, config=config).download()
    for change in result.changes.added:
        print(change.source, change.path)
    ```

    Attributes:
        added: Outputs the earlier run did not have.
        updated: Outputs whose revision changed.
        removed: Outputs that disappeared, for sources that completed this run.
        unchanged: Number of outputs with the same revision, or `None` when not
            counted (changes merged over several polls of a `Watch`).
        previous_run: When the run compared against was made (its manifest's
            `generated_at`), or `None` if there was none.
    """

    added: tuple[Change, ...] = ()
    updated: tuple[Change, ...] = ()
    removed: tuple[Change, ...] = ()
    unchanged: int | None = 0
    previous_run: str | None = None

    def as_dict(self) -> dict[str, Any]:
        """Return the changes as a JSON-serializable mapping, as in the manifest."""
        return {
            "previous_run": self.previous_run,
            "added": [change.as_dict() for change in self.added],
            "updated": [change.as_dict() for change in self.updated],
            "removed": [change.as_dict() for change in self.removed],
            "unchanged": self.unchanged,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Changes:
        """Read changes written by `as_dict`."""
        return cls(
            added=tuple(Change.from_dict(item) for item in data.get("added", [])),
            updated=tuple(Change.from_dict(item) for item in data.get("updated", [])),
            removed=tuple(Change.from_dict(item) for item in data.get("removed", [])),
            unchanged=data.get("unchanged"),
            previous_run=data.get("previous_run"),
        )


def read_manifest(path: Path) -> dict[str, Any] | None:
    """Return the manifest at `path`, or `None` if it is missing or unreadable."""
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return manifest if isinstance(manifest, dict) else None


def recorded_revisions(manifest_path: Path, source: str) -> dict[str, str]:
    """Return the revision the manifest at `manifest_path` recorded for each key of `source`.

    An adapter whose provider versions its items (a catalogue `updated` time,
    say) uses this to download an item again when the provider's revision no
    longer matches the cached file's, instead of reusing the old file.
    """
    return {
        entry["key"]: entry["revision"]
        for entry in (read_manifest(manifest_path) or {}).get("files", [])
        if entry.get("source") == source and entry.get("key") and entry.get("revision")
    }


def relative_path(path: Path | None, request_dir: Path) -> str | None:
    """Return `path` relative to `request_dir` when inside it, else as given.

    Paths use `/` on every platform, so manifests written on one OS match on another.
    """
    if path is None:
        return None
    return (path.relative_to(request_dir) if path.is_relative_to(request_dir) else path).as_posix()


def output_key(result: SourceResult, request_dir: Path) -> str | None:
    """Return what an output is: the adapter's `item_id`, else its relative path."""
    return result.item_id or relative_path(result.path, request_dir)


def checksum(path: Path) -> str:
    """Return a SHA-256 revision for a file, or for a directory's listing.

    A directory (e.g. an unpacked Sentinel `.SAFE`) is summarised by the sorted
    relative paths and sizes of its files rather than their full content.
    """
    digest = hashlib.sha256()
    if path.is_dir():
        for item in sorted(p for p in path.rglob("*") if p.is_file()):
            digest.update(f"{item.relative_to(path).as_posix()}\0{item.stat().st_size}\n".encode())
    else:
        with path.open("rb") as handle:
            while chunk := handle.read(_CHUNK):
                digest.update(chunk)
    return f"sha256:{digest.hexdigest()}"


def with_revisions(
    results: tuple[SourceResult, ...], request_dir: Path, previous: dict[str, Any] | None
) -> tuple[SourceResult, ...]:
    """Give every kept output a revision, reusing the previous one for reused files.

    A reused output whose key and path match the previous manifest keeps its
    recorded revision, so unchanged cached files are not hashed again.
    """
    known = {
        (entry.get("source"), entry.get("key"), entry.get("path")): entry.get("revision")
        for entry in (previous or {}).get("files", [])
    }
    revised = []
    for result in results:
        if result.status in KEPT and result.revision is None and result.path is not None and result.path.exists():
            revision = None
            if result.status == SourceStatus.REUSED:
                identity = (result.source, output_key(result, request_dir), relative_path(result.path, request_dir))
                revision = known.get(identity)
            result = replace(result, revision=revision or checksum(result.path))
        revised.append(result)
    return tuple(revised)


def diff_outputs(previous: dict[str, Any] | None, current: list[dict[str, Any]], incomplete: set[str]) -> Changes:
    """Compare this run's kept outputs with the previous manifest of the request.

    Removals are reported only for sources that kept outputs this time without
    any warning, so a transient provider failure or a disabled source is not
    mistaken for withdrawn data.

    Example:
        ```python
        changes = diff_outputs(previous_manifest, manifest["files"], incomplete=set())
        new_keys = [change.key for change in changes.added]
        ```

    Args:
        previous: The previous manifest, or `None` on the first run.
        current: This run's manifest `files` entries (with `source`, `key`,
            `path`, `revision`, and `status`).
        incomplete: Sources with a skipped or failed result in this run.

    Returns:
        The `Changes`; `previous_run` is the previous manifest's `generated_at`.
    """
    before = {(entry.get("source"), _entry_key(entry)): entry for entry in (previous or {}).get("files", [])}
    after = {(entry["source"], entry["key"]): entry for entry in current}
    added, updated, unchanged = [], [], 0
    for identity, entry in after.items():
        old = before.get(identity)
        if old is None:
            added.append(_brief(entry))
        elif old.get("revision") != entry.get("revision"):
            updated.append(_brief(entry))
        else:
            unchanged += 1
    complete = {entry["source"] for entry in current} - incomplete
    removed = [
        _brief(old | {"key": key})
        for (source, key), old in before.items()
        if (source, key) not in after and source in complete
    ]
    return Changes(
        added=tuple(added),
        updated=tuple(updated),
        removed=tuple(removed),
        unchanged=unchanged,
        previous_run=(previous or {}).get("generated_at"),
    )


def _entry_key(entry: dict[str, Any]) -> str | None:
    """Return a manifest entry's key; manifests before keys existed fall back to the path."""
    return entry.get("key") or entry.get("path")


def _brief(entry: dict[str, Any]) -> Change:
    return Change(source=entry.get("source"), key=_entry_key(entry), path=entry.get("path"))
