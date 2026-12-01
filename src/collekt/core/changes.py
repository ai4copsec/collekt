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
from dataclasses import replace
from pathlib import Path
from typing import Any

from collekt.sources.base import SourceResult, SourceStatus

KEPT = (SourceStatus.DOWNLOADED, SourceStatus.REUSED)
_CHUNK = 1 << 20


def read_manifest(path: Path) -> dict[str, Any] | None:
    """Return the manifest at `path`, or `None` if it is missing or unreadable."""
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return manifest if isinstance(manifest, dict) else None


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


def diff_outputs(
    previous: dict[str, Any] | None, current: list[dict[str, Any]], incomplete: set[str]
) -> dict[str, Any]:
    """Compare this run's kept outputs with the previous manifest of the request.

    Removals are reported only for sources that kept outputs this time without
    any warning, so a transient provider failure or a disabled source is not
    mistaken for withdrawn data.

    Example:
        ```python
        changes = diff_outputs(previous_manifest, manifest["files"], incomplete=set())
        new_keys = [item["key"] for item in changes["added"]]
        ```

    Args:
        previous: The previous manifest, or `None` on the first run.
        current: This run's manifest `files` entries (with `source`, `key`,
            `path`, `revision`, and `status`).
        incomplete: Sources with a skipped or failed result in this run.

    Returns:
        A mapping with `previous_run` (the previous manifest's `generated_at`),
        `added`, `updated`, and `removed` lists of `{source, key, path}`, and an
        `unchanged` count.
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
    return {
        "previous_run": (previous or {}).get("generated_at"),
        "added": added,
        "updated": updated,
        "removed": removed,
        "unchanged": unchanged,
    }


def _entry_key(entry: dict[str, Any]) -> str | None:
    """Return a manifest entry's key; manifests before keys existed fall back to the path."""
    return entry.get("key") or entry.get("path")


def _brief(entry: dict[str, Any]) -> dict[str, Any]:
    return {"source": entry.get("source"), "key": _entry_key(entry), "path": entry.get("path")}
