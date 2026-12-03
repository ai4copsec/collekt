"""Watch one region and time interval for newly available data.

A `Watch` is a persisted request with a handle. Every poll downloads into the
same collection directory, so cached data is reused and each poll's `changes`
compare against the previous poll, even when the interval ends at `"now"` and
grows between polls. The changes of every poll are kept, so the watch can be
asked what is new since any earlier time.

```
<output_dir>/watches/<handle>/
  watch.json      # the watched request and datasets
  history.json    # one entry per poll: time, resolved end, summary, changes
  poll.lock       # held while a poll runs, so polls of one watch never overlap
  data/           # the collection directory (manifest.json + source files)
```
"""

from __future__ import annotations

import hashlib
import json
import re
import warnings
from dataclasses import replace
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

from filelock import FileLock, Timeout

from collekt.core.batching import validate_batch_days
from collekt.core.changes import Change, Changes
from collekt.core.datasets import DatasetConfig
from collekt.core.fetcher import Fetcher
from collekt.core.manifest import utc_timestamp
from collekt.core.request import NOW, Region, Request, parse_datetime
from collekt.core.result import Result
from collekt.sources.base import ProgressCallback, null_progress
from collekt.sources.batching.common import staged_output

WATCHES_DIR = "watches"
SPEC_NAME = "watch.json"
HISTORY_NAME = "history.json"
LOCK_NAME = "poll.lock"
DATA_DIR = "data"
_HANDLE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


class Watch:
    """A persisted request that is polled for newly available data.

    Create a watch once, then poll it repeatedly. Its start is fixed when it is
    first created (`"now"` then means "from creation on"); an end of `"now"` is
    resolved again at every poll, so the watched interval grows. Creating it
    again for the same request returns it unchanged, so a script may call
    `create` before every `poll`.

    Example:
        ```python
        import collekt

        request = collekt.Request(region=collekt.Region.from_bbox((4.0, 6.0, 58.0, 60.0)), start="now", end="now")
        config = collekt.DatasetConfig(collekt.CopernicusDataSpace("copernicus_s1_grd"))
        watch = collekt.Watch.create(request, config, "collections", name="spill-north-sea")

        result = watch.poll()
        for change in result.changes.added:
            print(change.source, change.path)

        # Later, from another process:
        watch = collekt.Watch.open("spill-north-sea", "collections")
        print(watch.changes(since="2026-12-01T12:00:00Z"))
        ```
    """

    def __init__(self, directory: Path, spec: dict[str, Any]) -> None:
        self._directory = directory
        self._spec = spec

    @classmethod
    def create(
        cls,
        request: Request,
        config: DatasetConfig,
        output_dir: str | Path,
        *,
        name: str | None = None,
        conf_dir: str | Path | None = None,
        batch_days: int | None = None,
    ) -> Watch:
        """Create a watch, or return the existing one for the same request.

        A relative start (`"now"`, or none for the current UTC day) is fixed
        when the watch is first created, and so is an unset end (the end of the
        start day). Creating the watch again later with the same relative
        bounds returns the existing watch.

        Args:
            request: Region and time interval to watch. Use `end="now"` for an
                interval that grows with every poll.
            config: Datasets to collect.
            output_dir: Root directory of collections; the watch lives under
                `watches/<handle>/` in it.
            name: Handle of the watch. If omitted, a handle is derived from the
                region, interval, and datasets.
            conf_dir: Optional configuration directory that extends the bundled
                catalog.
            batch_days: Maximum UTC calendar days per retrieval group.

        Returns:
            The created or existing watch.

        Raises:
            ValueError: If `name` is not a plain name, or a watch of that name
                already exists for a different request.
        """
        validate_batch_days(batch_days)
        identity = _normalized(
            {
                "region": request.region.as_dict(),
                "requested_start": _requested(request.start, request.start_datetime),
                "requested_end": _requested(request.end, request.end_datetime),
                "metadata": dict(request.metadata),
                "datasets": config.as_dict()["datasets"],
                "conf_dir": str(Path(conf_dir).expanduser().resolve()) if conf_dir is not None else None,
                "batch_days": batch_days,
            }
        )
        handle = name or hashlib.sha1(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:10]
        if not _HANDLE.match(handle):
            raise ValueError(f"watch name must be letters, digits, '.', '_' or '-': {handle!r}")
        directory = Path(output_dir).expanduser() / WATCHES_DIR / handle
        existing = _read_json(directory / SPEC_NAME)
        if existing is not None:
            if _identity(existing["spec"]) != identity:
                raise ValueError(f"watch {handle!r} already exists for a different request")
            return cls(directory, existing["spec"])
        start = request.resolved().start_datetime
        if request.end is None:
            # Unset, the end is the end of the start day; for a start of "now" that is the creation day.
            end = utc_timestamp(datetime.combine(start.date(), time.max, tzinfo=UTC))
        else:
            end = identity["requested_end"]
        spec = identity | {"start": utc_timestamp(start), "end": end}
        _write_json(directory / SPEC_NAME, {"handle": handle, "created_at": utc_timestamp(), "spec": spec})
        return cls(directory, spec)

    @classmethod
    def open(cls, handle: str, output_dir: str | Path) -> Watch:
        """Open an existing watch by its handle.

        Raises:
            ValueError: If no watch of that handle exists under `output_dir`.
        """
        directory = Path(output_dir).expanduser() / WATCHES_DIR / handle
        stored = _read_json(directory / SPEC_NAME) if _HANDLE.match(handle) else None
        if stored is None:
            raise ValueError(f"no watch {handle!r} under {output_dir}")
        return cls(directory, stored["spec"])

    @classmethod
    def list(cls, output_dir: str | Path) -> list[Watch]:
        """Return every watch under `output_dir`, sorted by handle.

        A watch whose `watch.json` cannot be read is skipped with a warning.
        """
        root = Path(output_dir).expanduser() / WATCHES_DIR
        if not root.is_dir():
            return []
        watches = []
        for path in sorted(root.iterdir()):
            if not (path / SPEC_NAME).is_file():
                continue
            try:
                watches.append(cls.open(path.name, output_dir))
            except (OSError, ValueError, KeyError, TypeError) as exc:
                warnings.warn(f"skipping unreadable watch {path.name!r}: {exc}", stacklevel=2)
        return watches

    @property
    def handle(self) -> str:
        """Name of the watch."""
        return self._directory.name

    @property
    def directory(self) -> Path:
        """Directory holding the watch's spec, history, and collected data."""
        return self._directory

    @property
    def request(self) -> Request:
        """The watched request; its end may still be `"now"`."""
        spec = self._spec
        return Request(
            region=Region(**spec["region"]), start=spec["start"], end=spec["end"], metadata=dict(spec["metadata"])
        )

    @property
    def history(self) -> list[dict[str, Any]]:
        """One entry per poll, oldest first: `run_at`, `end`, `summary`, `changes`."""
        return _read_json(self._directory / HISTORY_NAME) or []

    def poll(self, *, use_cache: bool = True, progress: ProgressCallback = null_progress) -> Result:
        """Collect the watched interval once and record what changed.

        Warnings never raise here: a skipped source is reported in the result
        and the poll is still recorded. Polls of one watch never overlap: the
        watch is locked while a poll runs, and the lock is released when the
        poll ends, even if its process dies.

        Args:
            use_cache: If true (default), reuse data collected by earlier polls.
                If false, collect everything again; the changes still compare
                with the previous poll, and identical data counts as unchanged.
            progress: Optional progress callback.

        Returns:
            The collection result; `changes` compare with the previous poll.

        Raises:
            RuntimeError: If another poll of this watch is running.
        """
        lock = FileLock(self._directory / LOCK_NAME, timeout=0)
        try:
            lock.acquire()
        except Timeout as exc:
            raise RuntimeError(f"another poll of watch {self.handle!r} is running") from exc
        try:
            return self._poll(use_cache=use_cache, progress=progress)
        finally:
            lock.release()

    def _poll(self, *, use_cache: bool, progress: ProgressCallback) -> Result:
        config = DatasetConfig.from_dict({"datasets": self._spec["datasets"]}).resolve(conf_dir=self._spec["conf_dir"])
        pattern = f"{WATCHES_DIR}/{self.handle}/{DATA_DIR}"
        config = replace(config, output=replace(config.output, request_pattern=pattern))
        request = self.request.resolved()
        result = Fetcher(
            request,
            config=config,
            output_dir=self._directory.parent.parent,
            strict=False,
            progress=progress,
            batch_days=self._spec["batch_days"],
        ).download(use_cache=use_cache)
        entry = {
            "run_at": utc_timestamp(),
            "end": utc_timestamp(request.end_datetime),
            "summary": result.summary.as_dict(),
            "changes": result.changes.as_dict(),
        }
        _write_json(self._directory / HISTORY_NAME, [*self.history, entry])
        return result

    def changes(self, since: str | date | datetime | None = None) -> Changes:
        """Return what changed over all polls after `since`, merged per output.

        An output added and later updated counts as added; added and later
        removed is left out; removed and later added again counts as updated.

        Args:
            since: Only polls after this time count. `None` counts every poll.

        Returns:
            The merged `Changes`. `previous_run` is the last poll not counted
            (`None` if every poll counts), and `unchanged` is `None`, since it
            is not tracked across polls.
        """
        after = parse_datetime(since) if since is not None else None
        merged: dict[tuple[str, str], tuple[str, Change]] = {}
        previous_run = None
        for entry in self.history:
            if after is not None and parse_datetime(entry["run_at"]) <= after:
                previous_run = entry["run_at"]
                continue
            changes = Changes.from_dict(entry.get("changes") or {})
            for kind in ("added", "updated", "removed"):
                for change in getattr(changes, kind):
                    identity = (change.source, change.key)
                    state = _fold(merged[identity][0] if identity in merged else None, kind)
                    if state is None:
                        merged.pop(identity, None)
                    else:
                        merged[identity] = (state, change)

        def of_kind(kind: str) -> tuple[Change, ...]:
            return tuple(change for state, change in merged.values() if state == kind)

        return Changes(
            added=of_kind("added"),
            updated=of_kind("updated"),
            removed=of_kind("removed"),
            unchanged=None,
            previous_run=previous_run,
        )


def _fold(previous: str | None, kind: str) -> str | None:
    """Combine an output's earlier change with a later one (`None` cancels both)."""
    if previous == "added":
        return None if kind == "removed" else "added"
    if previous == "removed" and kind == "added":
        return "updated"
    return kind


def _is_now(value: object) -> bool:
    return isinstance(value, str) and value.strip().lower() == NOW


def _requested(value: object, resolved: datetime) -> str | None:
    """Return a bound as requested: `"now"`, `None` when unset, else its UTC timestamp."""
    if _is_now(value):
        return NOW
    return None if value is None else utc_timestamp(resolved)


def _identity(spec: dict[str, Any]) -> dict[str, Any]:
    """Return what identifies a watch's request: its spec without the bounds fixed at creation."""
    return {key: value for key, value in spec.items() if key not in {"start", "end"}}


def _normalized(value: dict[str, Any]) -> dict[str, Any]:
    """Return `value` as it reads back from JSON, so stored and new specs compare equal."""
    return json.loads(json.dumps(value, default=str))


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None


def _write_json(path: Path, value: Any) -> None:
    with staged_output(path) as staged:
        staged.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
