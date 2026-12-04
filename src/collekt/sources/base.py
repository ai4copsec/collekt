"""Shared source-adapter types."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from collekt.core.config import Config, SourceConfig
    from collekt.core.diagnostics import DoctorCheck
    from collekt.core.request import Request


class SourceStatus(StrEnum):
    """Collection status for one source/day."""

    PLANNED = "planned"
    DOWNLOADED = "downloaded"
    REUSED = "reused"
    SKIPPED = "skipped"
    FAILED = "failed"


@dataclass(frozen=True)
class SourceResult:
    """Result from one source adapter.

    `item_id` and `revision` let a re-run tell new from changed outputs (see
    `collekt.core.changes`). Adapters set them only when the provider offers a
    better identity than the output path (e.g. a catalogue product id) or a
    better version than the file checksum (e.g. a catalogue `updated` time).
    """

    source: str
    status: SourceStatus
    path: Path | None = None
    dataset_id: str | None = None
    variables: tuple[str, ...] = ()
    message: str | None = None
    day: str | None = None
    format: str = "netcdf"
    details: dict[str, Any] | None = None
    inspection: dict[str, Any] | None = None
    item_id: str | None = None
    revision: str | None = None

    @property
    def is_warning(self) -> bool:
        """Return whether this result should be displayed as a warning."""
        return self.status in {SourceStatus.SKIPPED, SourceStatus.FAILED}


ProgressCallback = Callable[[str, str], None]


def null_progress(_source: str, _message: str) -> None:
    """Progress callback that ignores all events."""


def should_reuse_cache(exists: bool, config: Config) -> bool:
    """Return whether an already-staged file should be reused instead of re-fetched.

    Args:
        exists: Whether the output for this day/request already exists on disk.
        config: Global configuration (cache policy).
    """
    return exists and config.cache.reuse_existing and not config.cache.overwrite


def missing_after_fetch(
    source: SourceConfig,
    dataset_id: str,
    *,
    day: str | None = None,
    details: dict[str, Any] | None = None,
    extra: str | None = None,
) -> SourceResult:
    """Build the SKIPPED result for a fetch that reported success but wrote nothing.

    Args:
        source: Source-specific configuration.
        dataset_id: Provider dataset identifier for this result.
        day: Requested day, if this is a per-day result.
        details: Provider-specific detail payload.
        extra: Optional extra context appended to the message (e.g. the
            provider's own response repr).
    """
    message = "download completed but file is missing"
    if extra:
        message = f"{message} ({extra})"
    return SourceResult(
        source=source.name,
        status=SourceStatus.SKIPPED,
        dataset_id=dataset_id,
        variables=source.variables,
        message=message,
        day=day,
        details=details,
    )


@dataclass(frozen=True)
class BatchOptions:
    """Batch-specific settings shared by every `BatchHandler`.

    The request, source, config, and request directory stay separate
    arguments, as for an adapter's `fetch` and `plan`.

    Attributes:
        days: Maximum number of consecutive UTC calendar days per retrieval group.
        dry_run: Plan the groups without downloading anything.
        progress: Callback receiving progress messages.
    """

    days: int
    dry_run: bool = False
    progress: ProgressCallback = null_progress


class BatchHandler(Protocol):
    """Call signature every `SourceAdapter.batch` implementation shares.

    A handler covers both planning and execution so that a dry run reports the
    same grouping the download will use. It returns the same `SourceResult`
    records `fetch` and `plan` return, at the same output paths. The exception is
    HOZINT, whose CLI names its own files: each window is written to its own
    `batches/<id>/` directory so one window's files cannot make another look cached.
    """

    def __call__(
        self,
        request: Request,
        source: SourceConfig,
        config: Config,
        request_dir: Path,
        options: BatchOptions,
    ) -> list[SourceResult]:
        """Group up to `options.days` UTC calendar days of retrieval work."""
        ...


@dataclass(frozen=True)
class SourceAdapter:
    """A registered source adapter.

    An adapter knows how to `fetch` source-native files for a request and how to
    `plan` (dry-run) the same work without touching the network or disk. Both
    return `SourceResult` records.

    Args:
        kind: The ``kind`` value that selects this adapter in source config.
        fetch: ``(request, source, config, request_dir, *, progress) -> list[SourceResult]``.
        plan: ``(request, source, config, request_dir) -> list[SourceResult]``.
        diagnose: Optional ``(config, online) -> list[DoctorCheck]`` hook for
            package, credential, and provider-catalogue diagnostics.
        known_raw_keys: Provider-specific keys this adapter reads from
            `SourceConfig.raw`. `collekt doctor` warns about any other key on a
            source of this kind, since a typo in one is otherwise silently
            ignored (the adapter just falls back to its default). Unless listed
            in `neutral_raw_keys`, they are also part of the cache key.
        batch: Optional opt-in `BatchHandler`. It must preserve output
            semantics and use the same grouping for planning and execution.
        batch_check: Optional ``(source) -> list[str]`` hook returning the
            reasons this source cannot be batched. `run_collection` calls it
            before any download so a rejected configuration never leaves a
            half-finished collection behind.
        neutral_raw_keys: The `known_raw_keys` that cannot change what an
            output file holds (a download mirror, a page size). Every other
            known key, plus `variables`, is part of `selection_keys`.
        parse_selection: Optional ``(source) -> {key: value}`` hook returning
            the parsed value of selection settings that can be written several
            ways with one meaning (e.g. GFW `max_events: 0` and no cap at all).
            `None` means "not set". Other keys are hashed as written.
    """

    kind: str
    fetch: Callable[..., list[SourceResult]]
    plan: Callable[..., list[SourceResult]]
    diagnose: Callable[[Config, bool], list[DoctorCheck]] | None = None
    known_raw_keys: frozenset[str] = frozenset()
    batch: BatchHandler | None = None
    batch_check: Callable[[SourceConfig], list[str]] | None = None
    neutral_raw_keys: frozenset[str] = frozenset()
    parse_selection: Callable[[SourceConfig], dict[str, Any]] | None = None

    @property
    def selection_keys(self) -> frozenset[str]:
        """Settings hashed into the ``{selection_hash}`` filename placeholder.

        These are `variables` and every known raw key not declared neutral, so a
        new setting is part of the cache key unless it is deliberately excluded,
        and a changed selection never reuses a file built for another one.
        """
        return frozenset({"variables"}) | (self.known_raw_keys - self.neutral_raw_keys)


_ADAPTERS: dict[str, SourceAdapter] = {}


def register_adapter(adapter: SourceAdapter) -> None:
    """Register a source adapter by its ``kind``."""
    _ADAPTERS[adapter.kind] = adapter


def get_adapter(kind: str) -> SourceAdapter | None:
    """Return the registered adapter for ``kind``, or `None` if unknown."""
    return _ADAPTERS.get(kind)


def registered_kinds() -> tuple[str, ...]:
    """Return the sorted names of all registered source kinds."""
    return tuple(sorted(_ADAPTERS))


# Selection lists that name a set of things: their order does not change the data.
_UNORDERED_KEYS = frozenset({"variables", "datasets", "type_names"})


def source_selection(source: SourceConfig) -> dict[str, Any]:
    """Return the selected values that change what a source's output files hold.

    The keys are the adapter's `selection_keys`; unset or empty values are left
    out, so adding a selection key later does not change existing hashes. Values
    are normalised so one setting gives one hash however it is written: the
    adapter's `parse_selection` values replace the raw ones, whole numbers are
    integers (`pad_deg: 1` and `1.0` match), and lists of names whose order does
    not change the data (variables, datasets, WFS feature types) are sorted;
    other lists, such as `[lat, lon]` columns, keep their order.

    Args:
        source: Source-specific configuration.

    Returns:
        A JSON-serializable mapping of the selection, empty for an unknown kind.
    """
    adapter = get_adapter(source.kind)
    if adapter is None:
        return {}
    parsed = adapter.parse_selection(source) if adapter.parse_selection is not None else {}
    values = {**source.raw, "variables": list(source.variables), **parsed}
    selection: dict[str, Any] = {}
    for key in sorted(adapter.selection_keys):
        value = values.get(key)
        if value is None or value == [] or value == ():
            continue
        value = _whole_numbers_as_int(value)
        if isinstance(value, list) and key in _UNORDERED_KEYS and all(isinstance(item, str) for item in value):
            value = sorted(value)
        selection[key] = value
    return selection


def _whole_numbers_as_int(value: Any) -> Any:
    """Return `value` with whole floats (`1.0`) as ints and tuples as lists, recursively."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, (list, tuple)):
        return [_whole_numbers_as_int(item) for item in value]
    if isinstance(value, dict):
        return {key: _whole_numbers_as_int(item) for key, item in value.items()}
    return value
