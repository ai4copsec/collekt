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
    """Result from one source adapter."""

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
            ignored (the adapter just falls back to its default).
        batch: Optional opt-in `BatchHandler`. It must preserve output
            semantics and use the same grouping for planning and execution.
        batch_check: Optional ``(source) -> list[str]`` hook returning the
            reasons this source cannot be batched. `run_collection` calls it
            before any download so a rejected configuration never leaves a
            half-finished collection behind.
        selection_keys: Source fields that change what an output file holds
            (e.g. `variables`, `depth`). They are hashed into the
            ``{selection_hash}`` filename placeholder, so a changed selection
            never reuses a file built for another one.
    """

    kind: str
    fetch: Callable[..., list[SourceResult]]
    plan: Callable[..., list[SourceResult]]
    diagnose: Callable[[Config, bool], list[DoctorCheck]] | None = None
    known_raw_keys: frozenset[str] = frozenset()
    batch: BatchHandler | None = None
    batch_check: Callable[[SourceConfig], list[str]] | None = None
    selection_keys: frozenset[str] = frozenset({"variables", "depth"})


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


def source_selection(source: SourceConfig) -> dict[str, Any]:
    """Return the selected values that change what a source's output files hold.

    The keys are the adapter's `selection_keys`; unset or empty values are left
    out, so adding a selection key later does not change existing hashes. Lists
    of names (variables, datasets) are sorted, since their order does not change
    the data.

    Args:
        source: Source-specific configuration.

    Returns:
        A JSON-serializable mapping of the selection, empty for an unknown kind.
    """
    adapter = get_adapter(source.kind)
    if adapter is None:
        return {}
    selection: dict[str, Any] = {}
    for key in sorted(adapter.selection_keys):
        value = list(source.variables) if key == "variables" else source.raw.get(key)
        if value is None or value == [] or value == ():
            continue
        if isinstance(value, (list, tuple)):
            value = sorted(value) if all(isinstance(item, str) for item in value) else list(value)
        selection[key] = value
    return selection
