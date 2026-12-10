"""The freshest forecast value at every time step, shared by the ``*_latest`` adapters.

Each time on the source's grid (e.g. 3-hourly) is read from the newest run that
covers it. Once its own 6-hourly run is published, a time is read from that run
(lead 0 h, the analysis, or +3 h). Times after the newest published run are read
from that run's forecast, or, beyond its last lead time, from the newest earlier
run that reaches them (IFS: 00/12 UTC runs reach 360 h, 06/18 UTC only 144 h).
When a newer run is published, the times read from an older forecast are read
again from the newer run: values always come from the freshest run available
when the request is made.

Caching works in two layers:

- **pieces**: one cropped NetCDF per run, lead time, region and selection
  (variables and every provider setting that changes a file), kept under
  ``<output.root>/<path>/pieces/`` and shared by every request. A run's lead
  time never changes, so a rolling window (e.g. the last 72 hours) downloads
  only the pieces earlier requests did not.
- **day files**: one NetCDF per request day in the request directory, built from
  pieces and named after the newest run it uses (``{run}``) and the hours it
  spans (``{hours}``, e.g. ``00-21``, or ``00-06_12-21`` around a gap). A newer
  run or a filled gap changes the name, so the day is rebuilt.

A lead time that fails to download leaves a gap at its time step instead of
dropping the day; the next request retries it.

Each day file has a ``valid_time`` dimension with two coordinates along it:
``source_cycle`` (the run each value was read from) and ``forecast_step`` (the
lead time from that run, in hours).

What differs between providers (which lead times a run publishes, how to find
the newest run, how to download one piece) is a `LatestRunsProvider`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

from collekt.core.availability import (
    Availability,
    AvailabilityMethod,
    AvailabilityStatus,
    day_in_range,
    day_reason,
    region_overlaps,
    region_reason,
    static_coverage,
)
from collekt.core.config import Config, SourceConfig
from collekt.core.naming import bbox_hash, selection_hash
from collekt.core.request import Request, format_sampling_minutes, parse_sampling
from collekt.core.temporal import SamplingPlan
from collekt.sources.base import (
    ProgressCallback,
    SourceResult,
    SourceStatus,
    null_progress,
    should_reuse_cache,
    source_selection,
)
from collekt.sources.batching.common import staged_output
from collekt.sources.planning import output_path

RUN_INTERVAL = timedelta(hours=6)
# Runs at least this old are always published, so times read from them need no probe.
PUBLICATION_MARGIN = timedelta(days=1)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class LatestRunsProvider(Protocol):
    """What the freshest-run logic needs from one forecast provider.

    Runs start every 6 hours (00, 06, 12, 18 UTC). Every ``run`` passed in is a
    timezone-aware UTC datetime.

    Attributes:
        model: Name of the model, used in messages and in the ``source_cycle``
            description (e.g. ``"IFS"``).
        provider: Provider label recorded in planned results' details.
        method: Download method recorded in planned results' details.
        default_dataset_id: Dataset id used when the source declares none.
    """

    model: str
    provider: str
    method: str
    default_dataset_id: str

    def selection_error(self, source: SourceConfig) -> str | None:
        """Return why the provider cannot serve the source's ``variables``, or ``None``."""
        ...

    def published_steps(self, run: datetime) -> list[int]:
        """Return the lead times (hours) published for ``run``."""
        ...

    def newest_published_run(self, source: SourceConfig) -> datetime:
        """Return the newest run published up to its last lead time; raise if none is found."""
        ...

    def connect(self, source: SourceConfig) -> Any:
        """Return the connection passed to `retrieve_piece` (``None`` if not needed).

        Called once per fetch, before the first download.
        """
        ...

    def retrieve_piece(
        self, connection: Any, request: Request, source: SourceConfig, run: datetime, step: int, path: Path
    ) -> None:
        """Download one run's lead time over the request region and write it as NetCDF to ``path``.

        Must write through `staged_output`, so that a failed download never leaves
        a partial piece that later requests would reuse.
        """
        ...

    def crop(self, request: Request, source: SourceConfig) -> dict[str, float]:
        """Return the padded region pieces are cut to (``south``, ``north``, ``west``, ``east``)."""
        ...


@dataclass(frozen=True)
class _Slot:
    """One time step and the run/lead time it is read from (``None`` if unavailable)."""

    time: datetime
    run: datetime | None = None
    step: int | None = None
    reason: str | None = None

    def as_dict(self) -> dict[str, Any]:
        if self.run is None:
            return {"time": _iso(self.time), "unavailable": self.reason}
        return {"time": _iso(self.time), "run": _iso(self.run), "step": self.step}


def _now() -> datetime:
    return datetime.now(UTC)


def _iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _floor(value: datetime, interval: timedelta) -> datetime:
    return value - (value - _EPOCH) % interval


def _slot_times(request: Request, sampling: timedelta) -> list[datetime]:
    """Return the times on the source's grid that lie within the request window."""
    start = request.start_datetime
    current = _floor(start, sampling)
    if current < start:
        current += sampling
    times = []
    while current <= request.end_datetime:
        times.append(current)
        current += sampling
    return times


def _newest_runs(
    provider: LatestRunsProvider, source: SourceConfig, times: list[datetime]
) -> tuple[datetime, str | None]:
    """Return the newest run that ``times`` may be read from, and why it may be stale.

    Only asks the provider for its newest run when the times reach runs that may
    not be published yet. If that fails, returns the newest run that is certainly
    published and the failure, so that later times are reported as unavailable.
    """
    newest_needed = _floor(times[-1], RUN_INTERVAL)
    published = _floor(_now() - PUBLICATION_MARGIN, RUN_INTERVAL)
    if newest_needed <= published:
        return newest_needed, None
    try:
        return provider.newest_published_run(source), None
    except Exception as exc:  # noqa: BLE001 - an unreachable provider makes recent times unavailable
        return published, f"could not find the newest published {provider.model} run: {exc}"


def _resolve_slot(provider: LatestRunsProvider, time: datetime, latest: datetime, probe_error: str | None) -> _Slot:
    """Read ``time`` from its own run once published, else from the newest forecast that reaches it.

    Runs may publish different lead times (IFS: the 06 and 18 UTC runs stop at
    144 h, the 00 and 12 UTC runs reach 360 h), so a time beyond the newest run's
    last lead time is read from the newest earlier run that publishes it.
    """
    own_run = _floor(time, RUN_INTERVAL)
    if probe_error is not None and own_run > latest:
        return _Slot(time, reason=probe_error)
    newest = min(own_run, latest)
    for run in _day_of_runs(newest):
        step = int((time - run).total_seconds() // 3600)
        if step in provider.published_steps(run):
            return _Slot(time, run=run, step=step)
    return _Slot(time, reason=f"no lead time of the {_iso(newest)} run or of the runs of the day before reaches it")


def _day_of_runs(run: datetime) -> list[datetime]:
    """Return ``run`` and the three runs before it (one of every run hour), newest first.

    A run of the same hour a day older would need a lead time 24 h longer, and
    lead times only thin out with range, so it cannot reach a time these miss.
    """
    return [run - index * RUN_INTERVAL for index in range(timedelta(days=1) // RUN_INTERVAL)]


def _resolve(
    provider: LatestRunsProvider, request: Request, source: SourceConfig
) -> tuple[SamplingPlan, dict[date, list[_Slot]]]:
    """Resolve every time step of the request, grouped by UTC day."""
    minutes = parse_sampling(source.temporal_sampling)
    times = _slot_times(request, timedelta(minutes=minutes))
    label = format_sampling_minutes(minutes)
    plan = SamplingPlan(label, label, tuple(times), tuple(times))
    by_day: dict[date, list[_Slot]] = {day: [] for day in request.iter_days()}
    if not times:
        return plan, by_day
    latest, probe_error = _newest_runs(provider, source, times)
    for time in times:
        by_day[time.date()].append(_resolve_slot(provider, time, latest, probe_error))
    return plan, by_day


def _hours_label(slots: list[_Slot], sampling: timedelta) -> str:
    """Return the hours ``slots`` span, e.g. ``00-21``, or ``00-06_12-21`` around a gap."""
    ranges = [[slots[0].time, slots[0].time]]
    for slot in slots[1:]:
        if slot.time - ranges[-1][1] == sampling:
            ranges[-1][1] = slot.time
        else:
            ranges.append([slot.time, slot.time])
    return "_".join(f"{first:%H}" if first == last else f"{first:%H}-{last:%H}" for first, last in ranges)


def _dataset_id(provider: LatestRunsProvider, source: SourceConfig) -> str:
    return source.dataset_id or provider.default_dataset_id


def _day_path(
    provider: LatestRunsProvider,
    request: Request,
    source: SourceConfig,
    request_dir: Path,
    day: date,
    slots: list[_Slot],
) -> Path:
    """Return the day file path, named after the newest run and the hours of the available ``slots``."""
    newest = max(slot.run for slot in slots)
    return output_path(
        request,
        source,
        request_dir,
        _dataset_id(provider, source),
        day,
        run=f"{newest:%Y%m%d%H}",
        hours=_hours_label(slots, timedelta(minutes=parse_sampling(source.temporal_sampling))),
    )


def _piece_path(request: Request, source: SourceConfig, config: Config, slot: _Slot) -> Path:
    """Return the shared cache path of one run's lead time over the request region and selection."""
    selection = selection_hash(source_selection(source))
    name = f"{slot.run:%Y%m%d%H}_{slot.step:03d}h_{bbox_hash(request.region)}_{selection}.nc"
    return Path(config.output.root) / source.path / "pieces" / name


def _unavailable_message(slots: list[_Slot]) -> str | None:
    """Return which time steps have no value and why, grouped by reason, or ``None``."""
    by_reason: dict[str, list[str]] = {}
    for slot in slots:
        if slot.run is None:
            by_reason.setdefault(slot.reason or "unavailable", []).append(f"{slot.time:%H}")
    if not by_reason:
        return None
    return "; ".join(f"no value at {', '.join(hours)} UTC: {reason}" for reason, hours in by_reason.items())


def _day_result(
    provider: LatestRunsProvider,
    source: SourceConfig,
    day: date,
    plan: SamplingPlan,
    slots: list[_Slot],
    status: SourceStatus,
    *,
    path: Path | None = None,
    message: str | None = None,
    details: dict[str, Any] | None = None,
) -> SourceResult:
    return SourceResult(
        source=source.name,
        status=status,
        path=path,
        dataset_id=_dataset_id(provider, source),
        variables=source.variables,
        message=message,
        day=day.isoformat(),
        format="netcdf",
        details={"temporal": plan.day_dict(day), "slots": [slot.as_dict() for slot in slots]} | (details or {}),
        # The file name carries the newest run, so a newer run updates the day
        # instead of adding a new output and removing the old one. The selection
        # stays in the key, so changing it adds and removes outputs, as for
        # path-keyed sources.
        item_id=f"{day.isoformat()}_{selection_hash(source_selection(source))}",
    )


def _source_skip(provider: LatestRunsProvider, request: Request, source: SourceConfig) -> SourceResult | None:
    """Return one skipped result if the source cannot serve the request at all, else ``None``.

    Checked before the newest-run check and any download, so that an unsupported
    variable or a region outside the coverage box gives one clear message rather
    than a failed download at every time step.
    """
    details: dict[str, Any] = {}
    reason = provider.selection_error(source)
    coverage = static_coverage(source)
    if reason is None and coverage is not None and not region_overlaps(request.region, coverage):
        reason = region_reason(request.region, coverage)
        availability = Availability(
            AvailabilityStatus.UNAVAILABLE, AvailabilityMethod.COVERAGE, reason=reason, coverage=coverage.as_dict()
        )
        details["availability"] = availability.as_dict()
    if reason is None:
        return None
    return SourceResult(
        source=source.name,
        status=SourceStatus.SKIPPED,
        dataset_id=_dataset_id(provider, source),
        variables=source.variables,
        message=reason,
        details=details,
    )


def _skip_reason(source: SourceConfig, day: date, slots: list[_Slot]) -> str | None:
    """Return why a day has nothing to read, or ``None`` if some time step is available."""
    coverage = static_coverage(source)
    if coverage is not None and not day_in_range(day, coverage):
        return day_reason(day, coverage)
    if not slots:
        return "no time step of the request falls on this day"
    if all(slot.run is None for slot in slots):
        return _unavailable_message(slots)
    return None


def plan_latest(
    provider: LatestRunsProvider, request: Request, source: SourceConfig, config: Config, request_dir: Path
) -> list[SourceResult]:
    """Plan which run and lead time each time step is read from.

    Asks the provider for its newest run only when the request reaches runs that
    may not be published yet.

    Args:
        provider: The forecast provider.
        request: Region and time window to plan.
        source: Resolved source configuration.
        config: Global configuration.
        request_dir: Directory for this collection request.

    Returns:
        One `SourceResult` per request day, listing each time step's run and lead time,
        or a single skipped result if the source cannot serve the request at all.
    """
    if (skipped := _source_skip(provider, request, source)) is not None:
        return [skipped]
    plan, by_day = _resolve(provider, request, source)
    coverage = static_coverage(source)
    results = []
    for day, slots in by_day.items():
        if (reason := _skip_reason(source, day, slots)) is not None:
            results.append(_day_result(provider, source, day, plan, slots, SourceStatus.SKIPPED, message=reason))
            continue
        available = [slot for slot in slots if slot.run is not None]
        availability = Availability(
            AvailabilityStatus.AVAILABLE,
            AvailabilityMethod.COVERAGE,
            coverage=coverage.as_dict() if coverage else None,
        )
        details = {
            "provider": provider.provider,
            "method": provider.method,
            "crop": provider.crop(request, source),
            "availability": availability.as_dict(),
        }
        results.append(
            _day_result(
                provider,
                source,
                day,
                plan,
                slots,
                SourceStatus.PLANNED,
                path=_day_path(provider, request, source, request_dir, day, available),
                message=_unavailable_message(slots),
                details=details,
            )
        )
    return results


def _write_day(model: str, pieces: list[tuple[_Slot, Path]], path: Path, params: tuple[str, ...]) -> list[str]:
    """Stack a day's pieces along ``valid_time``, recording each value's run and lead time.

    The day file is staged and published once complete, so a failed write never
    leaves a partial day file that later requests would reuse.

    Returns:
        The requested ``params`` missing from at least one piece, cached or fresh:
        their values are NaN at those time steps, or absent from the day file.
    """
    import numpy as np
    import xarray as xr

    parts = []
    missing: set[str] = set()
    for slot, piece in pieces:
        with xr.open_dataset(piece) as dataset:
            loaded = dataset.load()
        missing.update(param for param in params if param not in loaded.data_vars)
        loaded = loaded.drop_vars([name for name in ("time", "step", "valid_time") if name in loaded.coords])
        parts.append(
            loaded.expand_dims(valid_time=[np.datetime64(slot.time.replace(tzinfo=None), "ns")]).assign_coords(
                source_cycle=("valid_time", [np.datetime64(slot.run.replace(tzinfo=None), "ns")]),
                forecast_step=("valid_time", [slot.step]),
            )
        )
    day = xr.concat(parts, dim="valid_time", coords="minimal", compat="override")
    day["source_cycle"].attrs["long_name"] = f"{model} run the value was read from"
    day["forecast_step"].attrs.update(long_name="lead time from source_cycle", units="hours")
    with staged_output(path) as staged:
        day.to_netcdf(staged)
    return sorted(missing)


def fetch_latest(
    provider: LatestRunsProvider,
    request: Request,
    source: SourceConfig,
    config: Config,
    request_dir: Path,
    *,
    progress: ProgressCallback = null_progress,
) -> list[SourceResult]:
    """Fetch the freshest value at every time step, cropped to the request region.

    A lead time that fails to download is reported as unavailable; the day file is
    written from the other time steps, under a name that shows the gap.

    Args:
        provider: The forecast provider.
        request: Region and time window to fetch.
        source: Resolved source configuration.
        config: Global configuration (output root, cache policy).
        request_dir: Directory for this collection request.
        progress: Optional progress callback.

    Returns:
        One `SourceResult` per request day, or a single skipped result if the
        source cannot serve the request at all.
    """
    if (skipped := _source_skip(provider, request, source)) is not None:
        return [skipped]
    plan, by_day = _resolve(provider, request, source)
    connection = None
    connected = False
    results = []
    for day, slots in by_day.items():
        if (reason := _skip_reason(source, day, slots)) is not None:
            results.append(_day_result(provider, source, day, plan, slots, SourceStatus.SKIPPED, message=reason))
            continue
        available = [slot for slot in slots if slot.run is not None]
        path = _day_path(provider, request, source, request_dir, day, available)
        message = _unavailable_message(slots)
        if should_reuse_cache(path.exists(), config):
            results.append(
                _day_result(provider, source, day, plan, slots, SourceStatus.REUSED, path=path, message=message)
            )
            continue
        pieces: list[tuple[_Slot, Path]] = []
        failed: dict[datetime, str] = {}
        for slot in available:
            piece = _piece_path(request, source, config, slot)
            if not should_reuse_cache(piece.exists(), config):
                progress(source.name, f"downloading +{slot.step} h of the {_iso(slot.run)} {provider.model} run")
                try:
                    if not connected:
                        connection = provider.connect(source)
                        connected = True
                    piece.parent.mkdir(parents=True, exist_ok=True)
                    provider.retrieve_piece(connection, request, source, slot.run, slot.step, piece)
                except Exception as exc:  # noqa: BLE001 - provider availability failures are warnings
                    failed[slot.time] = f"download failed: {exc}"
                    continue
            pieces.append((slot, piece))
        if failed:
            slots = [_Slot(slot.time, reason=failed[slot.time]) if slot.time in failed else slot for slot in slots]
            message = _unavailable_message(slots)
        if not pieces:
            results.append(_day_result(provider, source, day, plan, slots, SourceStatus.SKIPPED, message=message))
            continue
        if failed:
            path = _day_path(provider, request, source, request_dir, day, [slot for slot, _ in pieces])
        try:
            missing_params = _write_day(provider.model, pieces, path, source.variables)
        except Exception as exc:  # noqa: BLE001 - a corrupt piece is reported, not raised
            results.append(_day_result(provider, source, day, plan, slots, SourceStatus.SKIPPED, message=str(exc)))
            continue
        if missing_params:
            limitation = f"missing from the cropped file (provider limitation): {', '.join(missing_params)}"
            message = f"{message}; {limitation}" if message else limitation
        results.append(
            _day_result(provider, source, day, plan, slots, SourceStatus.DOWNLOADED, path=path, message=message)
        )
    return results
