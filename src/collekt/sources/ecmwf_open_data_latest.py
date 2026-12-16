"""ECMWF Open Data: the freshest IFS value at every time step.

Each time on the source's grid (3-hourly) is read from the newest IFS run that
covers it, through the shared logic of `collekt.sources.latest_runs` (run and
lead-time choice, cached pieces, day files). This module only tells it which
lead times ECMWF Open Data publishes, how to find the newest run, and how to
download one run's lead time. The ``stream`` setting picks the product: ``oper``
for the atmospheric fields (e.g. wind), ``wave`` for the ECWAM wave model.
"""

from __future__ import annotations

from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

from collekt.core.config import SourceConfig
from collekt.core.request import Request
from collekt.sources.base import SourceAdapter, register_adapter
from collekt.sources.batching.common import staged_output
from collekt.sources.ecmwf_open_data import (
    DEFAULT_DATASET_ID,
    DEFAULT_PAD_DEG,
    _client,
    _crop_to_netcdf,
    _grid_resolution,
    _padded_bbox,
    _probe_latest,
    _published_params,
    _published_steps,
)
from collekt.sources.latest_runs import fetch_latest, plan_latest

RUN_HOURS = (0, 6, 12, 18)


def _resolution(source: SourceConfig) -> float:
    return _grid_resolution(str(source.raw.get("resol", "0p25")))


def _pad_deg(source: SourceConfig) -> float:
    return float(source.raw.get("pad_deg", DEFAULT_PAD_DEG))


class _OpenDataProvider:
    """ECMWF Open Data as a `LatestRunsProvider`."""

    model = "IFS"
    provider = "ecmwf-opendata"
    method = "retrieve"
    default_dataset_id = DEFAULT_DATASET_ID

    def selection_error(self, source: SourceConfig) -> str | None:
        # Params are passed to ECMWF as given; one it does not serve is reported missing from the day file.
        return None

    def published_steps(self, run: datetime) -> list[int]:
        return _published_steps(run.hour)

    def newest_published_run(self, source: SourceConfig) -> datetime:
        """Return the newest run of the source's stream whose last lead time is on ECMWF Open Data.

        A run's lead times are uploaded in order over a few minutes, and the last
        one depends on the run hour, so each run hour is probed separately (``HEAD``).
        """
        newest_by_hour = (_probe_latest(source, time=hour, step=max(_published_steps(hour))) for hour in RUN_HOURS)
        return max(newest_by_hour).replace(tzinfo=UTC)

    def connect(self, source: SourceConfig) -> Any:
        return _client(source)

    def retrieve_piece(
        self, client: Any, request: Request, source: SourceConfig, run: datetime, step: int, path: Path
    ) -> None:
        """Download one run's lead time (global GRIB2), crop it to the request region, and write NetCDF."""
        raw_path = path.with_suffix(".raw.grib2")
        body = {
            "date": f"{run:%Y%m%d}",
            "time": run.hour,
            "step": step,
            "type": str(source.raw.get("type", "fc")),
            "levtype": str(source.raw.get("levtype", "sfc")),
            "stream": str(source.raw.get("stream", "oper")),
            "param": _published_params(source.variables),
        }
        try:
            client.retrieve(body, target=str(raw_path))
            with staged_output(path) as staged:
                _crop_to_netcdf(
                    raw_path, staged, request.region, _pad_deg(source), _resolution(source), source.variables
                )
        finally:
            raw_path.unlink(missing_ok=True)

    def crop(self, request: Request, source: SourceConfig) -> dict[str, float]:
        south, north, west, east = _padded_bbox(request.region, _pad_deg(source), _resolution(source))
        return {"south": south, "north": north, "west": west, "east": east}


PROVIDER = _OpenDataProvider()


register_adapter(
    SourceAdapter(
        kind="ecmwf_open_data_latest",
        fetch=partial(fetch_latest, PROVIDER),
        plan=partial(plan_latest, PROVIDER),
        # No diagnose hook: the `ecmwf_open_data` adapter already checks the same packages.
        known_raw_keys=frozenset({"model", "resol", "pad_deg", "source", "type", "levtype", "stream"}),
        # `source` only picks the download mirror (ECMWF, AWS, Azure); the files are the same.
        neutral_raw_keys=frozenset({"source"}),
    )
)
