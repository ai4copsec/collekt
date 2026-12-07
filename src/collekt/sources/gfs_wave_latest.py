"""NOAA GFS-Wave (WAVEWATCH III): the freshest wave value at every time step.

GFS-Wave runs four times a day (00, 06, 12, 18 UTC); every run is hourly to
120 h, then 3-hourly to 384 h. Each time step is read from the newest run that
covers it, through the shared logic of `collekt.sources.latest_runs` (run and
lead-time choice, cached pieces, day files).

Each piece is one run's lead time, downloaded through the NOMADS GRIB filter
(``filter_gfswave.pl``), which selects the fields and crops the padded request
region on the server. NOMADS keeps about the last ten days (older dates return
HTTP 403), which suits near-real-time use. The newest run is found with ``HEAD``
requests on its last lead time under ``/pub/data/nccf/com/gfs/prod/``.

Variables are requested by the names cfgrib decodes them to (``swh``, ``perpw``,
...), mapped to the filter's field names. The three swell partitions are
requested one by one (``shts_1`` ... ``shts_3``, ``mpts_1`` ..., ``swdir_1`` ...)
and written as separate variables.
"""

from __future__ import annotations

import re
import urllib.error
import urllib.request
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any

from collekt.core.config import SourceConfig
from collekt.core.request import Request
from collekt.sources import latest_runs
from collekt.sources.base import SourceAdapter, register_adapter
from collekt.sources.batching.common import staged_output
from collekt.sources.ecmwf_open_data import _normalize_grid, _open_raw_datasets, _padded_bbox
from collekt.sources.latest_runs import PUBLICATION_MARGIN, RUN_INTERVAL, _floor, _iso, fetch_latest, plan_latest

DEFAULT_DATASET_ID = "gfs-wave"
DEFAULT_BASE_URL = "https://nomads.ncep.noaa.gov"
DEFAULT_GRID = "global.0p16"
DEFAULT_PAD_DEG = 0.5
# Every run publishes this lead time last.
LAST_STEP = 384
REQUEST_TIMEOUT = 60  # seconds

# Grid spacing (degrees) by the resolution part of the grid name.
_GRID_RESOLUTION = {"0p16": 1 / 6, "0p25": 0.25}

# Requested (cfgrib-decoded) name -> NOMADS filter field.
_FIELDS = {
    "swh": "HTSGW",  # significant wave height (wind sea and swell)
    "perpw": "PERPW",  # primary wave mean period (WW3: peak period)
    "dirpw": "DIRPW",  # primary wave direction (WW3: peak direction)
    "shww": "WVHGT",  # wind sea height
    "mpww": "WVPER",  # wind sea mean period
    "wvdir": "WVDIR",  # wind sea direction
    "shts": "SWELL",  # swell height, per partition
    "mpts": "SWPER",  # swell mean period, per partition
    "swdir": "SWDIR",  # swell direction, per partition
}
_PARTITIONED = frozenset({"shts", "mpts", "swdir"})
_PARTITION_DIM = "orderedSequenceData"
_VARIABLE = re.compile(r"^(?P<name>[a-z]+?)(?:_(?P<partition>[123]))?$")


class UnknownVariableError(ValueError):
    """Raised when a requested variable is not a supported GFS-Wave field."""


def _parse_variable(name: str) -> tuple[str, int | None]:
    """Return ``(decoded_name, partition)`` for a requested variable (``partition`` is ``None`` if unpartitioned).

    Example:

    ```python
    _parse_variable("swh")  # ("swh", None)
    _parse_variable("shts_2")  # ("shts", 2)
    ```
    """
    match = _VARIABLE.match(name)
    decoded = match.group("name") if match else None
    partition = int(match.group("partition")) if match and match.group("partition") else None
    # A swell field needs a partition; the other fields take none.
    if decoded not in _FIELDS or (decoded in _PARTITIONED) != (partition is not None):
        raise UnknownVariableError(
            f"{name!r} is not a GFS-Wave variable; expected one of "
            f"{', '.join(sorted(set(_FIELDS) - _PARTITIONED))} or a swell partition such as 'shts_1'"
        )
    return decoded, partition


def _grid(source: SourceConfig) -> str:
    return str(source.raw.get("grid", DEFAULT_GRID))


def _resolution(source: SourceConfig) -> float:
    """Return the grid spacing in degrees of the source's ``grid`` (e.g. 1/6 for ``global.0p16``)."""
    grid = _grid(source)
    resolution = _GRID_RESOLUTION.get(grid.rsplit(".", 1)[-1])
    if resolution is None:
        raise ValueError(f"unsupported GFS-Wave grid {grid!r}; expected a regular 0p16 or 0p25 grid")
    return resolution


def _base_url(source: SourceConfig) -> str:
    return str(source.raw.get("base_url", DEFAULT_BASE_URL)).rstrip("/")


def _file_name(source: SourceConfig, run: datetime, step: int) -> str:
    return f"gfswave.t{run:%H}z.{_grid(source)}.f{step:03d}.grib2"


def _file_url(source: SourceConfig, run: datetime, step: int) -> str:
    """Return the URL of one run's whole GRIB2 file (used for existence checks)."""
    directory = f"gfs.{run:%Y%m%d}/{run:%H}/wave/gridded"
    return f"{_base_url(source)}/pub/data/nccf/com/gfs/prod/{directory}/{_file_name(source, run, step)}"


def _bbox(request: Request, source: SourceConfig) -> tuple[float, float, float, float]:
    """Return the padded request region ``(south, north, west, east)``, snapped to the grid, in -180..180."""
    return _padded_bbox(request.region, float(source.raw.get("pad_deg", DEFAULT_PAD_DEG)), _resolution(source))


def _filter_url(request: Request, source: SourceConfig, run: datetime, step: int) -> str:
    """Build the NOMADS GRIB-filter URL of one run's lead time: requested fields over the padded region.

    No level is selected, so the filter returns every swell partition; the ones
    not requested are dropped after decoding. Longitudes are sent in -180..180:
    the filter accepts a region across 0 degrees only in that form.
    """
    south, north, west, east = _bbox(request, source)
    fields = sorted({_FIELDS[_parse_variable(name)[0]] for name in source.variables})
    params = [
        f"dir=%2Fgfs.{run:%Y%m%d}%2F{run:%H}%2Fwave%2Fgridded",
        f"file={_file_name(source, run, step)}",
        *(f"var_{field}=on" for field in fields),
        "subregion=",
        f"leftlon={west}",
        f"rightlon={east}",
        f"toplat={north}",
        f"bottomlat={south}",
    ]
    return f"{_base_url(source)}/cgi-bin/filter_gfswave.pl?" + "&".join(params)


def _exists(url: str) -> bool:
    """Return whether ``url`` exists (``HEAD``); raise on errors other than 404."""
    head = urllib.request.Request(url, method="HEAD")  # noqa: S310 - https provider URL
    try:
        with urllib.request.urlopen(head, timeout=REQUEST_TIMEOUT):  # noqa: S310 - https provider URL
            return True
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return False
        raise


def _download(url: str, target: Path) -> None:
    """Download one filtered GRIB2 file, raising if the provider returns nothing."""
    with urllib.request.urlopen(url, timeout=REQUEST_TIMEOUT) as response:  # noqa: S310 - https provider URL
        payload = response.read()
    if not payload:
        raise ValueError("provider returned an empty response; the file holds none of the requested fields")
    target.write_bytes(payload)


def _select_partition(variable: Any, partition: int) -> Any | None:
    """Return one swell partition of ``variable``, or ``None`` if it is not in the file."""
    if _PARTITION_DIM in variable.dims:
        if partition not in variable[_PARTITION_DIM].values:
            return None
        return variable.sel({_PARTITION_DIM: partition})
    if _PARTITION_DIM in variable.coords and float(variable[_PARTITION_DIM]) == partition:
        return variable
    return None


def _decoded_to_requested(datasets: list[Any], variables: tuple[str, ...]) -> Any:
    """Gather the requested variables from cfgrib's hypercubes, one variable per swell partition.

    Scalar coordinates (run, lead time, level) are dropped: the day file records
    the run and lead time of every value itself.
    """
    import xarray as xr

    fields = {}
    for name in variables:
        decoded, partition = _parse_variable(name)
        for dataset in datasets:
            if decoded not in dataset.data_vars:
                continue
            variable = dataset[decoded]
            if partition is not None:
                variable = _select_partition(variable, partition)
                if variable is None:
                    continue
                long_name = variable.attrs.get("long_name", decoded)
                variable = variable.assign_attrs(long_name=f"{long_name} (partition {partition})")
            fields[name] = variable.reset_coords(drop=True).load()
            break
    return xr.Dataset(fields)


def _snap_to_grid(dataset: Any, resolution: float) -> Any:
    """Snap coordinates to the grid: NOMADS files carry noise (e.g. a longitude of 355.500015 for 355.5)."""
    return dataset.assign_coords(
        {name: (dataset[name] / resolution).round() * resolution for name in ("latitude", "longitude")}
    )


def _grib_to_netcdf(raw_path: Path, output_path: Path, variables: tuple[str, ...], resolution: float) -> None:
    """Decode a filtered GRIB2 file and write the requested variables as NetCDF, on the grid in -180..180."""
    datasets = _open_raw_datasets(raw_path)
    try:
        dataset = _decoded_to_requested(datasets, variables)
    finally:
        for opened in datasets:
            opened.close()
    _snap_to_grid(_normalize_grid(dataset), resolution).to_netcdf(output_path)


class _GFSWaveProvider:
    """NOAA GFS-Wave on NOMADS as a `LatestRunsProvider`."""

    model = "GFS-Wave"
    provider = "nomads-gfswave-filter"
    method = "grib-filter"
    default_dataset_id = DEFAULT_DATASET_ID

    def selection_error(self, source: SourceConfig) -> str | None:
        """Return why a requested variable is not a GFS-Wave field (all of them, in one message), or ``None``."""
        errors = []
        for name in source.variables:
            try:
                _parse_variable(name)
            except UnknownVariableError as exc:
                errors.append(str(exc))
        return "; ".join(errors) or None

    def published_steps(self, run: datetime) -> list[int]:
        """Hourly to 120 h, then 3-hourly to 384 h, for every run."""
        return [*range(0, 121), *range(123, LAST_STEP + 1, 3)]

    def newest_published_run(self, source: SourceConfig) -> datetime:
        """Return the newest run whose last lead time is on NOMADS (``HEAD`` probes back to a day ago)."""
        run = _floor(latest_runs._now(), RUN_INTERVAL)
        oldest = run - PUBLICATION_MARGIN
        while run >= oldest:
            if _exists(_file_url(source, run, LAST_STEP)):
                return run
            run -= RUN_INTERVAL
        raise LookupError(f"no GFS-Wave run published since {_iso(oldest)}")

    def connect(self, source: SourceConfig) -> None:
        return None

    def retrieve_piece(
        self, connection: None, request: Request, source: SourceConfig, run: datetime, step: int, path: Path
    ) -> None:
        """Download one run's lead time over the padded region (NOMADS filter) and write NetCDF."""
        raw_path = path.with_suffix(".raw.grib2")
        try:
            _download(_filter_url(request, source, run, step), raw_path)
            with staged_output(path) as staged:
                _grib_to_netcdf(raw_path, staged, source.variables, _resolution(source))
        finally:
            raw_path.unlink(missing_ok=True)

    def crop(self, request: Request, source: SourceConfig) -> dict[str, float]:
        south, north, west, east = _bbox(request, source)
        return {"south": south, "north": north, "west": west, "east": east}


PROVIDER = _GFSWaveProvider()


register_adapter(
    SourceAdapter(
        kind="gfs_wave_latest",
        fetch=partial(fetch_latest, PROVIDER),
        plan=partial(plan_latest, PROVIDER),
        # No diagnose hook: the `gfs` adapter already checks the same packages (cfgrib, xarray).
        known_raw_keys=frozenset({"grid", "pad_deg", "base_url"}),
        # `base_url` only picks the server; the files it serves are the same.
        neutral_raw_keys=frozenset({"base_url"}),
    )
)
