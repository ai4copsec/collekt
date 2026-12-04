"""User-facing dataset selection configuration."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar

import yaml

from collekt.core.config.loader import load_config
from collekt.core.config.schema import Config, parse_config, selection_error


def _as_tuple(value: Iterable[Any] | Any | None) -> tuple[Any, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        return (value,)
    return tuple(value)


def _as_str_tuple(value: Iterable[Any] | Any | None) -> tuple[str, ...]:
    return tuple(str(item) for item in _as_tuple(value))


def _as_float_pair(value: Iterable[Any] | None) -> tuple[float, float] | None:
    if value is None:
        return None
    pair = tuple(float(item) for item in value)
    if len(pair) != 2:
        raise ValueError("depth must contain exactly two values: [min, max]")
    return pair


@dataclass(frozen=True)
class DatasetSelection:
    """Base class for one selected dataset."""

    key: str
    variables: tuple[str, ...] = ()

    provider: ClassVar[str]

    def __init__(self, key: str, variables: Iterable[str] | None = None) -> None:
        object.__setattr__(self, "key", str(key))
        object.__setattr__(self, "variables", _as_str_tuple(variables))

    def source_overrides(self) -> dict[str, Any]:
        """Return source fields selected by this dataset request."""
        return {"variables": list(self.variables)}

    def as_dict(self) -> dict[str, Any]:
        """Return a YAML-serializable representation."""
        data: dict[str, Any] = {"provider": self.provider, "key": self.key}
        if self.variables:
            data["variables"] = list(self.variables)
        return data


@dataclass(frozen=True, init=False)
class CMEMS(DatasetSelection):
    """Copernicus Marine dataset selection."""

    provider: ClassVar[str] = "cmems"
    depth: tuple[float, float] | None = None

    def __init__(
        self,
        key: str,
        variables: Iterable[str] | None = None,
        depth: Iterable[float] | None = None,
    ) -> None:
        super().__init__(key, variables)
        object.__setattr__(self, "depth", _as_float_pair(depth))

    def source_overrides(self) -> dict[str, Any]:
        data = super().source_overrides()
        if self.depth is not None:
            data["depth"] = list(self.depth)
        return data

    def as_dict(self) -> dict[str, Any]:
        data = super().as_dict()
        if self.depth is not None:
            data["depth"] = list(self.depth)
        return data


@dataclass(frozen=True, init=False)
class ECMWFOpenData(DatasetSelection):
    """ECMWF Open Data forecast selection."""

    provider: ClassVar[str] = "ecmwf_open_data"


@dataclass(frozen=True, init=False)
class ECMWFOpenDataLatest(DatasetSelection):
    """ECMWF Open Data selection of the freshest IFS value at every time step.

    Each 3-hourly time of the request is read from the newest IFS run that covers
    it: its own run (lead 0 h or +3 h) once published, otherwise the newest
    published run's forecast. A later request reads the times covered by a newer
    run again from it, so values always come from the freshest run available.
    Each day file records the run (`source_cycle`) and lead time
    (`forecast_step`) of every value. Downloads are cached per run and lead time
    under the output root, so a rolling window only fetches what is new. The
    bundled `ecmwf_ifs_latest_0p25` and `ecmwf_ifs_latest_0p1` entries serve the
    0.25 and 0.1 degree wind grids, and `ecmwf_ecwam_latest_0p25` and
    `ecmwf_ecwam_latest_0p1` the ECWAM wave model (`swh`, `mwd`, `pp1d`, ...).

    Example:

    ```python
    now = datetime.now(UTC)
    collekt.Fetcher(
        collekt.Request(region=region, start=now - timedelta(hours=72), end=now),
        config=collekt.DatasetConfig(collekt.ECMWFOpenDataLatest("ecmwf_ifs_latest_0p25", variables=["10u", "10v"])),
    ).download()
    ```
    """

    provider: ClassVar[str] = "ecmwf_open_data_latest"


@dataclass(frozen=True, init=False)
class GFS(DatasetSelection):
    """NOAA GFS analysis selection.

    Wind is selected as ``{height}u`` / ``{height}v`` mnemonics. The GFS analysis
    carries wind from 20 m upwards only; there is no 10 m analysis wind.

    Example:
        ```python
        collekt.GFS("gfs_analysis", variables=["20u", "20v"])
        ```
    """

    provider: ClassVar[str] = "gfs"


@dataclass(frozen=True, init=False)
class GFSWaveLatest(DatasetSelection):
    """NOAA GFS-Wave (WAVEWATCH III) selection of the freshest wave value at every time step.

    Works like `ECMWFOpenDataLatest`: each 3-hourly time of the request is read
    from the newest GFS-Wave run that covers it, and each day file records the
    run (`source_cycle`) and lead time (`forecast_step`) of every value. Fields
    are downloaded from the NOMADS GRIB filter, cropped on the server, which keeps
    about the last ten days. Variables use their decoded GRIB names: `swh`,
    `perpw`, `dirpw` (total sea), `shww`, `mpww`, `wvdir` (wind sea), and the
    three swell partitions as `shts_1` ... `shts_3`, `mpts_1` ..., `swdir_1` ....
    There is no Stokes drift. The bundled `gfs_wave_latest_0p16` (15S to 52.5N)
    and `gfs_wave_latest_0p25` (global) entries serve the two global grids.

    Example:

    ```python
    now = datetime.now(UTC)
    collekt.Fetcher(
        collekt.Request(region=region, start=now - timedelta(hours=72), end=now),
        config=collekt.DatasetConfig(collekt.GFSWaveLatest("gfs_wave_latest_0p16", variables=["swh", "dirpw"])),
    ).download()
    ```
    """

    provider: ClassVar[str] = "gfs_wave_latest"


@dataclass(frozen=True, init=False)
class ERA5(DatasetSelection):
    """ERA5 reanalysis selection."""

    provider: ClassVar[str] = "era5"


@dataclass(frozen=True, init=False)
class ERA5ARCO(DatasetSelection):
    """ERA5 reanalysis selection served from Google's public ARCO-ERA5 Zarr store.

    An alternative to `ERA5` that needs no CDS account and has no queue. Each
    Zarr chunk holds one hour of one variable for the whole globe, so the
    download volume grows with hours x variables, independent of the region
    size (about 3 MB per variable-hour). It suits short windows; for long time
    series over a small region, `ERA5` (CDS) usually transfers far less. The
    store lags real time by about a week. Variables are selected by the same long
    ERA5 names as `ERA5` and written under the same short names as the CDS
    files (e.g. `10m_u_component_of_wind` becomes `u10`).

    Example:

    ```python
    collekt.DatasetConfig(collekt.ERA5ARCO("era5_arco_reanalysis", variables=["10m_u_component_of_wind"]))
    ```

    Args:
        key: Catalog key to select.
        variables: ERA5 variable names to fetch.
    """

    provider: ClassVar[str] = "era5_arco"


@dataclass(frozen=True, init=False)
class eOdyn(DatasetSelection):
    """eOdyn dataset selection.

    Reads eOdyn's OSmose L4 surface currents from the Ocean Data Access (ODA)
    API: 3-hourly analyses on a 0.05° grid over the western Mediterranean,
    written as one region-cropped NetCDF per day. Needs the `ODA_USERNAME` and
    `ODA_PASSWORD` environment variables (shell or `.env`).

    Example:

    ```python
    collekt.DatasetConfig(collekt.eOdyn("eodyn_osmose_currents", variables=["totalewct", "totalnsct"]))
    ```

    Args:
        key: Catalog key to select.
        variables: OSmose variable names to fetch.
    """

    provider: ClassVar[str] = "eodyn"


@dataclass(frozen=True, init=False)
class Local(DatasetSelection):
    """Local, tabular-archive dataset selection.

    The archive's location (``archive_root``, ``region_columns``) and how a day's rows are
    located within it - either ``layout`` (already day-partitioned) or ``file_pattern`` +
    ``time_column`` (unpartitioned, filtered by column) - are catalog-level facts, declared
    once for the ``local`` source kind via `conf_dir` (see the "Local data collections"
    section of the docs) - not part of this selection. This picks which catalog entry and
    which variables (columns) to read for a given request, like any other source.
    """

    provider: ClassVar[str] = "local"


@dataclass(frozen=True, init=False)
class FileArchive(DatasetSelection):
    """Remote file-archive dataset selection (e.g. the AIS archives AISDK and Marine Cadastre).

    Where the provider's files live, how they are named per period, and how they are mirrored
    and converted are catalog-level facts of the ``file_archive`` source kind - not part of
    this selection. This picks the catalog entry and, optionally, which columns to keep.

    Example:

    ```python
    collekt.DatasetConfig(collekt.FileArchive("aisdk_ais"))
    ```

    Args:
        key: Catalog key of the archive to select, e.g. ``aisdk_ais`` or ``marine_cadastre_ais``.
        variables: Columns to keep; all columns when omitted.
    """

    provider: ClassVar[str] = "file_archive"


@dataclass(frozen=True, init=False)
class SkyTruth(DatasetSelection):
    """SkyTruth Cerulean slick selection."""

    provider: ClassVar[str] = "skytruth"
    limit: int | None = None

    def __init__(self, key: str = "skytruth", *, limit: int | None = None) -> None:
        super().__init__(key, ())
        object.__setattr__(self, "limit", limit)

    def source_overrides(self) -> dict[str, Any]:
        data: dict[str, Any] = {}
        if self.limit is not None:
            data["limit"] = self.limit
        return data

    def as_dict(self) -> dict[str, Any]:
        data = {"provider": self.provider, "key": self.key}
        if self.limit is not None:
            data["limit"] = self.limit
        return data


@dataclass(frozen=True, init=False)
class CopernicusDataSpace(DatasetSelection):
    """Copernicus Data Space product selection."""

    provider: ClassVar[str] = "copernicus_dataspace"
    max_records: int | None = None

    def __init__(self, key: str, *, max_records: int | None = None) -> None:
        super().__init__(key, ())
        object.__setattr__(self, "max_records", max_records)

    def source_overrides(self) -> dict[str, Any]:
        data: dict[str, Any] = {}
        if self.max_records is not None:
            data["max_records"] = self.max_records
        return data

    def as_dict(self) -> dict[str, Any]:
        data = {"provider": self.provider, "key": self.key}
        if self.max_records is not None:
            data["max_records"] = self.max_records
        return data


@dataclass(frozen=True, init=False)
class Hozint(DatasetSelection):
    """HOZINT threat-intelligence report selection.

    A credential-gated feature source with no variable selection; the
    `hozint-apiclient` tool resolves its own credentials and writes Parquet.
    """

    provider: ClassVar[str] = "hozint"

    def __init__(self, key: str = "hozint") -> None:
        super().__init__(key, ())

    def source_overrides(self) -> dict[str, Any]:
        return {}

    def as_dict(self) -> dict[str, Any]:
        return {"provider": self.provider, "key": self.key}


@dataclass(frozen=True, init=False)
class GFW(DatasetSelection):
    """Global Fishing Watch Events API selection (fishing/port visits/encounters/loitering/gaps).

    A credential-gated feature source with no variable selection. The query pages until GFW
    runs out of events, so a result is complete unless `max_events` caps it.

    Example:

    ```python
    collekt.DatasetConfig(collekt.GFW(datasets=["public-global-fishing-events:latest"]))
    ```

    Args:
        key: Catalog key to select. Defaults to `gfw`.
        datasets: GFW dataset ids to query. Defaults to the catalog's five event datasets.
        limit: Rows per request (GFW's own `limit`), not a cap on the result. `None` uses the
            client default of 99999, which keeps the common case to a single request.
        max_events: Total cap across pages. `None` collects everything; when a cap cuts a
            result short, `GFWTruncatedResultWarning` is raised.
    """

    provider: ClassVar[str] = "gfw"
    datasets: tuple[str, ...] = ()
    limit: int | None = None
    max_events: int | None = None

    def __init__(
        self,
        key: str = "gfw",
        *,
        datasets: Iterable[str] | None = None,
        limit: int | None = None,
        max_events: int | None = None,
    ) -> None:
        super().__init__(key, ())
        object.__setattr__(self, "datasets", _as_str_tuple(datasets))
        object.__setattr__(self, "limit", limit)
        object.__setattr__(self, "max_events", max_events)

    def source_overrides(self) -> dict[str, Any]:
        data: dict[str, Any] = {}
        if self.datasets:
            data["datasets"] = list(self.datasets)
        if self.limit is not None:
            data["limit"] = self.limit
        if self.max_events is not None:
            data["max_events"] = self.max_events
        return data

    def as_dict(self) -> dict[str, Any]:
        data = {"provider": self.provider, "key": self.key}
        if self.datasets:
            data["datasets"] = list(self.datasets)
        if self.limit is not None:
            data["limit"] = self.limit
        if self.max_events is not None:
            data["max_events"] = self.max_events
        return data


@dataclass(frozen=True, init=False)
class Geonorge(DatasetSelection):
    """Geonorge maritime vector-dataset selection.

    An open feature source with no variable selection: each catalog key is one
    curated Geonorge dataset, cropped to the request bbox and written as
    GeoParquet. No credentials are needed.

    Example:

    ```python
    collekt.DatasetConfig(collekt.Geonorge("geonorge_aquaculture"))
    ```

    Args:
        key: Catalog key of the Geonorge dataset to select.
    """

    provider: ClassVar[str] = "geonorge"

    def __init__(self, key: str) -> None:
        super().__init__(key, ())

    def source_overrides(self) -> dict[str, Any]:
        return {}

    def as_dict(self) -> dict[str, Any]:
        return {"provider": self.provider, "key": self.key}


DatasetLike = (
    CMEMS
    | ECMWFOpenData
    | ECMWFOpenDataLatest
    | ERA5
    | ERA5ARCO
    | GFS
    | GFSWaveLatest
    | GFW
    | Geonorge
    | eOdyn
    | FileArchive
    | Local
    | SkyTruth
    | CopernicusDataSpace
    | Hozint
)

_PROVIDERS: dict[str, type[DatasetLike]] = {
    cls.provider: cls
    for cls in (
        CMEMS,
        ECMWFOpenData,
        ECMWFOpenDataLatest,
        ERA5,
        ERA5ARCO,
        GFS,
        GFSWaveLatest,
        eOdyn,
        FileArchive,
        Local,
        SkyTruth,
        CopernicusDataSpace,
        Hozint,
        GFW,
        Geonorge,
    )
}


@dataclass(frozen=True, init=False)
class DatasetConfig:
    """Datasets and provider parameters requested for one collection run."""

    datasets: tuple[DatasetLike, ...] = field(default_factory=tuple)

    def __init__(self, *datasets: DatasetLike) -> None:
        object.__setattr__(self, "datasets", tuple(datasets))

    @classmethod
    def from_yaml(cls, path: str | Path) -> DatasetConfig:
        """Load a dataset-selection preset from YAML."""
        with open(path, encoding="utf-8") as handle:
            raw = yaml.safe_load(handle) or {}
        return cls.from_dict(raw)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> DatasetConfig:
        """Build a dataset config from a mapping with a ``datasets`` list."""
        items = raw.get("datasets", raw)
        if not isinstance(items, list):
            raise ValueError("DatasetConfig YAML must contain a 'datasets' list")
        return cls(*(_dataset_from_mapping(item) for item in items))

    def as_dict(self) -> dict[str, Any]:
        """Return a YAML-serializable representation."""
        return {"datasets": [dataset.as_dict() for dataset in self.datasets]}

    def resolve(self, conf_dir: str | Path | None = None) -> Config:
        """Resolve selected datasets against the catalog.

        Args:
            conf_dir: Optional configuration directory that extends the bundled
                catalog with additional or overriding dataset definitions.

        Returns:
            Parsed configuration containing only the selected datasets.

        Raises:
            ValueError: If a selected key is unknown, its provider does not match
                the catalog source kind, or a required variable/depth is missing.
        """
        catalog = load_config(conf_dir=conf_dir)
        sources = dict(catalog.get("sources", {}) or {})
        selected: dict[str, Any] = {}
        for dataset in self.datasets:
            if dataset.key not in sources:
                raise ValueError(f"unknown dataset key {dataset.key!r}")
            raw_source = dict(sources[dataset.key] or {})
            source_kind = str(raw_source.get("kind", dataset.key))
            if source_kind != dataset.provider:
                raise ValueError(f"dataset {dataset.key!r} is a {source_kind!r} source, not {dataset.provider!r}")
            raw_source.update(dataset.source_overrides())
            selected[dataset.key] = raw_source
        raw = dict(catalog)
        raw["sources"] = selected
        config = parse_config(raw)
        _validate_selected_sources(config)
        return config


def _dataset_from_mapping(raw: Mapping[str, Any]) -> DatasetLike:
    provider = str(raw.get("provider", "")).strip()
    if provider not in _PROVIDERS:
        known = ", ".join(sorted(_PROVIDERS))
        raise ValueError(f"unknown dataset provider {provider!r}; expected one of: {known}")
    cls = _PROVIDERS[provider]
    data = dict(raw)
    data.pop("provider", None)
    return cls(**data)


def _validate_selected_sources(config: Config) -> None:
    errors = [message for source in config.sources.values() if (message := selection_error(source))]
    if errors:
        raise ValueError("; ".join(errors))
