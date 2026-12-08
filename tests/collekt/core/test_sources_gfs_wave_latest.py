"""Tests for the freshest GFS-Wave (WAVEWATCH III) value adapter (`gfs_wave_latest`). Hermetic: no network."""

from __future__ import annotations

import re
import urllib.error
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from collekt import Fetcher
from collekt.core.config import get_config
from collekt.core.request import Region, Request
from collekt.sources import gfs_wave_latest as wave_adapter
from collekt.sources import latest_runs
from collekt.sources.base import SourceStatus

NOW = datetime(2026, 12, 3, 9, 50, tzinfo=UTC)
# Crosses 0 degrees, so the 0-360 grid NOMADS returns must be normalised.
REGION = Region.from_bbox((-4.0, 1.5, 38.0, 41.0))
VARIABLES = ["swh", "dirpw", "shts_1", "shts_2"]

WAVE = {
    "kind": "gfs_wave_latest",
    "enabled": True,
    "path": "gfs/wave_latest",
    "filename_pattern": "ww3_{date:%Y%m%d}_{hours}_{run}.nc",
    "dataset_id": "gfs-wave",
    "variables": VARIABLES,
    "temporal_sampling": "3h",
    "coverage": {"start": "2026-11-20", "end": "now+5d"},
    "grid": "global.0p16",
}


def _utc(*args):
    return datetime(*args, tzinfo=UTC)


def _cfg(tmp_path, **fields):
    return get_config(
        overrides={"source_catalogs": [], "output": {"root": str(tmp_path)}, "sources": {"wave": WAVE | fields}}
    )


def _source(**fields):
    return get_config(overrides={"source_catalogs": [], "sources": {"wave": WAVE | fields}}).sources["wave"]


def _last_72h(now=NOW):
    return Request(region=REGION, start=now - timedelta(hours=72), end=now)


def _decoded(step: int):
    """Return what cfgrib decodes from a NOMADS file: 0-360 longitudes, swell partitions in their own hypercube."""
    import numpy as np
    import xarray as xr

    coords = {
        "latitude": [38.0, 39.0, 40.0],
        # With the noise of real files (355.500015 for 355.5).
        "longitude": [355.500015, 357.5, 359.5, 1.500002],
        "time": np.datetime64("2026-12-03T00:00", "ns"),
        "step": np.timedelta64(step, "h"),
    }
    grid = ("latitude", "longitude")
    surface = xr.Dataset(
        {"swh": (grid, np.full((3, 4), float(step))), "dirpw": (grid, np.full((3, 4), 270.0))},
        coords=coords | {"surface": 1.0},
    )
    partitions = np.stack([np.full((3, 4), 10.0 * partition) for partition in (1, 2, 3)])
    swell = xr.Dataset(
        {"shts": (("orderedSequenceData", *grid), partitions, {"long_name": "Significant height of swell waves"})},
        coords=coords | {"orderedSequenceData": [1.0, 2.0, 3.0]},
    )
    return [swell, surface]


@pytest.fixture
def newest_run(monkeypatch):
    """Freeze the clock at NOW and let each test set the newest published run."""
    state = {"run": _utc(2026, 12, 3, 0), "now": NOW}

    def probe(source):
        if isinstance(state["run"], Exception):
            raise state["run"]
        return state["run"]

    monkeypatch.setattr(latest_runs, "_now", lambda: state["now"])
    monkeypatch.setattr(wave_adapter.PROVIDER, "newest_published_run", probe)
    return state


@pytest.fixture
def nomads(monkeypatch):
    """Stub the NOMADS filter download and the GRIB decoding; return the requested URLs."""
    urls = []

    def download(url, target):
        urls.append(url)
        Path(target).write_bytes(b"grib")

    def open_raw(path):
        return _decoded(int(re.search(r"\.f(\d{3})\.grib2", urls[-1]).group(1)))

    monkeypatch.setattr(wave_adapter, "_download", download)
    monkeypatch.setattr(wave_adapter, "_open_raw_datasets", open_raw)
    return urls


def test_every_run_is_hourly_to_120_h_then_3_hourly_to_384_h():
    steps = wave_adapter.PROVIDER.published_steps(_utc(2026, 12, 3, 6))
    assert len(steps) == 209
    assert steps[:2] == [0, 1]
    assert steps[119:123] == [119, 120, 123, 126]
    assert steps[-1] == 384


def test_times_are_read_from_their_own_run_then_from_the_newest_forecast(newest_run):
    _, by_day = latest_runs._resolve(wave_adapter.PROVIDER, _last_72h(), _source())
    read_from = {slot.time: (slot.run, slot.step) for slots in by_day.values() for slot in slots}
    assert read_from[_utc(2026, 11, 30, 12)] == (_utc(2026, 11, 30, 12), 0)
    assert read_from[_utc(2026, 12, 2, 21)] == (_utc(2026, 12, 2, 18), 3)
    # The 06 UTC run is not published yet: 06 and 09 UTC come from the 00 UTC forecast.
    assert read_from[_utc(2026, 12, 3, 6)] == (_utc(2026, 12, 3, 0), 6)
    assert read_from[_utc(2026, 12, 3, 9)] == (_utc(2026, 12, 3, 0), 9)


def test_lead_times_between_the_3_hourly_ones_after_120_h_are_unavailable():
    run = _utc(2026, 11, 28, 0)
    assert latest_runs._resolve_slot(wave_adapter.PROVIDER, run + timedelta(hours=123), run, None).step == 123
    slot = latest_runs._resolve_slot(wave_adapter.PROVIDER, run + timedelta(hours=121), run, None)
    assert slot.run is None
    assert "no lead time" in slot.reason


def test_filter_url_selects_the_fields_and_the_padded_region_in_negative_longitudes():
    url = wave_adapter._filter_url(Request(region=REGION, start="2026-12-03"), _source(), _utc(2026, 12, 3, 6), 3)
    base, query = url.split("?")
    assert base == "https://nomads.ncep.noaa.gov/cgi-bin/filter_gfswave.pl"
    assert query.split("&") == [
        "dir=%2Fgfs.20261203%2F06%2Fwave%2Fgridded",
        "file=gfswave.t06z.global.0p16.f003.grib2",
        # One field for both swell partitions: the filter returns all three.
        "var_DIRPW=on",
        "var_HTSGW=on",
        "var_SWELL=on",
        "subregion=",
        "leftlon=-4.5",
        "rightlon=2.0",
        "toplat=41.5",
        "bottomlat=37.5",
    ]


def test_the_0p25_grid_is_snapped_to_quarter_degrees():
    source = _source(grid="global.0p25", pad_deg=0.3)
    assert wave_adapter.PROVIDER.crop(Request(region=REGION, start="2026-12-03"), source) == {
        "south": 37.5,
        "north": 41.5,
        "west": -4.5,
        "east": 2.0,
    }
    with pytest.raises(ValueError, match="unsupported GFS-Wave grid"):
        wave_adapter._resolution(_source(grid="arctic.9km"))


@pytest.mark.parametrize("name", ["shts", "swh_1", "shts_4", "VHM0"])
def test_unknown_variables_are_rejected(name):
    with pytest.raises(wave_adapter.UnknownVariableError):
        wave_adapter._parse_variable(name)


def test_decoding_splits_swell_partitions_and_normalises_longitudes(monkeypatch, tmp_path):
    import xarray as xr

    monkeypatch.setattr(wave_adapter, "_open_raw_datasets", lambda path: _decoded(3))
    output = tmp_path / "piece.nc"
    wave_adapter._grib_to_netcdf(tmp_path / "raw.grib2", output, ("swh", "shts_1", "shts_2"), 0.25)

    with xr.open_dataset(output) as piece:
        assert sorted(piece.data_vars) == ["shts_1", "shts_2", "swh"]
        assert piece["longitude"].values.tolist() == [-4.5, -2.5, -0.5, 1.5]
        assert piece["latitude"].values.tolist() == [38.0, 39.0, 40.0]
        assert float(piece["shts_1"].max()) == 10.0
        assert float(piece["shts_2"].max()) == 20.0
        assert piece["shts_2"].attrs["long_name"] == "Significant height of swell waves (partition 2)"
        assert "orderedSequenceData" not in piece.coords
        assert "surface" not in piece.coords


def test_fetch_reuses_pieces_across_a_rolling_window(newest_run, nomads, tmp_path):
    import xarray as xr

    first = Fetcher(_last_72h(), config=_cfg(tmp_path)).download()
    assert [item.status for item in first.results] == [SourceStatus.DOWNLOADED] * 4
    assert len(nomads) == 24

    # Three hours later the 06 UTC run is out: 06 and 09 UTC are read again from it
    # (+0 h, +3 h), and the new 12 UTC time step from its +6 h. Nothing else is downloaded.
    newest_run["run"] = _utc(2026, 12, 3, 6)
    newest_run["now"] = NOW + timedelta(hours=3)
    rolled = Fetcher(_last_72h(NOW + timedelta(hours=3)), config=_cfg(tmp_path)).download()
    assert [re.search(r"file=([^&]+)", url).group(1) for url in nomads[24:]] == [
        "gfswave.t06z.global.0p16.f000.grib2",
        "gfswave.t06z.global.0p16.f003.grib2",
        "gfswave.t06z.global.0p16.f006.grib2",
    ]
    assert len(list((tmp_path / "gfs/wave_latest/pieces").glob("*.nc"))) == 27

    today = rolled.results[-1].path
    assert today.name == "ww3_20261203_00-12_2026120306.nc"
    with xr.open_dataset(today) as day:
        assert day["forecast_step"].values.tolist() == [0, 3, 0, 3, 6]
        assert day["source_cycle"].attrs["long_name"] == "GFS-Wave run the value was read from"
        assert day["swh"].sizes == {"valid_time": 5, "latitude": 3, "longitude": 4}
        assert sorted(day.data_vars) == ["dirpw", "shts_1", "shts_2", "swh"]


def test_a_failed_newest_run_check_makes_only_recent_times_unavailable(newest_run, tmp_path):
    newest_run["run"] = urllib.error.URLError("NOMADS down")
    results = Fetcher(_last_72h(), config=_cfg(tmp_path)).plan().results
    assert [item.status for item in results] == [SourceStatus.PLANNED] * 3 + [SourceStatus.SKIPPED]
    # Runs a day old are certainly published: 2 December is read up to its 06 UTC run.
    assert results[2].path.name == "ww3_20261202_00-09_2026120206.nc"
    assert "could not find the newest published GFS-Wave run" in results[3].message
    assert results[0].details["provider"] == "nomads-gfswave-filter"


def test_the_newest_run_is_the_latest_whose_last_lead_time_exists(monkeypatch):
    monkeypatch.setattr(latest_runs, "_now", lambda: NOW)
    probed = []

    def exists(url):
        probed.append(url)
        return "gfs.20261202/18/" in url

    monkeypatch.setattr(wave_adapter, "_exists", exists)
    assert wave_adapter.PROVIDER.newest_published_run(_source()) == _utc(2026, 12, 2, 18)
    assert probed[0] == (
        "https://nomads.ncep.noaa.gov/pub/data/nccf/com/gfs/prod/"
        "gfs.20261203/06/wave/gridded/gfswave.t06z.global.0p16.f384.grib2"
    )
    assert len(probed) == 3

    monkeypatch.setattr(wave_adapter, "_exists", lambda url: False)
    with pytest.raises(LookupError, match="no GFS-Wave run published since 2026-12-02T06:00:00Z"):
        wave_adapter.PROVIDER.newest_published_run(_source())


def test_bundled_catalog_offers_both_global_grids():
    sources = get_config().sources
    assert sources["gfs_wave_latest_0p16"].kind == sources["gfs_wave_latest_0p25"].kind == "gfs_wave_latest"
    assert sources["gfs_wave_latest_0p16"].raw["grid"] == "global.0p16"
    assert sources["gfs_wave_latest_0p25"].raw["grid"] == "global.0p25"
    for source in (sources["gfs_wave_latest_0p16"], sources["gfs_wave_latest_0p25"]):
        for name in source.raw["available_variables"]:
            wave_adapter._parse_variable(name)


def test_a_region_outside_the_coverage_box_is_skipped_once_without_any_request(newest_run, nomads, tmp_path):
    newest_run["run"] = AssertionError("must not look for the newest run")
    box = {"west": -180.0, "east": 180.0, "south": -15.0, "north": 52.5, "start": "2026-11-20", "end": "now+5d"}
    north_sea = Request(region=Region.from_bbox((2.0, 6.0, 55.0, 58.0)), start=NOW - timedelta(hours=72), end=NOW)
    config = _cfg(tmp_path, coverage=box)

    for result in (Fetcher(north_sea, config=config).plan(), Fetcher(north_sea, config=config).download()):
        [skipped] = result.results
        assert skipped.status == SourceStatus.SKIPPED
        assert "is outside the available coverage" in skipped.message
        assert skipped.details["availability"]["status"] == "unavailable"
    assert nomads == []


def test_unsupported_variables_are_skipped_once_with_one_message(newest_run, nomads, tmp_path):
    # The bundled entries reject these when the config is resolved (`available_variables`);
    # a custom source without that list must still fail clearly, not at every time step.
    newest_run["run"] = AssertionError("must not look for the newest run")
    config = _cfg(tmp_path, variables=["swh", "VHM0", "shts"])

    for result in (Fetcher(_last_72h(), config=config).plan(), Fetcher(_last_72h(), config=config).download()):
        [skipped] = result.results
        assert skipped.status == SourceStatus.SKIPPED
        assert skipped.message.startswith("'VHM0' is not a GFS-Wave variable")
        assert "; 'shts' is not a GFS-Wave variable" in skipped.message
    assert nomads == []
