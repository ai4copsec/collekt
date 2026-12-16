"""Offline tests for the ERA5 (CDS) adapter: planning only, no CDS request."""

from collekt import ERA5, DatasetConfig, Fetcher
from collekt.core.config import get_config
from collekt.core.request import Region, Request
from collekt.sources.base import SourceStatus

WAVES = [
    "significant_height_of_combined_wind_waves_and_swell",
    "peak_wave_period",
    "mean_wave_period",
    "mean_wave_direction",
    "u_component_stokes_drift",
    "v_component_stokes_drift",
]


def test_bundled_catalog_offers_era5_waves_with_stokes_drift():
    source = get_config().sources["era5_waves"]
    assert source.kind == "era5"
    assert source.dataset_id == "reanalysis-era5-single-levels"
    assert set(WAVES) <= set(source.available_variables)
    # Waves come on their own 0.5 degree grid: kept apart from the 0.25 degree winds.
    assert not set(WAVES) & set(get_config().sources["era5_reanalysis"].available_variables)


def test_era5_waves_plan_one_cds_request_per_day_with_every_hour(tmp_path):
    request = Request(region=Region.from_bbox((3.0, 6.0, 40.0, 43.0)), start="2025-06-15", end="2025-06-16")
    config = DatasetConfig(ERA5("era5_waves", variables=WAVES))

    result = Fetcher(request, config=config, output_dir=tmp_path).plan()

    assert [item.status for item in result.results] == [SourceStatus.PLANNED] * 2
    body = result.results[0].details["request"]
    assert body["dataset_id"] == "reanalysis-era5-single-levels"
    assert body["variable"] == WAVES
    assert len(body["time"]) == 24
