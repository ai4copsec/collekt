"""Tests for request normalization, region construction, and naming."""

import json
from datetime import UTC, datetime

import pytest

import collekt  # noqa: F401 - registers every bundled adapter
from collekt.core.config.schema import parse_config
from collekt.core.naming import PatternError, bbox_hash, format_pattern, pattern_values, selection_hash
from collekt.core.request import Region, Request
from collekt.sources.base import get_adapter, registered_kinds, source_selection


def test_region_from_description_tuple():
    region = Region.from_description_tuple((35, 45, -6, 20))
    assert region.as_dict() == {"west": -6.0, "east": 20.0, "south": 35.0, "north": 45.0}


def test_region_from_point_radius_brackets_the_centre():
    region = Region.from_point_radius(latitude=13.311, longitude=42.923, radius_km=50)
    assert region.west < 42.923 < region.east
    assert region.south < 13.311 < region.north
    assert region.geometry is None
    # ~50 km is well under one degree of latitude in either direction.
    assert 0.0 < (region.north - region.south) < 2.0


def test_region_from_geojson_keeps_bbox_and_wkt(tmp_path):
    path = tmp_path / "square.geojson"
    path.write_text(
        json.dumps(
            {
                "type": "Polygon",
                "coordinates": [[[0.0, 0.0], [10.0, 0.0], [10.0, 5.0], [0.0, 5.0], [0.0, 0.0]]],
            }
        ),
        encoding="utf-8",
    )
    region = Region.from_geojson(path)
    assert (region.west, region.east, region.south, region.north) == (0.0, 10.0, 0.0, 5.0)
    assert region.geometry is not None and region.geometry.startswith("POLYGON")
    assert "geometry" in region.as_dict()


def test_request_date_only_expands_to_full_day():
    request = Request(region=Region.from_bbox((-6, 20, 35, 45)), start="2026-06-25")
    assert request.start_datetime == datetime(2026, 6, 25, tzinfo=UTC)
    assert request.end_datetime == datetime(2026, 6, 25, 23, 59, 59, 999999, tzinfo=UTC)
    assert request.iter_days() == [datetime(2026, 6, 25, tzinfo=UTC).date()]


def test_bbox_hash_is_stable():
    region = Region.from_bbox((-6, 20, 35, 45))
    assert bbox_hash(region) == bbox_hash(region)
    assert len(bbox_hash(region)) == 8


def test_pattern_formatting_and_unknown_placeholder():
    region = Region.from_bbox((-6, 20, 35, 45))
    values = pattern_values(
        source="era5",
        dataset_id="reanalysis-era5-single-levels",
        region=region,
        start=datetime(2026, 6, 25, tzinfo=UTC),
        end=datetime(2026, 6, 25, 23, 59, 59, tzinfo=UTC),
        selection={"variables": ["u10"]},
    )
    assert format_pattern("{source}_{start:%Y%m%d}_{bbox_hash}.nc", values).startswith("era5_20260625_")
    assert values["selection_hash"] == selection_hash({"variables": ["u10"]})
    with pytest.raises(PatternError, match="unknown placeholder"):
        format_pattern("{unknown}.nc", values)


def _source(**fields):
    return parse_config({"sources": {"glorys": {"kind": "cmems", **fields}}}).sources["glorys"]


def test_selection_ignores_variable_order_and_unset_values():
    first = source_selection(_source(variables=["thetao", "so"], depth=[0, 10]))
    second = source_selection(_source(variables=["so", "thetao"], depth=[0, 10]))
    assert first == second == {"depth": [0, 10], "variables": ["so", "thetao"]}
    assert source_selection(_source()) == {}


def test_selection_hash_changes_with_variables_and_depth():
    base = selection_hash(source_selection(_source(variables=["thetao"], depth=[0, 10])))
    assert len(base) == 8
    assert base == selection_hash(source_selection(_source(variables=["thetao"], depth=[0, 10])))
    assert base != selection_hash(source_selection(_source(variables=["so"], depth=[0, 10])))
    assert base != selection_hash(source_selection(_source(variables=["thetao"], depth=[0, 50])))


def test_padded_gridded_sources_include_the_crop_margin_in_their_selection():
    def era5(**fields):
        config = parse_config({"sources": {"era5": {"kind": "era5", "variables": ["2m_temperature"], **fields}}})
        return source_selection(config.sources["era5"])

    assert era5(pad_deg=0.5) == {"pad_deg": 0.5, "variables": ["2m_temperature"]}
    assert selection_hash(era5(pad_deg=0.5)) != selection_hash(era5(pad_deg=1.0))


def _selection(kind, **fields):
    return source_selection(parse_config({"sources": {"s": {"kind": kind, **fields}}}).sources["s"])


def test_every_known_setting_is_in_the_selection_unless_neutral():
    # #27: overriding GFS `resolution` must not reuse the file cached at the other resolution.
    base = _selection("gfs", variables=["TMP"], resolution="0p25")
    assert selection_hash(base) != selection_hash(_selection("gfs", variables=["TMP"], resolution="0p50"))
    assert base == _selection("gfs", variables=["TMP"], resolution="0p25", base_url="https://mirror.example")
    assert _selection("geonorge", type_names=["app:B", "app:A"]) == {"type_names": ["app:A", "app:B"]}


def test_selection_keeps_the_order_of_ordered_lists():
    assert _selection("local", region_columns=["lat", "lon"]) != _selection("local", region_columns=["lon", "lat"])


def test_neutral_raw_keys_are_known_raw_keys():
    for kind in registered_kinds():
        adapter = get_adapter(kind)
        assert adapter.neutral_raw_keys <= adapter.known_raw_keys, kind


def test_selection_hash_ignores_how_a_setting_is_written():
    def hashed(kind, **fields):
        return selection_hash(_selection(kind, variables=["v"], **fields))

    assert hashed("era5", pad_deg=1) == hashed("era5", pad_deg=1.0)
    assert hashed("gfw", max_events=0) == hashed("gfw")
    assert hashed("gfw", max_events="50") == hashed("gfw", max_events=50) != hashed("gfw")


def test_now_is_the_current_utc_time_and_resolved_fixes_it():
    before = datetime.now(UTC)
    request = Request(region=Region.from_bbox((0, 1, 50, 51)), start="2026-11-30", end="NOW")
    resolved = request.resolved()
    after = datetime.now(UTC)

    assert before <= resolved.end_datetime <= after
    assert resolved.end_datetime == resolved.end_datetime
    assert resolved.start == "2026-11-30"
    assert request.end == "NOW"


def test_omitted_end_is_still_the_end_of_the_start_day():
    request = Request(region=Region.from_bbox((0, 1, 50, 51)), start="2026-11-30").resolved()

    assert request.end_datetime == datetime(2026, 11, 30, 23, 59, 59, 999999, tzinfo=UTC)
