"""Offline tests for the feature/file source adapters.

Skytruth, HOZINT, GFW, and Copernicus Data Space are per-request sources. Their
network/tooling boundaries are stubbed, so no credentials or downloads are
needed. Skytruth's and GFW's Parquet-writing paths need damast and are covered
separately when it's installed.
"""

import asyncio
import datetime
import json
import types
import warnings
from pathlib import Path

import pytest
import requests

from collekt import Change, Fetcher
from collekt.core.config import get_config
from collekt.core.naming import bbox_hash as bbox_hash_of
from collekt.core.naming import selection_hash
from collekt.core.request import Region, Request
from collekt.sources import copernicus_dataspace, gfw, hozint, skytruth
from collekt.sources.base import SourceStatus, source_selection


def _cfg(tmp_path, **sources):
    return get_config(overrides={"source_catalogs": [], "output": {"root": str(tmp_path)}, "sources": sources})


def _request(**kwargs):
    kwargs.setdefault("region", Region.from_bbox((-6, 20, 35, 45)))
    kwargs.setdefault("start", "2024-01-30")
    return Request(**kwargs)


# --- Skytruth ---------------------------------------------------------------

SKYTRUTH = {
    "kind": "skytruth",
    "enabled": True,
    "path": "skytruth",
    "filename_pattern": "skytruth_{start:%Y%m%d}_{bbox_hash}.parquet",
    "limit": 1000,
}


def _skytruth_source():
    return _cfg(Path("/tmp"), skytruth_slicks=SKYTRUTH).sources["skytruth_slicks"]


def test_skytruth_query_parameters_use_bbox_and_datetime():
    params = skytruth._query_parameters(_request(), _skytruth_source())
    assert params["bbox"] == "-6.0,35.0,20.0,45.0"
    assert params["limit"] == 1000
    assert params["datetime"] == "2024-01-30T00:00:00Z/2024-01-30T23:59:59Z"
    assert "filter" not in params


def test_skytruth_query_parameters_use_geometry_filter():
    region = Region(west=-6, east=20, south=35, north=45, geometry="POLYGON ((-6 35, 20 35, 20 45, -6 45, -6 35))")
    params = skytruth._query_parameters(Request(region=region, start="2024-01-30"), _skytruth_source())
    assert params["filter"].startswith("S_INTERSECTS(geometry, POLYGON")
    assert params["filter-lang"] == "cql2-text"
    assert "bbox" not in params


def test_skytruth_plan_reports_query_without_network(tmp_path):
    result = Fetcher(_request(), config=_cfg(tmp_path, skytruth_slicks=SKYTRUTH)).plan()

    assert result.summary.planned == 1
    assert result.results[0].details["provider"] == "skytruth"
    assert "bbox" in result.results[0].details["request"]


def test_skytruth_zero_features_is_a_warning(tmp_path, monkeypatch):
    monkeypatch.setattr(skytruth, "_fetch_pages", lambda url, parameters: ([], "http://cerulean/items"))
    result = Fetcher(_request(), config=_cfg(tmp_path, skytruth_slicks=SKYTRUTH)).download()

    assert result.summary.skipped == 1
    assert "0 features" in result.results[0].message


def test_skytruth_query_failure_is_a_warning(tmp_path, monkeypatch):
    # A malformed JSON body isn't a requests.exceptions.RequestException, but it
    # must still degrade to a SKIPPED result rather than aborting the whole run.
    def _raise(url, parameters):
        raise json.JSONDecodeError("bad json", "", 0)

    monkeypatch.setattr(skytruth, "_fetch_pages", _raise)
    result = Fetcher(_request(), config=_cfg(tmp_path, skytruth_slicks=SKYTRUTH)).download()

    assert result.summary.skipped == 1
    assert "bad json" in result.results[0].message


def test_skytruth_write_parquet_failure_is_a_warning(tmp_path, monkeypatch):
    # e.g. damast/geopandas missing: _write_parquet raising must not crash the run.
    monkeypatch.setattr(skytruth, "_fetch_pages", lambda url, parameters: ([{"id": 1}], "http://cerulean/items"))

    def _raise(features, output_path, request_url):
        raise ImportError("damast is not installed")

    monkeypatch.setattr(skytruth, "_write_parquet", _raise)
    result = Fetcher(_request(), config=_cfg(tmp_path, skytruth_slicks=SKYTRUTH)).download()

    assert result.summary.skipped == 1
    assert "damast is not installed" in result.results[0].message


def test_skytruth_reuses_existing_parquet(tmp_path, monkeypatch):
    def _must_not_query(url, parameters):
        raise AssertionError("cached file should be reused without querying")

    monkeypatch.setattr(skytruth, "_fetch_pages", _must_not_query)
    cfg = _cfg(tmp_path, skytruth_slicks=SKYTRUTH)
    fetcher = Fetcher(_request(), config=cfg)
    # Pre-create the exact output file the adapter would write.
    target = fetcher.plan().results[0].path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("parquet", encoding="utf-8")

    result = fetcher.download()
    assert result.summary.reused == 1


def _skytruth_feature(feature_id: int, *, hitl_cls: int | None) -> dict:
    return {
        "type": "Feature",
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[0.0, 35.0], [1.0, 35.0], [1.0, 36.0], [0.0, 36.0], [0.0, 35.0]]],
        },
        "properties": {
            "aoi_type_1_ids": [1],
            "aoi_type_2_ids": [2],
            "aoi_type_3_ids": [3],
            "area": 1000.0,
            "aspect_ratio_factor": 0.4,
            "centerlines": {
                "type": "FeatureCollection",
                "features": [
                    {
                        "id": f"centerline-{feature_id}",
                        "type": "Feature",
                        "properties": {"area": 1000.0, "length": 50.0},
                        "geometry": {
                            "type": "LineString",
                            "coordinates": [[0.0, 35.0], [1.0, 36.0]],
                        },
                    }
                ],
            },
            "cls": 1,
            "fill_factor": 0.6,
            "hitl_cls": hitl_cls,
            "hitl_cls_name": "possible oil",
            "id": feature_id,
            "length": 50.0,
            "linearity": 0.8,
            "machine_confidence": 0.9,
            "max_source_collated_score": 0.2,
            "orchestrator_run": 42,
            "perimeter": 120.0,
            "polsby_popper": 0.5,
            "s1_scene_id": f"S1A_TEST_{feature_id}",
            "slick_confidence": "0.75",
            "slick_timestamp": "2024-01-30T12:00:00Z",
            "slick_url": f"https://cerulean.skytruth.org/slicks/{feature_id}",
            "source_type_1_ids": ["vessel-1"],
            "source_type_2_ids": ["infra-1"],
            "source_type_3_ids": ["dark-1"],
        },
    }


def test_skytruth_write_parquet_normalizes_damast_types(tmp_path):
    pl = pytest.importorskip("polars")

    output_path = tmp_path / "skytruth.parquet"
    features = [
        _skytruth_feature(1, hitl_cls=None),
        _skytruth_feature(2, hitl_cls=2),
    ]

    with warnings.catch_warnings(record=True) as records:
        warnings.simplefilter("always")
        skytruth._write_parquet(features, output_path, "https://api.cerulean.skytruth.org/items")

    damast_warnings = [record for record in records if "DataSpecification.apply" in str(record.message)]
    assert damast_warnings == []

    schema = pl.read_parquet(output_path).schema
    assert schema["hitl_cls"] == pl.Int64
    assert schema["slick_confidence"] == pl.Float64
    assert schema["geometry_geojson"] == pl.String


# --- HOZINT -----------------------------------------------------------------

HOZINT = {"kind": "hozint", "enabled": True, "path": "hozint", "command": ["hozint-apiclient", "query"]}


def _hozint_run_writing(returncode=0, filename="hozint-reports.parquet"):
    def _run(cmd):
        out_dir = Path(cmd[cmd.index("--output-dir") + 1])
        if returncode == 0:
            (out_dir / filename).write_text("parquet", encoding="utf-8")
        return types.SimpleNamespace(returncode=returncode)

    return _run


def test_hozint_downloads_reports(tmp_path, monkeypatch):
    monkeypatch.setattr(hozint, "_run", _hozint_run_writing())
    result = Fetcher(_request(), config=_cfg(tmp_path, hozint=HOZINT)).download()

    assert result.summary.downloaded == 1
    assert result.files[0].name == "hozint-reports.parquet"
    assert result.results[0].format == "parquet"


def test_hozint_nonzero_exit_is_a_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(hozint, "_run", _hozint_run_writing(returncode=2))
    result = Fetcher(_request(), config=_cfg(tmp_path, hozint=HOZINT)).download()

    assert result.summary.failed == 1
    assert "exited with 2" in result.results[0].message


def test_hozint_missing_tool_is_a_warning(tmp_path, monkeypatch):
    def _raise(cmd):
        raise FileNotFoundError("hozint-apiclient")

    monkeypatch.setattr(hozint, "_run", _raise)
    result = Fetcher(_request(), config=_cfg(tmp_path, hozint=HOZINT)).download()

    assert result.summary.skipped == 1
    assert "not available" in result.results[0].message


def test_hozint_reuses_cached_reports(tmp_path, monkeypatch):
    monkeypatch.setattr(hozint, "_run", _hozint_run_writing())
    cfg = _cfg(tmp_path, hozint=HOZINT)
    first = Fetcher(_request(), config=cfg).download()
    second = Fetcher(_request(), config=cfg).download()

    assert first.summary.downloaded == 1
    assert second.summary.reused == 1


def test_hozint_plan_reports_command(tmp_path):
    result = Fetcher(_request(), config=_cfg(tmp_path, hozint=HOZINT)).plan()

    assert result.summary.planned == 1
    command = result.results[0].details["request"]["command"]
    assert command[0] == "hozint-apiclient"
    assert "--from-time" in command


# --- GFW ---------------------------------------------------------------------

GFW = {
    "kind": "gfw",
    "enabled": True,
    "path": "gfw",
    "filename_pattern": "gfw_{start:%Y%m%d}_{end:%Y%m%d}_{bbox_hash}{geometry_hash}_{selection_hash}.parquet",
    "datasets": ["public-global-fishing-events:latest"],
    "limit": 1000,
}


def _gfw_source():
    return _cfg(Path("/tmp"), gfw=GFW).sources["gfw"]


def _fake_event(data):
    return types.SimpleNamespace(model_dump=lambda: data)


def test_gfw_geometry_uses_bbox_when_no_precise_geometry():
    region = Region.from_bbox((-6, 20, 35, 45))
    geometry = gfw._geometry(region)

    assert geometry["type"] == "Polygon"
    ring = geometry["coordinates"][0]
    assert ring[0] == ring[-1]  # closed ring
    lons = [point[0] for point in ring]
    lats = [point[1] for point in ring]
    assert (min(lons), max(lons)) == (-6.0, 20.0)
    assert (min(lats), max(lats)) == (35.0, 45.0)


def test_gfw_geometry_uses_precise_geometry_when_given():
    region = Region(west=-6, east=20, south=35, north=45, geometry="POLYGON ((0 35, 1 35, 1 36, 0 36, 0 35))")
    geometry = gfw._geometry(region)

    assert geometry["type"] == "Polygon"
    # The precise triangle-ish geometry, not the wider bbox rectangle.
    assert geometry["coordinates"][0][0] == (0.0, 35.0)


def test_gfw_geometry_rejects_a_multipolygon():
    # Reachable via Region.from_geojson: unary_union of disjoint features yields a MultiPolygon.
    # gfwapiclient's EventGeometry.type is an untyped str, so this must be caught here rather
    # than reach the API and fail server-side.
    region = Region(
        west=-6,
        east=20,
        south=35,
        north=45,
        geometry="MULTIPOLYGON (((0 35, 1 35, 1 36, 0 36, 0 35)), ((10 35, 11 35, 11 36, 10 36, 10 35)))",
    )
    with pytest.raises(ValueError, match="Polygon"):
        gfw._geometry(region)


def test_gfw_output_path_differs_for_same_bbox_different_geometry(tmp_path):
    # Two distinct polygons sharing a bounding box must not collide on the same output path -
    # bbox_hash alone can't tell them apart, and _geometry() queries the precise polygon.
    bbox_only = Region.from_bbox((-6, 20, 35, 45))
    polygon_a = Region(west=-6, east=20, south=35, north=45, geometry="POLYGON ((0 35, 1 35, 1 36, 0 36, 0 35))")
    polygon_b = Region(west=-6, east=20, south=35, north=45, geometry="POLYGON ((5 40, 6 40, 6 41, 5 41, 5 40))")

    source = _gfw_source()
    request_dir = tmp_path

    def _path(region):
        request = Request(region=region, start="2026-08-01", end="2026-08-07")
        return gfw._output_path(request, source, request_dir)

    path_bbox, path_a, path_b = _path(bbox_only), _path(polygon_a), _path(polygon_b)
    assert len({path_bbox, path_a, path_b}) == 3

    # A plain bbox request's filename carries no geometry-hash segment at all: bbox_hash is
    # immediately followed by the selection hash, not an extra "_<hash>" segment.
    bbox_hash = bbox_hash_of(bbox_only)
    selection = selection_hash(source_selection(source))
    assert path_bbox.name == f"gfw_20260801_20260807_{bbox_hash}_{selection}.parquet"
    assert path_a.name.startswith(f"gfw_20260801_20260807_{bbox_hash}_")
    assert path_a.name != path_bbox.name


def test_gfw_selection_changes_the_output_path():
    # A capped and an uncapped run, or runs over other datasets, hold different events; sharing a
    # cache path would keep serving the old file. The page size `limit` does not change the events.
    request = Request(region=Region.from_bbox((-6, 20, 35, 45)), start="2026-08-01", end="2026-08-07")

    def _path(**fields):
        return gfw._output_path(request, _cfg(Path("/tmp"), gfw=GFW | fields).sources["gfw"], Path("/tmp"))

    base = _path()
    assert _path(max_events=50) != base
    assert _path(datasets=["public-global-port-visits-events:latest"]) != base
    assert _path(limit=10) == base


def test_gfw_deprecated_cap_suffix_placeholder_still_formats():
    # A custom pattern written before {selection_hash} keeps working instead of failing every run.
    request = Request(region=Region.from_bbox((-6, 20, 35, 45)), start="2026-08-01", end="2026-08-07")
    old_pattern = {"filename_pattern": "gfw_{start:%Y%m%d}_{bbox_hash}{cap_suffix}.parquet"}

    def _name(**fields):
        return gfw._output_path(
            request, _cfg(Path("/tmp"), gfw=GFW | old_pattern | fields).sources["gfw"], Path("/tmp")
        ).name

    assert _name() == f"gfw_20260801_{bbox_hash_of(request.region)}.parquet"
    assert _name(max_events=50) == f"gfw_20260801_{bbox_hash_of(request.region)}_max50.parquet"


def test_gfw_query_window_end_date_is_exclusive_adjusted():
    # GFW's end_date is exclusive - the request's own end day must still be included.
    request = Request(region=Region.from_bbox((-6, 20, 35, 45)), start="2026-08-01", end="2026-08-07")
    start_date, end_date = gfw._query_window(request)

    assert start_date == "2026-08-01"
    assert end_date == "2026-08-08"


def test_gfw_flatten_event_extracts_nested_fields():
    row = gfw._flatten_event(
        _fake_event(
            {
                "id": "evt-1",
                "type": "fishing",
                # gfwapiclient's model_dump() keeps timezone-aware datetime objects, not strings.
                "start": datetime.datetime(2026, 8, 1, 0, 0, tzinfo=datetime.UTC),
                "end": datetime.datetime(2026, 8, 1, 1, 0, tzinfo=datetime.UTC),
                "position": {"lat": 68.1, "lon": 13.5},
                "bounding_box": [13.0, 68.0, 14.0, 68.2],
                "distances": {
                    "start_distance_from_shore_km": 1.0,
                    "end_distance_from_shore_km": 2.0,
                    "start_distance_from_port_km": 0.5,
                    "end_distance_from_port_km": 0.0,
                },
                "vessel": {"id": "v-1", "name": "TEST VESSEL", "ssvid": "257000000", "flag": "NOR", "type": "fishing"},
                "regions": {
                    "eez": ["5686"],
                    "mpa": [],
                    "rfmo": [],
                    "fao": [],
                    "major_fao": [],
                    "eez_12_nm": [],
                    "high_seas": [],
                    "mpa_no_take_partial": [],
                    "mpa_no_take": [],
                },
                "encounter": None,
                "fishing": {
                    "total_distance_km": 0.8,
                    "average_speed_knots": 0.002,
                    "average_duration_hours": None,
                    "potential_risk": False,
                    "vessel_public_authorization_status": "publicly_authorized",
                },
                "gap": None,
                "loitering": None,
                "port_visit": None,
            }
        )
    )

    assert row["lat"] == 68.1
    assert row["lon"] == 13.5
    assert row["vessel_ssvid"] == "257000000"
    assert row["start_distance_from_shore_km"] == 1.0
    assert row["regions"]["eez"] == ["5686"]
    assert json.loads(row["fishing_json"])["total_distance_km"] == 0.8
    assert row["encounter_json"] is None
    assert row["port_visit_json"] is None


def test_gfw_fetch_events_works_inside_a_running_event_loop(monkeypatch):
    # A Jupyter kernel (ipykernel >= 7) runs every cell inside a live event loop, where a bare
    # asyncio.run() raises RuntimeError. collekt ships notebooks, so the sync wrapper must cope.
    async def _fake_get_all_events(source, region, start_date, end_date, on_page=None):
        return [{"id": "evt-1"}]

    monkeypatch.setattr(gfw, "_get_all_events", _fake_get_all_events)

    async def _in_a_loop():
        return gfw._fetch_events(_gfw_source(), Region.from_bbox((-6, 20, 35, 45)), "2026-08-01", "2026-08-08")

    assert asyncio.run(_in_a_loop()) == [{"id": "evt-1"}]


class _FakeEvents:
    """Stand-in for `gfw.Client().events`, returning canned pages and recording each call."""

    def __init__(self, pages):
        self.pages = list(pages)
        self.calls = []

    async def get_all_events(self, **kwargs):
        self.calls.append(kwargs)
        page = self.pages.pop(0) if self.pages else []
        return types.SimpleNamespace(data=lambda page=page: [_fake_event(row) for row in page])


def _ids(count, start=0, prefix="evt"):
    return [{"id": f"{prefix}-{i}"} for i in range(start, start + count)]


def _collect(events, *, page_size, max_events=None, on_page=None):
    return asyncio.run(
        gfw._collect_pages(
            events,
            datasets=["public-global-fishing-events:latest"],
            start_date="2026-08-01",
            end_date="2026-08-08",
            geometry={"type": "Polygon", "coordinates": []},
            page_size=page_size,
            max_events=max_events,
            on_page=on_page or (lambda page, total: None),
        )
    )


def test_gfw_pages_until_a_short_page_arrives():
    # The endpoint reports no total, so a full page is the only signal that more may follow.
    events = _FakeEvents([_ids(3, 0), _ids(3, 3), _ids(2, 6)])

    rows = _collect(events, page_size=3)

    assert [row["id"] for row in rows] == [f"evt-{i}" for i in range(8)]
    assert [call["offset"] for call in events.calls] == [0, 3, 6]
    assert {call["limit"] for call in events.calls} == {3}
    assert {call["sort"] for call in events.calls} == {gfw.EVENT_SORT}


def test_gfw_single_short_page_issues_one_request():
    events = _FakeEvents([_ids(2, 0)])

    rows = _collect(events, page_size=10)

    assert len(rows) == 2
    assert len(events.calls) == 1


def test_gfw_unset_page_size_compares_against_the_client_default():
    # page_size=None reaches the API as gfwapiclient's 99999; a 2-row page is short against
    # that, so the loop must stop rather than paging forever on `len(page) < None`.
    events = _FakeEvents([_ids(2, 0)])

    rows = _collect(events, page_size=None)

    assert len(rows) == 2
    assert len(events.calls) == 1
    assert events.calls[0]["limit"] is None


def test_gfw_max_events_caps_the_result_and_warns():
    events = _FakeEvents([_ids(3, 0), _ids(3, 3), _ids(3, 6)])

    with pytest.warns(gfw.GFWTruncatedResultWarning, match="max_events=4"):
        rows = _collect(events, page_size=3, max_events=4)

    assert [row["id"] for row in rows] == ["evt-0", "evt-1", "evt-2", "evt-3"]
    assert len(events.calls) == 2  # stopped as soon as the cap was reached


def test_gfw_max_events_exactly_matching_a_complete_result_does_not_warn():
    # Hitting the cap on the final short page means nothing was actually dropped.
    events = _FakeEvents([_ids(3, 0), _ids(1, 3)])

    with warnings.catch_warnings():
        warnings.simplefilter("error", gfw.GFWTruncatedResultWarning)
        rows = _collect(events, page_size=3, max_events=4)

    assert len(rows) == 4


def test_gfw_duplicate_ids_across_pages_collapse():
    events = _FakeEvents([_ids(3, 0), [{"id": "evt-2"}, {"id": "evt-3"}, {"id": "evt-4"}], _ids(1, 5)])

    rows = _collect(events, page_size=3)

    assert [row["id"] for row in rows] == ["evt-0", "evt-1", "evt-2", "evt-3", "evt-4", "evt-5"]


def test_gfw_rows_without_an_id_are_kept():
    events = _FakeEvents([[{"id": None}, {"id": None}]])

    rows = _collect(events, page_size=10)

    assert len(rows) == 2


def test_gfw_on_page_reports_running_progress():
    events = _FakeEvents([_ids(3, 0), _ids(1, 3)])
    seen = []

    _collect(events, page_size=3, on_page=lambda page, total: seen.append((page, total)))

    assert seen == [(1, 3), (2, 4)]


def test_gfw_truncation_warning_crosses_the_worker_thread():
    # In a notebook the query runs in a worker thread; a warning raised there would be
    # invisible to the caller's catch_warnings unless it is re-raised in the calling thread.
    async def _warns(source, region, start_date, end_date, on_page=None):
        warnings.warn("capped", gfw.GFWTruncatedResultWarning, stacklevel=2)
        return [{"id": "evt-1"}]

    async def _in_a_loop():
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            rows = gfw._fetch_events(_gfw_source(), Region.from_bbox((-6, 20, 35, 45)), "2026-08-01", "2026-08-08")
        return rows, [w.category for w in caught]

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(gfw, "_get_all_events", _warns)
        rows, categories = asyncio.run(_in_a_loop())

    assert rows == [{"id": "evt-1"}]
    assert gfw.GFWTruncatedResultWarning in categories


def test_gfw_plan_reports_query_without_network(tmp_path):
    result = Fetcher(_request(), config=_cfg(tmp_path, gfw=GFW)).plan()

    assert result.summary.planned == 1
    details = result.results[0].details
    assert details["provider"] == "gfw"
    assert details["request"]["datasets"] == ["public-global-fishing-events:latest"]
    assert details["request"]["geometry"]["type"] == "Polygon"


def test_gfw_limit_has_no_in_code_default(tmp_path):
    # The shipped default lives in gfw.yaml alone - a source config that omits `limit`
    # must not silently fall back to some other hardcoded value in gfw.py.
    bare = _cfg(tmp_path, gfw={"kind": "gfw", "path": "gfw"}).sources["gfw"]
    assert bare.raw.get("limit") is None
    assert gfw._page_size(bare) is None
    assert gfw._max_events(bare) is None


def test_gfw_bundled_catalog_ships_an_uncapped_query():
    # A page size or a cap in the shipped catalog would silently drop events from any
    # request busy enough to fill it; paging to exhaustion is the default.
    import collekt

    source = collekt.DatasetConfig(collekt.GFW()).resolve().sources["gfw"]
    assert source.raw["limit"] is None
    assert source.raw["max_events"] is None


def test_gfw_non_positive_limit_is_treated_as_unset(tmp_path):
    # The client turns `limit or 99999` into 99999, so 0 means "client default", never
    # "no events" - the page-size helper has to agree, or the loop never terminates.
    source = _cfg(tmp_path, gfw={"kind": "gfw", "path": "gfw", "limit": 0, "max_events": 0}).sources["gfw"]
    assert gfw._page_size(source) is None
    assert gfw._max_events(source) is None


def test_gfw_zero_events_is_a_warning(tmp_path, monkeypatch):
    monkeypatch.setattr(gfw, "_fetch_events", lambda source, region, start_date, end_date, on_page=None: [])
    result = Fetcher(_request(), config=_cfg(tmp_path, gfw=GFW)).download()

    assert result.summary.skipped == 1
    assert "0 events" in result.results[0].message


def test_gfw_query_failure_is_a_warning(tmp_path, monkeypatch):
    def _raise(source, region, start_date, end_date, on_page=None):
        raise RuntimeError("401 Unauthorized")

    monkeypatch.setattr(gfw, "_fetch_events", _raise)
    result = Fetcher(_request(), config=_cfg(tmp_path, gfw=GFW)).download()

    assert result.summary.skipped == 1
    assert "401 Unauthorized" in result.results[0].message


def test_gfw_write_parquet_failure_is_a_warning(tmp_path, monkeypatch):
    monkeypatch.setattr(
        gfw, "_fetch_events", lambda source, region, start_date, end_date, on_page=None: [{"id": "evt-1"}]
    )

    def _raise(events, output_path, source):
        raise ImportError("damast is not installed")

    monkeypatch.setattr(gfw, "_write_parquet", _raise)
    result = Fetcher(_request(), config=_cfg(tmp_path, gfw=GFW)).download()

    assert result.summary.skipped == 1
    assert "damast is not installed" in result.results[0].message


def test_gfw_reuses_existing_parquet(tmp_path, monkeypatch):
    def _must_not_query(source, region, start_date, end_date, on_page=None):
        raise AssertionError("cached file should be reused without querying")

    monkeypatch.setattr(gfw, "_fetch_events", _must_not_query)
    cfg = _cfg(tmp_path, gfw=GFW)
    fetcher = Fetcher(_request(), config=cfg)
    target = fetcher.plan().results[0].path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("parquet", encoding="utf-8")

    result = fetcher.download()
    assert result.summary.reused == 1


def test_gfw_write_parquet_produces_expected_schema(tmp_path):
    pl = pytest.importorskip("polars")
    pytest.importorskip("damast")

    output_path = tmp_path / "gfw.parquet"
    events = [
        gfw._flatten_event(
            _fake_event(
                {
                    "id": "evt-1",
                    "type": "fishing",
                    "start": datetime.datetime(2026, 8, 1, 0, 0, tzinfo=datetime.UTC),
                    "end": datetime.datetime(2026, 8, 1, 1, 0, tzinfo=datetime.UTC),
                    "position": {"lat": 68.1, "lon": 13.5},
                    "bounding_box": [13.0, 68.0, 14.0, 68.2],
                    "distances": {
                        "start_distance_from_shore_km": 1.0,
                        "end_distance_from_shore_km": 2.0,
                        "start_distance_from_port_km": 0.5,
                        "end_distance_from_port_km": 0.0,
                    },
                    "vessel": {
                        "id": "v-1",
                        "name": "TEST VESSEL",
                        "ssvid": "257000000",
                        "flag": "NOR",
                        "type": "fishing",
                    },
                    "regions": {
                        "eez": ["5686"],
                        "mpa": [],
                        "rfmo": [],
                        "fao": [],
                        "major_fao": [],
                        "eez_12_nm": [],
                        "high_seas": [],
                        "mpa_no_take_partial": [],
                        "mpa_no_take": [],
                    },
                    "encounter": None,
                    "fishing": {"total_distance_km": 0.8},
                    "gap": None,
                    "loitering": None,
                    "port_visit": None,
                }
            )
        ),
    ]

    with warnings.catch_warnings(record=True) as records:
        warnings.simplefilter("always")
        gfw._write_parquet(events, output_path, _gfw_source())

    # `mpa` and the other empty region lists infer as List(Null): cast before damast sees them.
    assert [record for record in records if "DataSpecification.apply" in str(record.message)] == []

    schema = pl.read_parquet(output_path).schema
    assert schema["lat"] == pl.Float64
    assert schema["start"] == pl.Datetime(time_unit="us", time_zone="UTC")
    assert schema["bounding_box"] == pl.List(pl.Float64)
    assert schema["fishing_json"] == pl.String
    assert schema["regions"].to_schema()["mpa"] == pl.List(pl.String)


def test_gfw_write_parquet_handles_a_rare_event_type_beyond_the_inference_window(tmp_path):
    # Only one *_json column is populated per event, so an event type that first appears past
    # polars' default 100-row inference window used to make the column infer as Null and then
    # fail on the first string below it. Reachable in real data: 100+ port visits, then a
    # loitering event.
    pl = pytest.importorskip("polars")
    pytest.importorskip("damast")

    def _event(index, kind):
        payload = dict.fromkeys(
            ["id", "type", "start", "end", "position", "regions", "bounding_box", "distances", "vessel"]
        )
        payload.update(
            {"id": f"evt-{index}", "type": kind, "encounter": None, "fishing": None, "gap": None, "port_visit": None}
        )
        payload["loitering"] = {"total_time_hours": 135.6} if kind == "loitering" else None
        if kind == "port_visit":
            payload["port_visit"] = {"confidence": 4}
        return gfw._flatten_event(_fake_event(payload))

    events = [_event(i, "port_visit") for i in range(150)] + [_event(150, "loitering")]
    output_path = tmp_path / "gfw.parquet"

    with warnings.catch_warnings(record=True) as records:
        warnings.simplefilter("always")
        gfw._write_parquet(events, output_path, _gfw_source())

    # Distances and regions are null in every event here: they must still reach damast typed.
    assert [record for record in records if "DataSpecification.apply" in str(record.message)] == []

    table = pl.read_parquet(output_path)
    assert table.height == 151
    assert table.schema["start_distance_from_port_km"] == pl.Float64
    assert table.schema["loitering_json"] == pl.String
    assert table.filter(pl.col("loitering_json").is_not_null()).height == 1


def test_gfw_diagnose_ok_when_token_present(tmp_path, monkeypatch):
    monkeypatch.setenv(gfw.GFW_TOKEN_ENV, "secret")
    checks = gfw.diagnose(_cfg(tmp_path, gfw=GFW), online=False)

    assert len(checks) == 1
    assert checks[0].status == "ok"
    assert gfw.GFW_TOKEN_ENV in checks[0].message


def test_gfw_diagnose_warns_when_token_missing(tmp_path, monkeypatch):
    monkeypatch.delenv(gfw.GFW_TOKEN_ENV, raising=False)
    checks = gfw.diagnose(_cfg(tmp_path, gfw=GFW), online=False)

    assert len(checks) == 1
    assert checks[0].status == "warn"
    assert gfw.GFW_TOKEN_ENV in checks[0].message


# --- Copernicus Data Space --------------------------------------------------

DATASPACE = {
    "kind": "copernicus_dataspace",
    "enabled": True,
    "path": "dataspace",
    "collection": "sentinel-1-grd",
    "max_records": 10,
}


def _stub_dataspace(monkeypatch, features):
    monkeypatch.setattr(copernicus_dataspace, "_credentials", lambda: ("user", "pass"))
    monkeypatch.setattr(copernicus_dataspace, "_login", lambda username, password: "token")
    monkeypatch.setattr(copernicus_dataspace, "_search", lambda token, params: {"features": features})
    monkeypatch.setattr(
        copernicus_dataspace, "_download", lambda url, token, path: Path(path).write_text("product", encoding="utf-8")
    )


def test_dataspace_downloads_products(tmp_path, monkeypatch):
    feature = {"id": "S1A", "assets": {"Product": {"href": "https://x/prod", "file:local_path": "S1A_prod.SAFE.zip"}}}
    _stub_dataspace(monkeypatch, [feature])
    result = Fetcher(_request(), config=_cfg(tmp_path, dataspace=DATASPACE)).download()

    assert result.summary.downloaded == 1
    assert result.files[0].name == "S1A_prod.SAFE.zip"
    assert result.results[0].format == "zip"


def _product(product_id, updated="2026-11-30T10:00:00Z"):
    return {
        "id": product_id,
        "properties": {"updated": updated},
        "assets": {"Product": {"href": f"https://x/{product_id}", "file:local_path": f"{product_id}.SAFE.zip"}},
    }


@pytest.mark.parametrize("use_cache", [True, False])
def test_dataspace_rerun_reports_only_newly_ingested_products(tmp_path, monkeypatch, use_cache):
    config = _cfg(tmp_path, dataspace=DATASPACE)
    _stub_dataspace(monkeypatch, [_product("A")])
    Fetcher(_request(), config=config).download()
    _stub_dataspace(monkeypatch, [_product("A"), _product("B")])

    result = Fetcher(_request(), config=config).download(use_cache=use_cache)

    assert result.changes.added == (Change(source="dataspace", key="B", path="dataspace/B.SAFE.zip"),)
    assert result.changes.updated == ()
    assert result.changes.unchanged == 1


@pytest.mark.parametrize("batch_days", [None, 1])
def test_dataspace_reprocessed_product_is_downloaded_again_and_reported_as_updated(tmp_path, monkeypatch, batch_days):
    config = _cfg(tmp_path, dataspace=DATASPACE)
    _stub_dataspace(monkeypatch, [_product("A")])
    Fetcher(_request(), config=config, batch_days=batch_days).download()
    _stub_dataspace(monkeypatch, [_product("A", updated="2026-12-01T08:00:00Z")])

    result = Fetcher(_request(), config=config, batch_days=batch_days).download()

    assert [item.status for item in result.results] == [SourceStatus.DOWNLOADED]
    assert [change.key for change in result.changes.updated] == ["A"]
    again = Fetcher(_request(), config=config, batch_days=batch_days).download()
    assert [item.status for item in again.results] == [SourceStatus.REUSED]
    assert again.changes.updated == ()


@pytest.mark.parametrize("batch_days", [None, 1])
def test_dataspace_failed_re_download_leaves_no_outdated_product(tmp_path, monkeypatch, batch_days):
    config = _cfg(tmp_path, dataspace=DATASPACE)
    _stub_dataspace(monkeypatch, [_product("A")])
    first = Fetcher(_request(), config=config, batch_days=batch_days).download()
    reprocessed = [_product("A", updated="2026-12-01T08:00:00Z")]
    _stub_dataspace(monkeypatch, reprocessed)

    def broken(url, token, path):
        raise OSError("connection reset")

    monkeypatch.setattr(copernicus_dataspace, "_download", broken)
    failed = Fetcher(_request(), config=config, batch_days=batch_days).download()
    assert failed.summary.downloaded == failed.summary.reused == 0
    assert not first.files[0].exists()

    _stub_dataspace(monkeypatch, reprocessed)
    third = Fetcher(_request(), config=config, batch_days=batch_days).download()
    assert [item.status for item in third.results] == [SourceStatus.DOWNLOADED]


def test_dataspace_no_products_is_a_warning(tmp_path, monkeypatch):
    _stub_dataspace(monkeypatch, [])
    result = Fetcher(_request(), config=_cfg(tmp_path, dataspace=DATASPACE)).download()

    assert result.summary.skipped == 1
    assert "no products" in result.results[0].message


def test_dataspace_without_collection_is_skipped(tmp_path):
    cfg = _cfg(tmp_path, dataspace={"kind": "copernicus_dataspace", "enabled": True, "path": "dataspace"})
    result = Fetcher(_request(), config=cfg).download()

    assert result.summary.skipped == 1
    assert "no collection configured" in result.results[0].message


def test_dataspace_login_failure_is_a_warning(tmp_path, monkeypatch):
    monkeypatch.setattr(copernicus_dataspace, "_credentials", lambda: ("user", "pass"))

    def _raise(username, password):
        raise RuntimeError("bad credentials")

    monkeypatch.setattr(copernicus_dataspace, "_login", _raise)
    result = Fetcher(_request(), config=_cfg(tmp_path, dataspace=DATASPACE)).download()

    assert result.summary.skipped == 1
    assert "login failed" in result.results[0].message


class _FakeStreamResponse:
    def __init__(self, chunks):
        self._chunks = chunks

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        yield from self._chunks

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False


def test_dataspace_download_writes_final_path_only(tmp_path, monkeypatch):
    monkeypatch.setattr(copernicus_dataspace.requests, "get", lambda *a, **k: _FakeStreamResponse([b"product-bytes"]))
    path = tmp_path / "product.zip"

    copernicus_dataspace._download("https://x/prod", "token", path)

    assert path.read_bytes() == b"product-bytes"
    assert not (tmp_path / "product.zip.part").exists()


def test_dataspace_download_failure_leaves_no_partial_file(tmp_path, monkeypatch):
    def _broken_iter_content(chunk_size):
        yield b"partial-bytes"
        raise requests.exceptions.ConnectionError("dropped")

    response = _FakeStreamResponse([])
    response.iter_content = _broken_iter_content
    monkeypatch.setattr(copernicus_dataspace.requests, "get", lambda *a, **k: response)
    path = tmp_path / "product.zip"

    with pytest.raises(requests.exceptions.ConnectionError):
        copernicus_dataspace._download("https://x/prod", "token", path)

    assert not path.exists()
    assert not (tmp_path / "product.zip.part").exists()


def test_dataspace_search_failure_is_a_warning(tmp_path, monkeypatch):
    # A malformed JSON body isn't a requests.exceptions.RequestException, but it
    # must still degrade to a SKIPPED result rather than aborting the whole run.
    monkeypatch.setattr(copernicus_dataspace, "_credentials", lambda: ("user", "pass"))
    monkeypatch.setattr(copernicus_dataspace, "_login", lambda username, password: "token")

    def _raise(token, params):
        raise json.JSONDecodeError("bad json", "", 0)

    monkeypatch.setattr(copernicus_dataspace, "_search", _raise)
    result = Fetcher(_request(), config=_cfg(tmp_path, dataspace=DATASPACE)).download()

    assert result.summary.skipped == 1
    assert "bad json" in result.results[0].message


def test_dataspace_plan_reports_search_without_network(tmp_path):
    result = Fetcher(_request(), config=_cfg(tmp_path, dataspace=DATASPACE)).plan()

    assert result.summary.planned == 1
    assert result.results[0].details["request"]["collections"] == "sentinel-1-grd"


def test_dataspace_search_sorts_by_datetime_then_id(tmp_path):
    # Products of one pass share a datetime; sorting by datetime alone made the
    # catalogue's token paging repeat some products and silently drop others.
    result = Fetcher(_request(), config=_cfg(tmp_path, dataspace=DATASPACE)).plan()

    assert result.results[0].details["request"]["sortby"] == "datetime,id"


def _next_link(href, method="GET"):
    return {"links": [{"rel": "next", "method": method, "href": href}]}


def test_dataspace_next_page_token_is_read_literally():
    # The server leaves the href unencoded, so `+` is a literal plus, not a space.
    catalogue = _next_link("https://x/search?datetime=2024-01-01T00:00:00+00:00&token=next:a+1%2F2")

    assert copernicus_dataspace._next_page_token(catalogue) == "next:a+1/2"


def test_dataspace_last_page_has_no_next_token():
    assert copernicus_dataspace._next_page_token({"links": [{"rel": "self", "href": "https://x"}]}) is None


def test_dataspace_next_link_without_token_is_rejected():
    with pytest.raises(ValueError, match="no paging token"):
        copernicus_dataspace._next_page_token(_next_link("https://x/search?page=2"))


def test_dataspace_non_get_next_link_is_rejected():
    with pytest.raises(ValueError, match="unsupported method"):
        copernicus_dataspace._next_page_token(_next_link("https://x/search?token=a", method="POST"))


def test_dataspace_repeated_page_token_is_rejected(monkeypatch):
    feature = {"id": "S1A", "assets": {}}
    monkeypatch.setattr(
        copernicus_dataspace, "_search", lambda token, params: {"features": [feature]} | _next_link("https://x?token=a")
    )

    with pytest.raises(ValueError, match="repeated"):
        copernicus_dataspace._search_pages("token", {"limit": 1}, cap=10)


def _stub_events(monkeypatch, events):
    """Stub the GFW and SkyTruth queries and writers; `events` is read at each run."""
    monkeypatch.setattr(gfw, "_fetch_events", lambda source, region, start, end, on_page=None: list(events))
    monkeypatch.setattr(gfw, "_write_parquet", lambda rows, path, source: path.write_text(json.dumps(rows)))
    monkeypatch.setattr(skytruth, "_fetch_pages", lambda url, parameters: (list(events), url))
    monkeypatch.setattr(skytruth, "_write_parquet", lambda rows, path, url: path.write_text(json.dumps(rows)))


@pytest.mark.parametrize(
    ("name", "source"),
    [
        ("gfw", GFW),
        (
            "skytruth_slicks",
            SKYTRUTH | {"filename_pattern": "skytruth_{start:%Y%m%d}_{end:%Y%m%d}_{bbox_hash}.parquet"},
        ),
    ],
)
def test_event_file_renamed_by_a_later_end_is_updated_not_added(tmp_path, monkeypatch, name, source):
    # A watch polls into one directory with an end of "now": the file name changes every day.
    config = get_config(
        overrides={
            "source_catalogs": [],
            "output": {"root": str(tmp_path), "request_pattern": "watch"},
            "sources": {name: source},
        }
    )
    events = [{"id": 1}]
    _stub_events(monkeypatch, events)
    first = Fetcher(_request(start="2024-01-30", end="2024-01-30"), config=config).download()
    events.append({"id": 2})

    second = Fetcher(_request(start="2024-01-30", end="2024-01-31"), config=config).download()

    assert second.files[0] != first.files[0]
    assert [change.key for change in second.changes.updated] == [first.changes.added[0].key]
    assert second.changes.added == second.changes.removed == ()
