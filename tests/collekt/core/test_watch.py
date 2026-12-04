"""Tests for `Watch`: a persisted request polled for newly available data."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from collekt import Change, Changes, CopernicusDataSpace, DatasetConfig, Region, Request, Watch
from collekt.core import request as request_module
from collekt.sources import copernicus_dataspace

REGION = Region.from_bbox((4.0, 6.0, 58.0, 60.0))
CONFIG = DatasetConfig(CopernicusDataSpace("copernicus_s1_grd"))


def _product(product_id, updated="2026-12-01T08:00:00Z"):
    return {
        "id": product_id,
        "properties": {"updated": updated},
        "assets": {"Product": {"href": f"https://x/{product_id}", "file:local_path": f"{product_id}.SAFE.zip"}},
    }


@pytest.fixture
def catalogue(monkeypatch):
    """Stub the Data Space catalogue; tests set `products` and read `downloads`."""
    state = {"products": [], "downloads": []}

    def download(url, token, path):
        state["downloads"].append(url)
        Path(path).write_text(url, encoding="utf-8")

    monkeypatch.setattr(copernicus_dataspace, "_credentials", lambda: ("user", "pass"))
    monkeypatch.setattr(copernicus_dataspace, "_login", lambda username, password: "token")
    monkeypatch.setattr(copernicus_dataspace, "_search", lambda token, params: {"features": state["products"]})
    monkeypatch.setattr(copernicus_dataspace, "_download", download)
    return state


def _set_clock(monkeypatch, now):
    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.combine(now.date(), now.timetz())

    monkeypatch.setattr(request_module, "datetime", _Clock)


def _watch(tmp_path, **kwargs):
    request = Request(region=REGION, start="2026-11-30", end="now")
    return Watch.create(request, CONFIG, tmp_path, **kwargs)


def test_same_request_gives_the_same_watch(tmp_path):
    assert _watch(tmp_path).handle == _watch(tmp_path).handle
    assert [watch.handle for watch in Watch.list(tmp_path)] == [_watch(tmp_path).handle]


def test_a_name_cannot_be_reused_for_a_different_request(tmp_path):
    _watch(tmp_path, name="spill")
    other = Request(region=Region.from_bbox((0.0, 1.0, 50.0, 51.0)), start="2026-11-30", end="now")

    with pytest.raises(ValueError, match="different request"):
        Watch.create(other, CONFIG, tmp_path, name="spill")


@pytest.mark.parametrize("name", ["../escape", "a/b", ""])
def test_a_name_must_be_a_plain_name(tmp_path, name):
    with pytest.raises(ValueError):
        _watch(tmp_path, name=name or "-")


def test_start_now_is_fixed_at_creation_and_end_now_stays_open(tmp_path, monkeypatch):
    _set_clock(monkeypatch, datetime(2026, 12, 1, 9, 30, tzinfo=UTC))
    watch = Watch.create(Request(region=REGION, start="now", end="now"), CONFIG, tmp_path, name="w")

    spec = json.loads((watch.directory / "watch.json").read_text())["spec"]
    assert spec["start"] == "2026-12-01T09:30:00Z"
    assert spec["end"] == "now"
    assert Watch.open("w", tmp_path).request.end == "now"


def test_polls_report_only_new_products_while_now_moves_on(tmp_path, monkeypatch, catalogue):
    watch = _watch(tmp_path, name="spill")
    catalogue["products"] = [_product("A")]
    _set_clock(monkeypatch, datetime(2026, 12, 1, 23, 0, tzinfo=UTC))
    first = watch.poll()

    catalogue["products"] = [_product("A"), _product("B")]
    _set_clock(monkeypatch, datetime(2026, 12, 2, 1, 0, tzinfo=UTC))
    second = watch.poll()

    assert [item.key for item in first.changes.added] == ["A"]
    assert [item.key for item in second.changes.added] == ["B"]
    assert second.changes.unchanged == 1
    assert first.output_dir == second.output_dir == watch.directory / "data"
    assert catalogue["downloads"] == ["https://x/A", "https://x/B"]
    assert [entry["end"] for entry in watch.history] == ["2026-12-01T23:00:00Z", "2026-12-02T01:00:00Z"]


def test_changes_since_merge_the_later_polls(tmp_path, catalogue):
    watch = _watch(tmp_path)
    catalogue["products"] = [_product("A")]
    watch.poll()
    first_run = watch.history[0]["run_at"]
    catalogue["products"] = [_product("A", updated="2026-12-02T00:00:00Z"), _product("B")]
    watch.poll()

    assert [item.key for item in watch.changes(since=first_run).added] == ["B"]
    assert [item.key for item in watch.changes(since=first_run).updated] == ["A"]
    merged = watch.changes()
    assert sorted(item.key for item in merged.added) == ["A", "B"]
    assert merged.updated == merged.removed == ()


def test_an_output_added_then_removed_drops_out(tmp_path):
    watch = _watch(tmp_path)
    item = {"source": "s", "key": "A", "path": "A"}
    history = [
        {"run_at": "2026-12-01T10:00:00Z", "changes": {"added": [item], "updated": [], "removed": []}},
        {"run_at": "2026-12-01T11:00:00Z", "changes": {"added": [], "updated": [], "removed": [item]}},
        {"run_at": "2026-12-01T12:00:00Z", "changes": {"added": [item], "updated": [], "removed": []}},
    ]
    (watch.directory / "history.json").write_text(json.dumps(history))

    change = Change.from_dict(item)
    assert watch.changes(since="2026-12-01T10:30:00Z") == Changes(
        updated=(change,), unchanged=None, previous_run="2026-12-01T10:00:00Z"
    )
    assert watch.changes() == Changes(added=(change,), unchanged=None)


def test_poll_without_cache_keeps_the_watch_and_its_history(tmp_path, catalogue):
    watch = _watch(tmp_path)
    catalogue["products"] = [_product("A")]
    watch.poll()

    again = watch.poll(use_cache=False)

    assert again.changes.added == ()
    assert again.changes.unchanged == 1
    assert (watch.directory / "watch.json").is_file()
    assert len(watch.history) == 2


def test_opening_an_unknown_watch_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="no watch"):
        Watch.open("missing", tmp_path)


@pytest.mark.parametrize("start", ["now", None])
@pytest.mark.parametrize("end", ["now", None])
@pytest.mark.parametrize("name", ["spill", None])
@pytest.mark.parametrize("later", [datetime(2026, 12, 1, 9, 45, tzinfo=UTC), datetime(2026, 12, 3, 7, 0, tzinfo=UTC)])
def test_creating_a_watch_with_relative_bounds_again_later_returns_it(tmp_path, monkeypatch, start, end, name, later):
    # start and end unset are the CLI defaults.
    _set_clock(monkeypatch, datetime(2026, 12, 1, 9, 30, tzinfo=UTC))
    first = Watch.create(Request(region=REGION, start=start, end=end), CONFIG, tmp_path, name=name)
    _set_clock(monkeypatch, later)

    again = Watch.create(Request(region=REGION, start=start, end=end), CONFIG, tmp_path, name=name)

    assert again.handle == first.handle
    assert (again.request.start, again.request.end) == (first.request.start, first.request.end)
    assert [watch.handle for watch in Watch.list(tmp_path)] == [first.handle]


@pytest.mark.parametrize("start", ["now", None])
def test_an_unset_end_is_the_end_of_the_creation_day(tmp_path, monkeypatch, start):
    _set_clock(monkeypatch, datetime(2026, 12, 1, 9, 30, tzinfo=UTC))

    request = Watch.create(Request(region=REGION, start=start), CONFIG, tmp_path).request

    assert request.end_datetime == datetime(2026, 12, 1, 23, 59, 59, 999999, tzinfo=UTC)
    assert request.start_datetime < request.end_datetime


def test_a_fixed_start_is_part_of_the_watched_request(tmp_path):
    _watch(tmp_path, name="spill")
    later = Request(region=REGION, start="2026-11-29", end="now")

    with pytest.raises(ValueError, match="different request"):
        Watch.create(later, CONFIG, tmp_path, name="spill")


def test_list_skips_an_unreadable_watch_with_a_warning(tmp_path):
    good = _watch(tmp_path, name="good")
    broken = tmp_path / "watches" / "broken"
    broken.mkdir()
    (broken / "watch.json").write_text("{not json")

    with pytest.warns(UserWarning, match="broken"):
        assert [watch.handle for watch in Watch.list(tmp_path)] == [good.handle]


def test_a_poll_fails_while_another_poll_of_the_watch_runs(tmp_path, catalogue):
    from filelock import FileLock

    watch = _watch(tmp_path)
    catalogue["products"] = [_product("A")]

    with FileLock(watch.directory / "poll.lock"), pytest.raises(RuntimeError, match="another poll"):
        watch.poll()

    assert watch.history == []
    watch.poll()
    assert len(watch.history) == 1


def test_poll_writes_file_metadata_matching_the_manifest(tmp_path, catalogue):
    watch = _watch(tmp_path)
    catalogue["products"] = [_product("A")]

    result = watch.poll()

    (entry,) = json.loads(result.manifest_path.read_text())["files"]
    metadata = json.loads(Path(f"{result.files[0]}.json").read_text())
    assert (
        (metadata["file"]["key"], metadata["file"]["revision"])
        == (entry["key"], entry["revision"])
        == (
            "A",
            "2026-12-01T08:00:00Z",
        )
    )
