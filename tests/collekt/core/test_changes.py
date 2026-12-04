"""Tests for detecting what a re-executed request added, updated, or removed."""

from pathlib import Path, PureWindowsPath

from collekt.core import changes
from collekt.core.changes import Change, Changes, checksum, diff_outputs, output_key, relative_path, with_revisions
from collekt.sources.base import SourceResult, SourceStatus


def _entry(key, revision, source="s"):
    return {"source": source, "key": key, "path": f"dir/{key}", "revision": revision, "status": "downloaded"}


def _manifest(*entries, generated_at="2026-11-30T12:00:00Z"):
    return {"generated_at": generated_at, "files": list(entries)}


def test_diff_reports_added_updated_and_unchanged():
    previous = _manifest(_entry("A", "r1"), _entry("B", "r1"))
    current = [_entry("A", "r1"), _entry("B", "r2"), _entry("C", "r1")]

    result = diff_outputs(previous, current, incomplete=set())

    assert result.previous_run == "2026-11-30T12:00:00Z"
    assert [item.key for item in result.added] == ["C"]
    assert [item.key for item in result.updated] == ["B"]
    assert result.removed == ()
    assert result.unchanged == 1


def test_diff_reports_removed_outputs_of_a_complete_source():
    previous = _manifest(_entry("A", "r1"), _entry("B", "r1"))

    result = diff_outputs(previous, [_entry("B", "r1")], incomplete=set())

    assert result.removed == (Change(source="s", key="A", path="dir/A"),)


def test_diff_does_not_report_removals_for_a_source_with_warnings():
    previous = _manifest(_entry("A", "r1"), _entry("B", "r1"))

    result = diff_outputs(previous, [_entry("B", "r1")], incomplete={"s"})

    assert result.removed == ()


def test_diff_does_not_report_removals_for_a_source_without_outputs():
    previous = _manifest(_entry("A", "r1", source="other"))

    result = diff_outputs(previous, [_entry("B", "r1")], incomplete=set())

    assert result.removed == ()


def test_first_run_reports_everything_as_added():
    result = diff_outputs(None, [_entry("A", "r1")], incomplete=set())

    assert result.previous_run is None
    assert [item.key for item in result.added] == ["A"]


def test_manifest_without_keys_falls_back_to_paths():
    previous = {"files": [{"source": "s", "path": "dir/A", "revision": "r1"}]}

    result = diff_outputs(previous, [_entry("dir/A", "r1")], incomplete=set())

    assert result.unchanged == 1


def test_key_prefers_the_adapter_item_id(tmp_path):
    path = tmp_path / "x" / "file.nc"
    plain = SourceResult(source="s", status=SourceStatus.DOWNLOADED, path=path)

    assert output_key(plain, tmp_path) == "x/file.nc"
    assert output_key(SourceResult(source="s", status=SourceStatus.DOWNLOADED, path=path, item_id="P1"), tmp_path) == (
        "P1"
    )


def test_directory_checksum_follows_listing_not_order(tmp_path):
    product = tmp_path / "scene.SAFE"
    (product / "measurement").mkdir(parents=True)
    (product / "manifest.safe").write_text("m")
    before = checksum(product)
    (product / "measurement" / "iw1.tiff").write_text("pixels")

    assert checksum(product) != before
    assert checksum(product).startswith("sha256:")


def test_reused_output_keeps_previous_revision_without_hashing(tmp_path, monkeypatch):
    path = tmp_path / "dir" / "A"
    path.parent.mkdir()
    path.write_text("data")
    previous = _manifest({"source": "s", "key": "dir/A", "path": "dir/A", "revision": "sha256:old"})
    monkeypatch.setattr(changes, "checksum", lambda path: (_ for _ in ()).throw(AssertionError("hashed")))

    (result,) = with_revisions((SourceResult(source="s", status=SourceStatus.REUSED, path=path),), tmp_path, previous)

    assert result.revision == "sha256:old"


def test_downloaded_output_is_hashed_unless_the_adapter_gives_a_revision(tmp_path):
    path = Path(tmp_path / "A")
    path.write_text("data")
    results = (
        SourceResult(source="s", status=SourceStatus.DOWNLOADED, path=path),
        SourceResult(source="s", status=SourceStatus.DOWNLOADED, path=path, revision="2026-11-30"),
    )

    hashed, given = with_revisions(results, tmp_path, None)

    assert hashed.revision == checksum(path)
    assert given.revision == "2026-11-30"


def test_relative_paths_use_forward_slashes_on_every_platform():
    root = PureWindowsPath("C:/collections/request")

    assert relative_path(root / "dataspace" / "B.SAFE.zip", root) == "dataspace/B.SAFE.zip"


def test_changes_round_trip_through_the_manifest_form():
    changes = diff_outputs(_manifest(_entry("A", "r1")), [_entry("A", "r2"), _entry("B", "r1")], incomplete=set())

    assert Changes.from_dict(changes.as_dict()) == changes
    assert changes.as_dict()["added"] == [{"source": "s", "key": "B", "path": "dir/B"}]
