"""Offline tests for collection orchestration and the manifest.

These exercise the generic engine through a registered fake adapter, so they do
not depend on any concrete provider (those arrive in phase 3).
"""

import json
from contextlib import contextmanager
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from collekt import Fetcher
from collekt.core import manifest as manifest_module
from collekt.core.config import get_config
from collekt.core.naming import selection_hash
from collekt.core.request import Region, Request
from collekt.sources.base import (
    SourceAdapter,
    SourceResult,
    SourceStatus,
    null_progress,
    register_adapter,
)

MANIFEST_SCHEMA = (
    Path(__file__).resolve().parents[3] / "src" / "collekt" / "resources" / "schema" / "manifest.schema.json"
)

FAKE_KIND = "fake"


def _fake_path(source, request_dir: Path) -> Path:
    return request_dir / source.path / f"{source.name}.dat"


def _fake_fetch(request, source, config, request_dir, *, progress=null_progress):
    if source.raw.get("fail"):
        return [
            SourceResult(
                source=source.name,
                status=SourceStatus.SKIPPED,
                dataset_id=source.dataset_id or source.name,
                variables=source.variables,
                message="not available",
            )
        ]
    path = _fake_path(source, request_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and config.cache.reuse_existing and not config.cache.overwrite:
        status = SourceStatus.REUSED
    else:
        progress(source.name, "downloading")
        path.write_text("data", encoding="utf-8")
        status = SourceStatus.DOWNLOADED
    return [
        SourceResult(
            source=source.name,
            status=status,
            path=path,
            dataset_id=source.dataset_id or source.name,
            variables=source.variables,
            format="grib2",
            details={"temporal": {"actual_sampling": source.temporal_sampling}},
        )
    ]


def _fake_plan(request, source, config, request_dir):
    return [
        SourceResult(
            source=source.name,
            status=SourceStatus.PLANNED,
            path=_fake_path(source, request_dir),
            dataset_id=source.dataset_id or source.name,
            variables=source.variables,
            format="grib2",
            details={
                "availability": {"status": "not_checked", "method": "not_checked", "reason": None, "coverage": None}
            },
        )
    ]


register_adapter(SourceAdapter(kind=FAKE_KIND, fetch=_fake_fetch, plan=_fake_plan))


def _config(tmp_path, **source_override):
    source = {"kind": FAKE_KIND, "enabled": True, "path": "fake", "filename_pattern": "{source}.dat"}
    source.update(source_override)
    return get_config(overrides={"source_catalogs": [], "output": {"root": str(tmp_path)}, "sources": {"s": source}})


def _request():
    return Request(region=Region.from_bbox((-6, 20, 35, 45)), start="2026-06-25")


def test_download_writes_manifest_with_relative_paths(tmp_path):
    result = Fetcher(_request(), config=_config(tmp_path)).download()

    assert result.summary.downloaded == 1
    assert result.summary.skipped == 0
    manifest = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    assert set(manifest) == {
        "manifest_schema_version",
        "generated_at",
        "changes",
        "request",
        "summary",
        "sources",
        "files",
        "planned",
        "warnings",
        "failures",
    }
    assert manifest["manifest_schema_version"] == "0.1"
    assert "sampling" not in manifest["request"]
    assert "preset" not in manifest["request"]
    assert manifest["files"][0]["status"] == "downloaded"
    assert not Path(manifest["files"][0]["path"]).is_absolute()
    assert manifest["files"][0]["inspection"]["size_bytes"] > 0
    assert manifest["files"][0]["key"] == manifest["files"][0]["path"]
    assert manifest["files"][0]["revision"].startswith("sha256:")


def test_rerun_with_cache_reports_nothing_new(tmp_path):
    first = Fetcher(_request(), config=_config(tmp_path)).download()
    second = Fetcher(_request(), config=_config(tmp_path)).download()

    assert [item.source for item in first.changes.added] == ["s"]
    assert first.changes.previous_run is None
    assert second.changes.added == second.changes.updated == second.changes.removed == ()
    assert second.changes.unchanged == 1
    assert second.changes.previous_run is not None


def test_rerun_without_cache_compares_with_the_deleted_manifest(tmp_path):
    Fetcher(_request(), config=_config(tmp_path)).download()

    same = Fetcher(_request(), config=_config(tmp_path)).download(use_cache=False)

    assert same.summary.downloaded == 1
    assert same.changes.added == ()
    assert same.changes.unchanged == 1


def test_rerun_reports_changed_content_as_updated(tmp_path, monkeypatch):
    Fetcher(_request(), config=_config(tmp_path)).download()
    monkeypatch.setattr(Path, "write_text", _write_newer)

    result = Fetcher(_request(), config=_config(tmp_path)).download(use_cache=False)

    assert [item.key for item in result.changes.updated] == ["fake/s.dat"]


def test_failed_source_is_not_reported_as_removed(tmp_path):
    Fetcher(_request(), config=_config(tmp_path)).download()

    result = Fetcher(_request(), config=_config(tmp_path, fail=True)).download()

    assert result.changes.removed == ()


_write_text = Path.write_text


def _write_newer(path, text, *args, **kwargs):
    return _write_text(path, "newer" if text == "data" else text, *args, **kwargs)


def test_dry_run_plans_without_downloading(tmp_path):
    result = Fetcher(_request(), config=_config(tmp_path)).plan()

    assert result.summary.planned == 1
    assert result.summary.downloaded == 0
    assert result.results[0].status == SourceStatus.PLANNED
    assert not result.output_dir.exists()


def test_selected_source_runs_from_config_selection(tmp_path):
    result = Fetcher(_request(), config=_config(tmp_path)).download()

    assert result.summary.downloaded == 1


def test_source_with_available_variables_requires_a_selection(tmp_path):
    cfg = _config(tmp_path, available_variables=["uo", "vo"])
    with pytest.raises(ValueError, match="requires a variable selection"):
        Fetcher(_request(), config=cfg).download()
    # Selecting a subset of available_variables clears the error.
    ok = _config(tmp_path, available_variables=["uo", "vo"], variables=["uo"])
    assert Fetcher(_request(), config=ok).download().summary.downloaded == 1


def test_depth_source_requires_a_depth_selection(tmp_path):
    cfg = _config(tmp_path, available_variables=["uo"], variables=["uo"], has_depth=True)
    with pytest.raises(ValueError, match="has a depth dimension"):
        Fetcher(_request(), config=cfg).download()
    ok = _config(tmp_path, available_variables=["uo"], variables=["uo"], has_depth=True, depth=[0.0, 1.0])
    assert Fetcher(_request(), config=ok).download().summary.downloaded == 1


def test_cache_reuse_on_second_download(tmp_path):
    cfg = _config(tmp_path)
    first = Fetcher(_request(), config=cfg).download()
    second = Fetcher(_request(), config=cfg).download()

    assert first.summary.downloaded == 1
    assert second.summary.reused == 1


def test_use_cache_false_deletes_and_redownloads(tmp_path):
    cfg = _config(tmp_path)
    first = Fetcher(_request(), config=cfg).download()
    stale = first.output_dir / "stale.txt"
    stale.write_text("old", encoding="utf-8")

    second = Fetcher(_request(), config=cfg).download(use_cache=False)

    assert second.summary.downloaded == 1
    assert second.summary.reused == 0
    assert not stale.exists()


def test_unknown_source_kind_is_skipped(tmp_path):
    cfg = get_config(
        overrides={
            "source_catalogs": [],
            "output": {"root": str(tmp_path)},
            "sources": {"s": {"kind": "nope", "enabled": True}},
        }
    )
    result = Fetcher(_request(), config=cfg).download()

    assert result.summary.skipped == 1
    assert "unknown source kind" in result.results[0].message


def test_strict_mode_raises_on_warning(tmp_path):
    cfg = _config(tmp_path, fail=True)
    result = Fetcher(_request(), config=cfg).download()
    assert result.summary.skipped == 1

    with pytest.raises(RuntimeError, match="collection completed with warnings"):
        Fetcher(_request(), config=cfg, strict=True).download()


def test_shipped_manifest_schema_is_valid_draft_2020_12():
    schema = json.loads(MANIFEST_SCHEMA.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)


def test_fetcher_exports_directory_and_zip(tmp_path):
    import zipfile

    fetcher = Fetcher(_request(), config=_config(tmp_path / "stage"))
    result = fetcher.download()
    directory = fetcher.export_directory(tmp_path / "exported")
    archive = fetcher.export_zip(tmp_path / "exported.zip")

    assert (directory / result.manifest_path.name).exists()
    with zipfile.ZipFile(archive) as zip_file:
        names = set(zip_file.namelist())
    assert "manifest.json" in names
    assert any(name.endswith(".dat") for name in names)
    assert any(name.endswith(".dat.json") for name in names)


def test_download_writes_file_metadata_next_to_each_file(tmp_path):
    result = Fetcher(_request(), config=_config(tmp_path, variables=["v", "u"])).download()

    metadata = json.loads(Path(f"{result.files[0]}.json").read_text(encoding="utf-8"))
    assert metadata["file_metadata_schema_version"] == "0.1"
    assert metadata["kind"] == FAKE_KIND
    assert metadata["selection"] == {"variables": ["u", "v"]}
    assert metadata["selection_hash"] == selection_hash({"variables": ["u", "v"]})
    assert metadata["request"]["start"].startswith("2026-06-25")
    assert metadata["file"]["path"] == result.files[0].name
    assert metadata["file"]["status"] == "downloaded"
    assert metadata["created"] is not None
    assert metadata["reconstructed"] is False
    assert metadata["user"] is None and metadata["host"] is None
    assert "collekt_version" in metadata


def test_reused_file_keeps_the_metadata_of_its_download(tmp_path):
    first = Fetcher(_request(), config=_config(tmp_path)).download()
    written = Path(f"{first.files[0]}.json").read_text(encoding="utf-8")

    second = Fetcher(_request(), config=_config(tmp_path)).download()

    assert second.summary.reused == 1
    assert Path(f"{second.files[0]}.json").read_text(encoding="utf-8") == written


def _config_with_output(tmp_path, **output):
    source = {"kind": FAKE_KIND, "enabled": True, "path": "fake", "filename_pattern": "{source}.dat"}
    return get_config(
        overrides={"source_catalogs": [], "output": {"root": str(tmp_path), **output}, "sources": {"s": source}}
    )


def test_file_metadata_can_be_disabled(tmp_path):
    result = Fetcher(_request(), config=_config_with_output(tmp_path, file_metadata=False)).download()

    assert result.summary.downloaded == 1
    assert not Path(f"{result.files[0]}.json").exists()


def test_file_metadata_records_user_and_host_only_when_enabled(tmp_path):
    result = Fetcher(_request(), config=_config_with_output(tmp_path, file_metadata_identity=True)).download()

    metadata = json.loads(Path(f"{result.files[0]}.json").read_text(encoding="utf-8"))
    assert metadata["host"]
    assert "user" in metadata


def test_reused_file_without_metadata_gets_a_reconstructed_record(tmp_path):
    Fetcher(_request(), config=_config_with_output(tmp_path, file_metadata=False)).download()

    result = Fetcher(_request(), config=_config_with_output(tmp_path, file_metadata_identity=True)).download()

    assert result.summary.reused == 1
    metadata = json.loads(Path(f"{result.files[0]}.json").read_text(encoding="utf-8"))
    assert metadata["reconstructed"] is True
    assert metadata["created"] is None and metadata["user"] is None and metadata["host"] is None
    assert metadata["file"]["status"] == "reused"


def test_failed_file_metadata_write_warns_and_keeps_the_manifest(tmp_path, monkeypatch):
    real_staged_output = manifest_module.staged_output

    @contextmanager
    def disk_full(path):
        if path.name == "manifest.json":
            with real_staged_output(path) as staged:
                yield staged
            return
        raise OSError("No space left on device")
        yield path

    monkeypatch.setattr("collekt.core.manifest.staged_output", disk_full)

    with pytest.warns(UserWarning, match="could not write file metadata"):
        result = Fetcher(_request(), config=_config(tmp_path)).download()

    assert result.summary.downloaded == 1
    assert result.manifest_path.is_file()
    assert not Path(f"{result.files[0]}.json").exists()
