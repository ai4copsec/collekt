"""Tests for the collekt command-line interface."""

import logging

import pytest

from collekt.cli.main import build_parser, run
from collekt.core.config import get_config
from collekt.core.datasets import DatasetConfig
from collekt.sources.base import (
    SourceAdapter,
    SourceResult,
    SourceStatus,
    null_progress,
    register_adapter,
)

CLI_KIND = "clitest"


def _fetch(request, source, config, request_dir, *, progress=null_progress):
    if source.raw.get("fail"):
        return [SourceResult(source=source.name, status=SourceStatus.SKIPPED, message="boom")]
    out_dir = request_dir / source.path
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{source.name}.dat"
    path.write_text("data", encoding="utf-8")
    return [SourceResult(source=source.name, status=SourceStatus.DOWNLOADED, path=path, format="grib2")]


def _plan(request, source, config, request_dir):
    return [
        SourceResult(
            source=source.name,
            status=SourceStatus.PLANNED,
            format="grib2",
            details={"availability": {"status": "not_checked", "method": "not_checked"}},
        )
    ]


register_adapter(SourceAdapter(kind=CLI_KIND, fetch=_fetch, plan=_plan))


def _config(tmp_path, *, sources=("demo",), fail=False):
    raw_sources = {}
    for name in sources:
        source = {
            "kind": CLI_KIND,
            "path": name,
            "filename_pattern": "{source}.dat",
        }
        if fail:
            source["fail"] = True
        raw_sources[name] = source
    return get_config(
        overrides={"source_catalogs": [], "output": {"root": str(tmp_path / "out")}, "sources": raw_sources}
    )


def _dataset_config_file(tmp_path):
    path = tmp_path / "datasets.yaml"
    path.write_text("datasets: []\n", encoding="utf-8")
    return path


def _fetch_argv(config_file, out, *extra):
    return [
        "fetch",
        "--bbox",
        "0",
        "20",
        "35",
        "45",
        "--dataset-config",
        str(config_file),
        "--output-dir",
        str(out),
        *extra,
    ]


def _patch_dataset_config(monkeypatch, config):
    monkeypatch.setattr(DatasetConfig, "from_yaml", staticmethod(lambda path: config))


def test_build_parser_requires_a_command():
    with pytest.raises(SystemExit):
        build_parser().parse_args([])


def test_fetch_dry_run_prints_plan(tmp_path, capsys, monkeypatch):
    _patch_dataset_config(monkeypatch, _config(tmp_path))
    code = run(_fetch_argv(_dataset_config_file(tmp_path), tmp_path / "out", "--dry-run"))
    out = capsys.readouterr().out

    assert code == 0
    assert "dry-run plan" in out
    assert "demo" in out


def test_fetch_downloads_and_reports_summary(tmp_path, capsys, monkeypatch):
    _patch_dataset_config(monkeypatch, _config(tmp_path))
    out = tmp_path / "out"
    code = run(_fetch_argv(_dataset_config_file(tmp_path), out))

    assert code == 0
    assert "collekt collection complete" in capsys.readouterr().out
    assert list(out.rglob("demo.dat"))


def test_fetch_dataset_config_selects_sources(tmp_path, capsys, monkeypatch):
    _patch_dataset_config(monkeypatch, _config(tmp_path, sources=("demo",)))
    code = run(_fetch_argv(_dataset_config_file(tmp_path), tmp_path / "out", "--dry-run"))
    out = capsys.readouterr().out

    assert code == 0
    assert "demo" in out
    assert "other" not in out


def test_fetch_strict_failure_returns_error(tmp_path, caplog, monkeypatch):
    _patch_dataset_config(monkeypatch, _config(tmp_path, fail=True))
    with caplog.at_level(logging.ERROR):
        code = run(_fetch_argv(_dataset_config_file(tmp_path), tmp_path / "out", "--strict"))

    assert code == 1
    assert "collection completed with warnings" in caplog.text


def test_fetch_without_a_region_is_an_error(tmp_path, caplog, monkeypatch):
    _patch_dataset_config(monkeypatch, _config(tmp_path))
    with caplog.at_level(logging.ERROR):
        code = run(
            [
                "fetch",
                "--start",
                "2024-01-30",
                "--dataset-config",
                str(_dataset_config_file(tmp_path)),
                "--output-dir",
                str(tmp_path / "out"),
            ]
        )

    assert code == 1
    assert "provide a region" in caplog.text


def test_doctor_returns_zero_for_default_config(capsys):
    code = run(["doctor"])

    assert code == 0
    assert "collekt doctor" in capsys.readouterr().out


def test_config_show_prints_merged_configuration(capsys):
    code = run(["config", "show"])

    assert code == 0
    assert "manifest.json" in capsys.readouterr().out


def test_watch_create_poll_show_and_list(tmp_path, capsys, monkeypatch):
    from collekt.sources import copernicus_dataspace

    product = {"id": "A", "assets": {"Product": {"href": "https://x/A", "file:local_path": "A.SAFE.zip"}}}
    monkeypatch.setattr(copernicus_dataspace, "_credentials", lambda: ("user", "pass"))
    monkeypatch.setattr(copernicus_dataspace, "_login", lambda username, password: "token")
    monkeypatch.setattr(copernicus_dataspace, "_search", lambda token, params: {"features": [product]})
    monkeypatch.setattr(copernicus_dataspace, "_download", lambda url, token, path: path.write_text("product"))
    datasets = tmp_path / "datasets.yaml"
    datasets.write_text("datasets:\n  - provider: copernicus_dataspace\n    key: copernicus_s1_grd\n")
    out = str(tmp_path / "out")

    create = ["watch", "create", "--bbox", "4", "6", "58", "60", "--start", "2026-11-30", "--end", "now"]
    assert run([*create, "--dataset-config", str(datasets), "--output-dir", out, "--name", "spill"]) == 0
    assert run(["watch", "poll", "spill", "--output-dir", out]) == 0
    assert "1 added" in capsys.readouterr().out
    assert run(["watch", "show", "spill", "--output-dir", out]) == 0
    assert "A.SAFE.zip" in capsys.readouterr().out
    assert run(["watch", "list", "--output-dir", out]) == 0
    assert "spill" in capsys.readouterr().out
