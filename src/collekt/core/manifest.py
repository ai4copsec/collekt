"""Manifest building and post-fetch file inspection.

The manifest is collekt's machine-readable provenance record for a collection
run. It stays intentionally flexible during alpha; a permissive draft schema is
shipped at ``collekt/resources/schema/manifest.schema.json`` for reference but is
not enforced.
"""

from __future__ import annotations

import getpass
import json
import socket
import warnings
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from collekt.core.availability import static_coverage
from collekt.core.changes import KEPT, diff_outputs, output_key, relative_path
from collekt.core.config import Config, SourceConfig
from collekt.core.naming import selection_hash
from collekt.core.reporting import Summary
from collekt.sources.base import SourceResult, SourceStatus, source_selection
from collekt.sources.batching.common import staged_output
from collekt.version import __version__

MANIFEST_SCHEMA_VERSION = "0.1"
FILE_METADATA_SCHEMA_VERSION = "0.1"


def inspect_path(path: Path, file_format: str) -> dict[str, Any]:
    """Describe a downloaded file for the manifest.

    Records the file size, and for NetCDF/Parquet the variables/columns and
    dimensions/row count. Missing optional readers degrade to a size-only record
    rather than failing the run.
    """
    if not path.exists():
        return {"status": "missing"}
    inspection: dict[str, Any] = {"status": "ok", "size_bytes": path.stat().st_size}
    fmt = file_format.lower()
    if fmt == "netcdf":
        return _inspect_netcdf(path, inspection)
    if fmt == "parquet":
        return _inspect_parquet(path, inspection)
    return inspection


def _inspect_netcdf(path: Path, inspection: dict[str, Any]) -> dict[str, Any]:
    try:
        import xarray as xr
    except ImportError:
        inspection["status"] = "unavailable"
        inspection["message"] = "xarray is not installed"
        return inspection
    try:
        with xr.open_dataset(path) as ds:
            inspection["data_variables"] = sorted(str(name) for name in ds.data_vars)
            inspection["sizes"] = {str(name): int(size) for name, size in ds.sizes.items()}
            inspection["coordinates"] = sorted(str(name) for name in ds.coords)
    except Exception as exc:  # noqa: BLE001 - corrupted/provider files should be recorded, not fatal
        inspection["status"] = "failed"
        inspection["message"] = str(exc)
    return inspection


def _inspect_parquet(path: Path, inspection: dict[str, Any]) -> dict[str, Any]:
    try:
        import pyarrow.parquet as pq
    except ImportError:
        return inspection
    try:
        metadata = pq.read_metadata(str(path))
        inspection["num_rows"] = int(metadata.num_rows)
        inspection["columns"] = list(metadata.schema.names)
    except Exception as exc:  # noqa: BLE001 - corrupted/provider files should be recorded, not fatal
        inspection["status"] = "failed"
        inspection["message"] = str(exc)
    return inspection


def with_inspection(results: tuple[SourceResult, ...]) -> tuple[SourceResult, ...]:
    """Attach inspection metadata to downloaded/reused results."""
    inspected = []
    for result in results:
        if result.path is not None and result.status in {SourceStatus.DOWNLOADED, SourceStatus.REUSED}:
            inspected.append(replace(result, inspection=inspect_path(result.path, result.format)))
        else:
            inspected.append(result)
    return tuple(inspected)


def utc_timestamp(value: datetime | None = None) -> str:
    """Return `value` (default: now) as an ISO 8601 UTC timestamp ending in `Z`."""
    return (value or datetime.now(UTC)).astimezone(UTC).isoformat().replace("+00:00", "Z")


def _result_to_manifest(result: SourceResult, request_dir: Path) -> dict[str, Any]:
    return {
        "source": result.source,
        "dataset_id": result.dataset_id,
        "path": relative_path(result.path, request_dir),
        "key": output_key(result, request_dir),
        "revision": result.revision,
        "status": result.status.value,
        "format": result.format,
        "variables": list(result.variables),
        "day": result.day,
        "message": result.message,
        "details": result.details,
        "inspection": result.inspection,
    }


def _source_to_manifest(source: SourceConfig) -> dict[str, Any]:
    coverage = static_coverage(source)
    return {
        "kind": source.kind,
        "enabled": source.enabled,
        "variables": list(source.variables),
        "available_variables": list(source.available_variables),
        "temporal_sampling": source.temporal_sampling,
        "coverage": coverage.as_dict() if coverage else None,
    }


def build_manifest(
    *,
    request,
    config: Config,
    request_dir: Path,
    results: tuple[SourceResult, ...],
    summary: Summary,
    previous: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build the manifest mapping for a collection run.

    `changes` compares the kept outputs with `previous`, the manifest an earlier
    run of the same request wrote (see `collekt.core.changes.diff_outputs`).
    """
    files = [_result_to_manifest(result, request_dir) for result in results if result.status in KEPT]
    incomplete = {result.source for result in results if result.is_warning}
    return {
        "manifest_schema_version": MANIFEST_SCHEMA_VERSION,
        "generated_at": utc_timestamp(),
        "request": request.as_dict(),
        "summary": summary.as_dict(),
        "changes": diff_outputs(previous, files, incomplete).as_dict(),
        "sources": {name: _source_to_manifest(source) for name, source in config.sources.items()},
        "files": files,
        "planned": [
            _result_to_manifest(result, request_dir) for result in results if result.status == SourceStatus.PLANNED
        ],
        "warnings": [
            _result_to_manifest(result, request_dir) for result in results if result.status == SourceStatus.SKIPPED
        ],
        "failures": [
            _result_to_manifest(result, request_dir) for result in results if result.status == SourceStatus.FAILED
        ],
    }


def write_manifest(
    *,
    request,
    config: Config,
    request_dir: Path,
    manifest_path: Path,
    results: tuple[SourceResult, ...],
    summary: Summary,
    previous: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Write the manifest for a collection run to ``manifest_path`` and return it.

    The manifest is staged and published whole, so the next run never compares
    against a truncated one.
    """
    manifest = build_manifest(
        request=request,
        config=config,
        request_dir=request_dir,
        results=results,
        summary=summary,
        previous=previous,
    )
    with staged_output(manifest_path) as staged:
        staged.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return manifest


def _user() -> str | None:
    """Return the login name running collekt, or `None` when it cannot be determined."""
    try:
        return getpass.getuser()
    except (OSError, KeyError):
        return None


def build_file_metadata(*, request, config: Config, request_dir: Path, result: SourceResult) -> dict[str, Any]:
    """Build the metadata recorded next to one output file.

    It records which selection and request the file was built for, so a file
    can be traced without the manifest. A downloaded file's record also says
    when it was downloaded (`created`) and, with `output.file_metadata_identity`,
    by whom and where (`user`, `host`). A reused file without a record (cached
    before records existed, or while they were turned off) gets one marked
    `reconstructed`: its selection and request are known, but not when or by
    whom it was downloaded, so those fields are `None`.

    Args:
        request: The collection request.
        config: Configuration the file was collected with.
        request_dir: The request directory, so the entry's `key` matches the
            manifest's.
        result: The file's result; its `path` must be set.

    Returns:
        A JSON-serializable mapping.
    """
    source = config.sources.get(result.source)
    selection = source_selection(source) if source is not None else {}
    downloaded = result.status == SourceStatus.DOWNLOADED
    identity = downloaded and config.output.file_metadata_identity
    return {
        "file_metadata_schema_version": FILE_METADATA_SCHEMA_VERSION,
        "collekt_version": __version__,
        "created": utc_timestamp() if downloaded else None,
        "reconstructed": not downloaded,
        "user": _user() if identity else None,
        "host": socket.gethostname() if identity else None,
        "kind": source.kind if source is not None else None,
        "selection": selection,
        "selection_hash": selection_hash(selection),
        "request": request.as_dict(),
        "file": _result_to_manifest(result, result.path.parent) | {"key": output_key(result, request_dir)},
    }


def write_file_metadata(*, request, config: Config, request_dir: Path, results: tuple[SourceResult, ...]) -> None:
    """Write ``<file>.json`` next to every file this run downloaded or reused.

    A reused file keeps the metadata of the run that downloaded it; one that has
    none gets a reconstructed record (see `build_file_metadata`). Each file is
    staged and published whole, so an interrupted write never leaves a truncated
    record. The metadata is only a record: a file that cannot be written (disk
    full, read-only directory, ...) is reported as a warning instead of failing
    a run whose downloads succeeded.

    Args:
        request: The collection request.
        config: Configuration the files were collected with.
        request_dir: The request directory the manifest describes.
        results: All results of the run.
    """
    for result in results:
        if result.status not in {SourceStatus.DOWNLOADED, SourceStatus.REUSED} or result.path is None:
            continue
        path = result.path.with_name(result.path.name + ".json")
        if result.status == SourceStatus.REUSED and path.exists():
            continue
        metadata = build_file_metadata(request=request, config=config, request_dir=request_dir, result=result)
        try:
            with staged_output(path) as staged:
                staged.write_text(json.dumps(metadata, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
        except OSError as exc:
            warnings.warn(f"could not write file metadata {path}: {exc}", stacklevel=2)
