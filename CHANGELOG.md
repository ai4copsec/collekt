# Changelog

All notable changes to collekt are documented here. Unreleased changes live
under `[main]`; `just bump` copies them under the new version.

## [main]

## [0.3.2] - 2026-12-16

### Added

- every output file gets a `<file>.json` companion recording its selection,
  request, collekt version, and when it was downloaded. The login and host name
  are only recorded with `output.file_metadata_identity: true`, since the file
  travels with exports. A reused file without one gets a record marked
  `reconstructed`. It is written after the manifest, and a failed write is only
  a warning. Set `output.file_metadata: false` to turn it off.
- detection of new data when a request is re-run: the manifest gives every kept
  output a `key` and a `revision` and records a `changes` block (`added`,
  `updated`, `removed`, `unchanged`, `previous_run`) against the previous
  manifest of the same request, also returned as `Result.changes` (a `Changes`
  of `Change` items) and shown in the CLI summary. Adapters can supply a better
  identity and version through the new `SourceResult.item_id` and
  `SourceResult.revision` fields: Copernicus Data Space uses the product id and
  catalogue `updated` time, and downloads a product again when that time
  changes; `ecmwf_open_data_latest` keys day files by day and selection, so a
  newer run counts as updated; GFW and SkyTruth key their file by region and
  selection, so a longer interval counts as the same output. The manifest also
  gains `generated_at` and is written atomically, and each `<file>.json` records
  the output's `key` and `revision`.
- `Watch` and `collekt watch create|poll|show|list`: a persisted request with a
  handle, polled into one fixed collection directory under
  `watches/<handle>/`. Each poll records its changes, and `Watch.changes(since=...)`
  merges them across polls. Polls of one watch are serialised by a lock file
  (new dependency: `filelock`).
- `Request` accepts `"now"` as `start` or `end`. A run resolves it once, so a
  watch with `end="now"` covers `[start; now]` at every poll and a watch with
  `start="now"` starts at its creation.
- ECMWF ECWAM waves from Open Data: catalog entries `ecmwf_ecwam_latest_0p25`
  (from 2026-05-12) and `ecmwf_ecwam_latest_0p1` (from 2026-10-21), read like
  `ecmwf_ifs_latest_*` (freshest run per 3-hourly time step) from the `wave`
  stream: `swh`, `mwd`, `pp1d`, `mwp`, `mp2`. No Stokes drift.
- NOAA GFS-Wave (WAVEWATCH III) waves: new source kind `gfs_wave_latest`, new
  `GFSWaveLatest` selection, and a `gfs_wave` catalog with
  `gfs_wave_latest_0p16` (15S to 52.5N) and `gfs_wave_latest_0p25` (global). Each
  3-hourly time step is read from the freshest run, one piece per run and lead
  time, downloaded from the NOMADS GRIB filter cropped to the padded region
  (last ~10 days). Variables: `swh`, `perpw`, `dirpw`, wind sea `shww`, `mpww`,
  `wvdir`, and swell partitions 1-3 as separate variables (`shts_1` ...,
  `mpts_1` ..., `swdir_1` ...). No Stokes drift. The freshest-run logic of
  `ecmwf_open_data_latest` moved to `collekt.sources.latest_runs`, shared by both.
- ERA5 waves: catalog entry `era5_waves` (CDS, `era5` kind, hourly from 1940 to
  about five days ago) with significant wave height, peak and mean period, mean
  direction and the Stokes drift (`u_component_stokes_drift`,
  `v_component_stokes_drift`, written as `ust`/`vst`). Kept apart from
  `era5_reanalysis` because the CDS serves waves on a 0.5 degree grid.

### Changed

- `ecmwf_open_data_latest` and `gfs_wave_latest`: a time beyond the newest
  run's last lead time is read from the newest earlier run that reaches it,
  instead of having no value. With IFS, the 06/18 UTC runs stop at 144 h, so
  forecast days 6 to 14 now come from the newest 00/12 UTC run (6-hourly past
  144 h). `ecmwf_ifs_latest_*` and `ecmwf_ecwam_latest_*` now cover up to
  `now+14d` instead of `now+5d`.
- `eodyn_osmose_currents`: the catalog coverage now ends `now` instead of
  `now-1d`, since ODA publishes OSmose every 3 hours. Downloads already followed
  ODA's live coverage; this only affects tools that read the catalog coverage.

### Fixed

- **Breaking:** changing a dataset's selection (`variables` or any provider setting its
  adapter reads, e.g. CMEMS `depth`, GFS `resolution`, ECMWF `resol`, GFW
  `max_events`, Geonorge `type_names`, `pad_deg`) no longer reuses a file cached
  for the previous selection (#27), nor do ECMWF Latest's shared pieces. Only
  settings that cannot change a file's contents (download mirrors, GFW's page
  size `limit`) are left out; an adapter lists them in the new
  `SourceAdapter.neutral_raw_keys`. Values are normalised before hashing
  (`pad_deg: 1` and `1.0`, GFW `max_events: 0` and no cap give one hash).
  Output names gain a `{selection_hash}`
  placeholder, part of the default `filename_pattern` and of every bundled
  catalog pattern. **Output file names change**, so existing caches are
  downloaded again once; locate files through `Result.files` or the manifest
  rather than by name. `collekt doctor` warns about a custom `filename_pattern`
  without `{selection_hash}`. Together with the new change detection, the
  first run after upgrading downloads again and reports every output as
  `added` and the old ones as `removed`.
- GFW's `{cap_suffix}` placeholder is deprecated and dropped from the bundled
  pattern, since `max_events` is now part of `{selection_hash}`. It still
  formats, so a custom pattern using it keeps working, but `collekt doctor`
  warns until `{selection_hash}` is added.
- ECMWF Open Data: the `10fg` gust is now downloaded past 90 h of lead time.
  On the 3-hourly steps from 93 to 144 h, ECMWF publishes it as `10fg3`
  (maximum over 3 hours) instead of `10fg` (maximum over the last hour, or
  6 hours past 144 h), and the download client silently skipped the missing
  name. Both `ecmwf_open_data` and `ecmwf_open_data_latest` now request both
  names at every step, so a later change of the steps each name covers loses
  nothing, and store it as `10fg`. The download client logs once per process
  that one of the names has no entries. A day file spanning
  both names (e.g. 72-96 h) combines them into one variable, and its
  `valid_time` is no longer NaT at the steps the first decoded variable lacks.
  Files and pieces cached before this fix have no gust past 90 h; re-download
  them with `cache.overwrite: true`.

## [0.3.1] - 2026-12-01

### Added

- a generic `file_archive` source adapter and `FileArchive` `DatasetSelection`
  for providers that publish CSV files per day or month over HTTP, zipped or as
  a single (possibly compressed, e.g. `.csv.zst`) CSV, with bundled `aisdk_ais`
  (Danish Maritime Authority) and `marine_cadastre_ais` (NOAA Broadcast Points,
  2015 to the latest published day) AIS catalogs and their damast specs. Files
  are mirrored once under a shared `archive_root` and either converted to a
  day-partitioned damast Parquet archive via `export_partitioned`
  (`convert: parquet`, default; also readable by the `local` adapter) or kept as-is with
  only damast spec sidecars (`convert: spec_only`); each request day is cut to
  the request region. Each entry declares a coarse EEZ `coverage` box: requests
  outside it are skipped before any download, and rows are only returned inside
  it. The U.S. EEZ is split at the antimeridian into `marine_cadastre_ais` and
  `marine_cadastre_ais_west`, which share one mirror. A period's optional
  `index` (a listing of the published files) ends the date range at the latest
  listed file, so later days are skipped with that date in the message. Mirrors
  live under `$COLLEKT_ARCHIVE_ROOT` (shell or `.env`; default
  `~/.cache/collekt/archive`).

- an `era5_arco` source adapter, `ERA5ARCO` `DatasetSelection` and bundled
  `era5_arco_reanalysis` catalog entry that read ERA5 anonymously from Google's
  ARCO-ERA5 Zarr store instead of the CDS queue, cropped to daily NetCDF files
  with the same short variable names as CDS files (`u10`, `t2m`, ...). It is an explicit alternative to `era5`, not a
  fallback: chunks are global per hour, so it suits short windows rather than
  long series over small regions. Days past the store's `valid_time_stop_era5t`
  are skipped, and `batch_days` reads a group of days at once. Adds the `gcsfs`
  and `zarr` dependencies.

- an `ecmwf_open_data_latest` source adapter, `ECMWFOpenDataLatest`
  `DatasetSelection` and bundled `ecmwf_ifs_latest_0p25` (since 2026-05-12) and
  `ecmwf_ifs_latest_0p1` (since 2026-10-21) catalog entries: the freshest IFS
  value at every 3-hourly time, e.g. the last 72 hours of wind up to now. A time
  is read from its own 6-hourly run once published (lead 0 h or +3 h), and from
  the newest published run's forecast before that; a later request reads the
  times a newer run covers again from it. Each day file records the run
  (`source_cycle`) and lead time (`forecast_step`) of every value. Cropped
  pieces (one per run and lead time) are cached under the output root and shared
  by every request, so a rolling window downloads only what is new. The newest
  run is probed online only when a request reaches the last day; if the probe
  fails, times that may need a newer run are reported as unavailable. A lead
  time that fails to download leaves a gap in its day file (shown in the
  `{hours}` placeholder, e.g. `00-06_12-21`) and is retried by the next request.
  Requires ecmwf-opendata 0.3.35 (0.1 degree files).

### Changed

- the `eodyn` adapter reads eOdyn's OSmose L4 surface currents from the Ocean
  Data Access (ODA) API through the new `python-oda` dependency, instead of the
  frozen 2023 preview archive (`mode: archive`, `archive_root`, `day_pattern`
  and `eOdynArchiveWarning` are removed). Each request day's 3-hourly files are
  cropped to the request region and joined into one NetCDF per day, without the
  attributes that describe a single analysis. Coverage is read live from ODA;
  when ODA cannot be reached, the plan falls back to the catalog's `coverage`
  block and says why on each planned day. The
  bundled `eodyn_osmose_currents` entry reads the `current-os-osmose-l4` dataset
  (`oda_dataset`), with a 3-hour cadence and its ten variables. Needs
  `ODA_USERNAME` / `ODA_PASSWORD`; `collekt doctor --online` checks the dataset.

- `ecmwf_open_data_forecast` reads from ECMWF's Google Cloud mirror of Open Data
  (`source: google`) and covers every run since 2026-05-12 (IFS cycle 50r1),
  instead of ECMWF's own server, which keeps only the last four days. Its
  `filename_pattern` gains a `{run}` placeholder (the date of the run a day was
  read from), so ECMWF files cached under the old name are downloaded again once.

- require damast 0.4.1. It reads compressed CSVs (`.csv.gz`, `.csv.zst`) and
  names their spec `<name>.spec.yaml`, so `file_archive` with
  `convert: spec_only` now keeps a single compressed CSV as is instead of
  rejecting it.

### Fixed

- ECMWF Open Data days after the newest published run are read from that run's
  forecast (3-hourly to 144 h, then 6-hourly to 360 h) instead of requesting
  their own run, which does not exist yet. Every future day used to be skipped
  although the catalog declared coverage up to `now+10d`. The newest run is
  probed online only when a request reaches today; lead times a run does not
  publish are no longer requested (beyond 360 h for the 00 and 12 UTC runs,
  144 h for the 06 and 18 UTC runs).
- ECMWF Open Data crops on 0.1 degree grids keep their edge rows and columns:
  float noise in the grid (e.g. `181.6 - 180`) and in the padded bounds
  (`1.5 / 0.1`) used to drop them.
- Copernicus Data Space searches spanning more than one page no longer fail with
  HTTP 400 ("Invalid RFC3339 datetime"). The catalogue's `next` links leave the
  datetime unencoded, so collekt now takes only the paging token from them and
  repeats its own encoded search.
- Copernicus Data Space searches sort by `datetime,id` instead of `datetime` alone.
  Products of one pass share a datetime, and the catalogue's paging repeated some
  and silently dropped others (e.g. 3 of 14 Sentinel-2 tiles).

## [0.3.0] - 2026-10-28

### Added

- a `geonorge` source adapter and `Geonorge` `DatasetSelection`, with a bundled
  `geonorge` catalog of ten curated Norwegian maritime vector datasets
  (fairways, navigation aids, emergency harbours, aquaculture sites, coral
  reefs, military and trawling restricted zones, depth contours),
  each pinned by Geonorge UUID. Every dataset is fetched from a WFS with a
  server-side bbox, clipped to the request bbox and written as GeoParquet.

- Opt-in `Fetcher(..., batch_days=N)` and `collekt fetch --batch-days N` for
  provider-aware retrieval groups across all eleven built-in source kinds. ERA5
  and compatible CMEMS requests are split back into daily NetCDF files;
  forecast runs, event metadata, global record caps, and existing filenames
  are preserved. Batch plans/provenance distinguish retrieval groups from
  output files, with resumable event queries and isolated HOZINT windows.
  A configuration that cannot be batched is rejected before anything is
  downloaded. A group covering a single day publishes the provider's file
  untouched, and narrowed `time_coverage_*` attributes keep the provider's own
  spelling. The default (`None`) keeps the existing download behavior.

- a `local` source adapter and `Local` `DatasetSelection`: relies on damast
  to interface an existing tabular-data archive (file(s) *.csv, *.parquet).
  Data can be queried through the normal `Request(region, time)` -> `fetch()` -> manifest
  pipeline, like any remote source.
  This is the tabular generalization of eOdyn's `mode: archive`.  Configured
  per source with `archive_root`, `layout` (a `damast`-style `--save-as`
  partitioning spec - `damast.core.SaveAs.expected_paths` resolves it back to
  candidate files for a request's time range, so the naming scheme is shared with
  `damast` rather than re-derived), and `region_columns` (the lat/lon columns
  used to row-filter each matched file, since damast does not offer a file
  partitioning strategy for a spatial dimension).
  It must, however, carry a time dimension (`time:`/`time+column:`) - the column
  it partitions on is also what scopes each request day, which a `column:`-only
  or plain-path layout has no way to provide. Requires a `damast` release
  carrying `SaveAs.expected_paths`. There is no bundled catalog entry - the
  archive location is inherently deployment-specific, so a `local` source is
  always reached via `conf_dir`, same as any other downstream-only dataset.
  An unpartitioned archive - no per-day filenames at all - is supported as an
  alternative to `layout`: `file_pattern` (a glob, resolved once per fetch) and
  `time_column` select a day's rows by filtering the column directly, the same
  way `region_columns` already does for region; `layout` and `file_pattern` are
  mutually exclusive.
  Rows are always filtered by both time and region, so `layout` only prunes which
  files are opened: a partitioning coarser than the request (monthly, say) still
  yields one day's rows per day rather than repeating the whole bucket. A layout
  whose files carry a compression suffix (`<name>.zst.parquet`) is matched too,
  and a `region_columns`/`time_column` entry the archive does not have is raised
  as a configuration error instead of skipping every day as if it held no data.
  Only Parquet archives are read lazily; damast's NetCDF, CSV and HDF readers
  load each file in full.

- `gfw` source adapter and catalog entry: Global Fishing Watch Events API
  (fishing, port visits, encounters, loitering, AIS gaps), filtered by the
  request's region (as a GeoJSON geometry, not a GFW named region id) and time
  window, written as one annotated Parquet file per request. Event-type-specific
  detail (`encounter`/`fishing`/`gap`/`loitering`/`port_visit`) is kept as JSON
  text rather than a typed struct, since GFW's response models allow
  undocumented extra fields. The query pages on `offset` until GFW runs out of
  events, so a result is complete by default: `limit` is the per-request page
  size (unset = the client's 99999, keeping the common case to a single request,
  since a query costs 10-20s server-side almost regardless of row count), and the
  optional `max_events` caps the total across pages, raising
  `GFWTruncatedResultWarning` rather than truncating silently. Public `GFW`
  `DatasetConfig` dataclass.

- Subdaily CMEMS currents entries, so every model-currents product in the
  catalog now offers its native cadences and not only the daily mean. Each maps
  to one provider dataset and one cadence, and shares its `path`, grid and
  region with the daily sibling, so switching is a one-key change:
  - `cmems_med_currents_my_2d_hourly` (`cmems_mod_med_phy-cur_my_4.2km_PT1H-m`) —
    hourly Mediterranean multi-year reanalysis, next to daily
    `cmems_med_currents_my`.
  - `cmems_ibi_currents_2d_hourly` / `cmems_ibi_currents_3d_hourly` — hourly IBI
    analysis/forecast, surface and depth-resolved.
  - `cmems_nws_currents_2d_hourly` / `cmems_nws_currents_3d_hourly` — hourly
    North-West Shelf analysis/forecast, surface and depth-resolved.
  - `cmems_glorys_nrt_2d_hourly` (hourly global surface fields),
    `cmems_glorys_nrt_3d_6h` (6-hourly depth-resolved currents), and
    `cmems_glorys_nrt_total_currents` (hourly total surface currents, adding
    tide and Stokes-drift components to the model's own `uo`/`vo`).
  Naming follows one rule: the daily mean is the unsuffixed base entry and every
  subdaily variant of it carries both its dimensionality and its cadence, since
  dimensionality is what decides whether a caller must pass a `depth`. The
  released `cmems_med_currents_nrt_15min` predates the rule and keeps its name.
  `has_depth` now consistently means a real depth *selection*: CMEMS ships its
  `-2D` and `merged-uv` datasets with a single degenerate depth level, and those
  declare `has_depth: false` rather than asking a caller to pick a range out of
  one value.

- `scripts/update_products_table.py`, which regenerates both CMEMS tables in
  `docs/products.qmd` from the bundled catalog, so a 35-row derived table cannot
  drift from the YAML it describes.

### Fixed

- Declared CMEMS coverage refreshed against the Copernicus Marine catalogue for
  14 entries whose start or end had drifted (`cmems_glorys_my`,
  `cmems_global_sst_my`, the global/Atlantic/Mediterranean ocean-colour sources,
  the Mediterranean NRT currents, and the North-West Shelf currents, waves and
  BGC sources). `collekt doctor --online` now reports no CMEMS coverage or
  variable mismatches.

- `docs/products.qmd` was missing the `cmems_eur` catalog from both its catalog
  listing and its dataset snapshot.

- `scripts/update_cmems_coverage.py` classified a source as a multi-year archive
  only when its name ended in `_my`, so refreshing a source such as
  `cmems_med_currents_my_2d_hourly` would have rewritten its coverage as
  `kind: rolling` with an open `end`, letting offline planning accept days past
  the end of the archive. `_my` is now matched as a name segment.

- GFW parquet output: the distance columns and `regions` are now cast to their
  declared types before damast validates them, so a result where they are all
  null or empty no longer triggers damast type-repair warnings.

- Batched event sources (`gfw`, `skytruth`) no longer keep the checkpoints of a
  query that returned zero events, so the next run asks the API again instead
  of reusing the empty answer.

- Batched `copernicus_dataspace` searches are discarded once every window and
  product succeeded, so a rerun finds products ingested since.

- `gfw` planning (dry run and batched download) now skips a region it cannot
  query, such as a MultiPolygon AOI, instead of aborting the collection.

- A GeoParquet write failure in `geonorge`, or a daily export failure in an
  unbatched `local` run, is now reported for that source or day instead of
  aborting the collection. `local` exports are staged, so a failed write leaves
  no partial file to be reused.

## [0.2.1] and earlier

### Added

- `gfs` source adapter and `gfs_analysis` catalog entry: NOAA GFS analysis wind
  from the NOMADS GRIB filter, with server-side region subsetting, one NetCDF per
  day holding that day's available analysis cycles, and heights selected as
  `{height}u`/`{height}v` mnemonics. Cycles the provider has not published yet are
  skipped rather than failing the day.

- Catalog entries for the European high-resolution DUACS sea-level products
  (`cmems_duacs_eur_nrt` / `cmems_duacs_eur_my`, 0.0625°) in a new `cmems_eur`
  source catalog, and for the CMEMS hourly L4 near-real-time global wind
  (`cmems_global_wind_nrt`).

- Bundled source catalogs for CMEMS, ECMWF, eOdyn, SkyTruth, HOZINT, and
  Copernicus Data Space, including CMEMS Global/MED/IBI/NWS metadata and coverage
  declarations. Every first-class provider has a `DatasetConfig` dataclass
  (`CMEMS`, `ERA5`, `ECMWFOpenData`, `Eodyn`, `SkyTruth`, `Hozint`,
  `CopernicusDataSpace`).

- Manual `scripts/update_cmems_coverage.py` helper to refresh declared CMEMS
  coverage from the Copernicus catalogue.

- Public `available_datasets`/`describe_datasets` to browse the bundled (and any
  downstream-overlaid) catalog programmatically, without reading the source YAML.

- Downstream catalog extension: a `conf_dir` overlays the bundled configuration
  (adding or overriding datasets and appending `source_catalogs`, so the shipped
  datasets stay available), threaded through `collekt fetch --conf-dir`,
  `Fetcher(conf_dir=…)`, and `DatasetConfig.resolve(conf_dir=…)`.

- Project tooling: uv + `uv_build`, Ruff, commitizen, a `justfile`, GitHub
  Actions CI, and a Quarto + quartodoc documentation site.

- Typed request model: `Request` and `Region` (from bounding box, point+radius,
  or GeoJSON). Each dataset is fetched at its native cadence (`temporal_sampling`);
  there is no request-level sampling — thinning/aligning is a downstream
  `Assembler` step.

- Layered YAML configuration mechanism (`conf_dir`, source catalogs) plus
  public `DatasetConfig` YAML presets for selecting dataset keys and provider
  parameters.

- Cache-aware collection orchestration with a pluggable source-adapter registry,
  non-blocking per-source warnings, a strict mode, and a versioned, relocatable
  `manifest.json` (with post-fetch file inspection and a draft schema).

- Public `Fetcher` workflow (`check` / `plan` / `download` / directory & zip
  export) and `Result`, with `output_dir` owned by `Fetcher`.

- Source adapters: `cmems`, `ecmwf_open_data`, `era5`, `skytruth`, `hozint`,
  `copernicus_dataspace`, and `eodyn` (archive interim mode with an API seam).

- Gridded `Assembler`: regrid onto a common grid and align/aggregate time, with
  xarray / NetCDF / Zarr / NumPy output.

- `collekt fetch`, `collekt doctor`, and `collekt config show` command-line
  interface, plus `run_doctor` / `DoctorCheck` diagnostics.

### Removed

- Vestigial `supported_sampling` source metadata; datasets now declare only their
  native `temporal_sampling`.

- Request-level variables, variable groups, `use_variables`, per-source variable
  overrides, and fetch-time datasource filters; selected variables now live on
  provider dataset declarations.

- Legacy `collekt query` CLI, `Collector`, `Query`, the `DataSource` base classes,
  and the old `datasources/` package (superseded by the adapter framework).

- Unused `core/credentials.py`: every credential-gated adapter already resolves
  its own credentials.

### Changed

- Source collection now validates explicit variable/depth selections for bundled
  catalogs and only allows request sampling at dataset cadence or coarser
  integer multiples.

- The "a source needs a variable/depth selection" check had three independent
  implementations (`collect.py`, `datasets.py`, `config/schema.py`); it is now
  one shared `collekt.core.config.selection_error`, called from both
  `DatasetConfig.resolve()` and `run_collection`.

- `collekt doctor` now warns about source config keys not recognized by their
  adapter (e.g. `pad_dg` instead of `pad_deg`), which were previously ignored
  with no error or warning — the adapter just silently fell back to its default.

- Every fetch adapter repeated the same cache-hit check
  (`output_path.exists() and config.cache.reuse_existing and not
  config.cache.overwrite`), and cmems/era5/ecmwf_open_data each repeated the
  same "download completed but file is missing" SKIPPED result verbatim.
  Both are now shared helpers (`should_reuse_cache`, `missing_after_fetch` in
  `sources/base.py`) used by all seven source adapters.

- CMEMS diagnostics and planning use declared coverage metadata as an offline
  fallback, with rolling NRT coverage handled separately from archive products.

- Example notebooks and source documentation were refreshed for the bundled
  catalogs and native-resolution CMEMS inspection workflow.

### Fixed

- ECMWF Open Data always serves the full global grid (no server-side region
  subsetting). The adapter now crops downloaded GRIB2 files to the padded
  request region and writes them out as NetCDF, matching the region-scoped
  output of the other gridded adapters (`cmems`, `era5`).

- ERA5 and Copernicus Data Space downloads now stream to a temporary file and
  only move it into place after completing fully, so a dropped connection can
  no longer leave a partial file that a later run mistakes for a valid,
  already-downloaded product.

- `copernicus_dataspace` and `skytruth` now degrade to a per-source warning
  instead of aborting the whole collection run on a malformed API response or
  a missing optional dependency (e.g. `damast`/`geopandas` for skytruth).

- ECMWF Open Data: `10fg` (10m wind gust, a running maximum) shares a GRIB2 file
  with instantaneous fields (`10u`/`10v`/`100u`/`100v`); cfgrib cannot merge the
  two into one hypercube and previously dropped `10fg` from the cropped NetCDF
  with no error or warning. The adapter now opens each cfgrib hypercube
  separately, merges them, and renames variables back to their requested
  mnemonics; any param still missing from the result is reported in the
  source's manifest message instead of silently vanishing.
