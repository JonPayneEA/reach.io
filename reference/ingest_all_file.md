# Ingest a WISKI .all export file to partitioned Bronze Parquet

Parses a WISKI/Kisters `.all` export file and writes each station's
series to the Bronze tier as Parquet, one file per calendar year of
observations:
`bronze/<category>/WISKI/<data_type>/<YYYY>/<dataset_id>.parquet`. Read
the result back with
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
(`supplier_code = "WISKI"`).

## Usage

``` r
ingest_all_file(
  path,
  output_dir,
  category = "hydrometric",
  register_path = file.path(output_dir, "register", "hydrometric_data_register.csv"),
  chunk_size = 50000L,
  encoding = "latin1",
  keep_tmp = FALSE,
  registry_path = NULL,
  tz = "UTC"
)
```

## Arguments

- path:

  Character. Path to the `.all` file.

- output_dir:

  Character. Root of the data store. Bronze files are written under
  `output_dir/bronze/`.

- category:

  Character. Data category from the gauge registry, e.g.
  `"hydrometric"`, `"radarH19"`, `"MOSES"`. Default `"hydrometric"`.

- register_path:

  Character. Provenance register CSV. Defaults to
  `<output_dir>/register/hydrometric_data_register.csv`.

- chunk_size:

  Integer. Lines to read per chunk in pass 1. Default 50000. Reduce if
  memory is constrained; increase for faster I/O on large disks.

- encoding:

  Character. File encoding passed to
  [`base::file()`](https://rdrr.io/r/base/connections.html). Default
  `"latin1"`, which covers Windows-1252 — the encoding used by WISKI
  exports from EA Windows systems. Change to `"UTF-8"` if your `.all`
  files are known to be UTF-8 encoded.

- keep_tmp:

  Logical. Keep the intermediate per-block Parquet files
  (`<output_dir>/.tmp_<name>/<station>__<param>__<nnn>.parquet`) after
  the run? Default `FALSE`. Set `TRUE` to inspect what was parsed from
  each block when debugging. The files are not reused: the next call
  clears the directory and parses the file again.

- registry_path:

  Character or `NULL`. Path to an existing `gauge_registry.parquet`
  file. When supplied, every station discovered in the `.all` file is
  added to the registry if not already present (see above). The registry
  is created if the path does not yet exist. Writes use a
  write-to-temp-then-rename pattern to avoid Windows error 1224 (Arrow
  memory-maps the file on read, blocking a direct overwrite on Windows).

- tz:

  Character. Time zone in which the `Time stamp` column of the export is
  expressed. Timestamps are parsed in this zone and stored as UTC
  instants. Default `"UTC"`. If the export was produced in UK local
  time, use `"Europe/London"` (times that do not exist or are ambiguous
  at DST changes become `NA` and are dropped with a warning).

## Value

A `data.table` log with columns `gauge_id`, `data_type`, `dataset_id`,
`rows`, and `out_file` (the year files written, joined by `"; "`), one
row per series written. Returned invisibly. Skipped series are in
`attr(log, "skipped")`.

## Details

Uses a two-pass approach so files that may be 10GB+ and span multiple
years need not be loaded whole:

Pass 1 reads the file in chunks of `chunk_size` lines, parsing each
station block and writing an intermediate Parquet per block to a temp
directory. Memory use is bounded by the largest single station block,
which is held in memory while it is read — not by the size of the file.

Pass 2 groups the intermediate files by station and parameter (the
station number is used directly as `gauge_id`), deduplicates on
timestamp (where blocks overlap the later block wins), normalises to the
Bronze schema, and writes the final output with a provenance record per
file.

Series whose parameter is not recognised as flow/discharge, level/stage
or rainfall (for example groundwater or temperature) are **skipped with
a warning** rather than filed under another type; they are listed in
`attr(log, "skipped")`. Rows with an unparseable timestamp are dropped
with a warning giving the count.

The temp directory is removed on completion unless `keep_tmp = TRUE`.

Because `.all` files contain an arbitrary set of stations not known in
advance, passing `registry_path` will auto-register every discovered
station and data type into the gauge registry after ingestion, with
`source_system = "WISKI_ALL"`, `live = FALSE`, and
`backfill_done = TRUE`. Only (station, data type) combinations not
already in the registry are added; existing entries are left untouched.

### Input format

A `.all` file is a stack of station blocks. Each starts with a
`Station Site:` line, then `Key:<TAB>Value` metadata lines such as
`Station Number`, `Parameter Name` and `Time series Name`, then a
`Time stamp,...` header and CSV rows. A block without a header, data
rows or station number is skipped without a message. The `Remarks`
column may contain commas; any extra fields are re-joined and quoted
before parsing so they stay in `Remarks`.

### Series identity and rules

A series is one station plus the parameter code taken from the third
element of the `Time series Name` path (for example `SG_DS`); that code
becomes the `trace` in the `dataset_id`, so several series of one type
at a station are kept apart and can be selected with
`read_bronze(trace = )`. For each series:

- The `Value` column is chosen by name, never the quality-code column
  (which is kept as `supplier_flag`). If there is no `Value` column the
  first numeric column is used, with a warning that names it.

- Rows are de-duplicated on `timestamp` before missing values are
  dropped, so a later block's row wins even where its value is missing.

- Rows with no value are dropped, with a message giving the count. A
  series left with no values is skipped.

- The period (`15min`, `hourly`, `daily`) is read from the time series
  name, else estimated from the median timestep, else `"unknown"`.

- Off-grid timestamps in a 15-minute series (not on :00/:15/:30/:45)
  give a warning but are written unchanged; see
  [`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md).

Timestamps are read in `tz` and stored as UTC instants. The year folder
is the UTC year of each observation.

### Side effects and re-runs

Besides the Bronze files, the function writes provenance rows to
`register_path` after all series are merged (so a failure part-way
leaves Bronze files without register rows) and, if requested, updates
`registry_path`. The temp directory is `<output_dir>/.tmp_<name>`, where
`<name>` is the file name without its extension. It is emptied at the
start of every call, so leftovers from an earlier `keep_tmp = TRUE` or
interrupted run are never merged into the new ingest.

The `dataset_id` ends in the day of ingest. Re-ingesting a series on a
later day adds new files;
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
keeps the most recently received row per timestamp. On the *same* day
the `dataset_id` is identical, so for any observation year present in
both ingests the later file replaces the earlier one rather than adding
to it. Ingesting two exports of the same station that overlap in a
calendar year on one day therefore keeps only the second export's data
for that year.

Pass 2 holds all blocks of one series in memory at a time, so peak
memory is set by the largest series, not by `chunk_size`.

## Examples

``` r
if (FALSE) { # \dontrun{
# Ingest a single .all file
log_dt <- ingest_all_file(
  path       = "data/wiski/2008_2010.all",
  output_dir = "data/hydrometric"
)

# Ingest and auto-register discovered stations into the gauge registry
log_dt <- ingest_all_file(
  path          = "data/wiski/2008_2010.all",
  output_dir    = "data/hydrometric",
  registry_path = "data/hydrometric/register/gauge_registry.parquet"
)

# Ingest multiple files covering different periods
for (f in list.files("data/wiski", pattern = "\\.all$", full.names = TRUE)) {
  ingest_all_file(f, output_dir = "data/hydrometric")
}

# Read the Bronze output for one station back as an S7 object
obj <- read_bronze("data/hydrometric", "2723TH", "H", supplier_code = "WISKI")
} # }
```
