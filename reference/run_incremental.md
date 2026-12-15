# Run an incremental sync across all active gauges

For each active, live gauge in the registry, finds the latest
`timestamp` already present in the Bronze store (the *high watermark*,
see
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
for the layout), then fetches data from that day forward via
[`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
and keeps only rows strictly newer than the watermark. New rows are
written as year-partitioned Bronze files alongside the existing ones,
with a provenance record per file.

## Usage

``` r
run_incremental(
  registry_path,
  output_dir,
  register_path = file.path(output_dir, "register", "hydrometric_data_register.csv"),
  end_date = as.character(Sys.Date()),
  default_start = "2000-01-01",
  log_path = "logs/incremental_log.csv",
  gauge_ids = NULL,
  n_workers = .default_workers()
)
```

## Arguments

- registry_path:

  Character. Path to the gauge registry Parquet file written by
  [`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md).

- output_dir:

  Character. Root of the data store (contains `bronze/`).

- register_path:

  Character. Path to the Hydrometric Data Register CSV. Defaults to
  `<output_dir>/register/hydrometric_data_register.csv`.

- end_date:

  Character. Fetch data up to this date (**exclusive**) in
  `"YYYY-MM-DD"` format. Defaults to today.

- default_start:

  Character. Fallback start date in `"YYYY-MM-DD"` format for gauges
  with no existing Bronze data. Defaults to `"2000-01-01"`.

- log_path:

  Character. Path to write the per-gauge result log CSV. Each run
  appends to the file if it already exists, preserving the full run
  history. Default `"logs/incremental_log.csv"`.

- gauge_ids:

  Character vector or `NULL`. Restrict the run to a subset of gauge IDs.
  `NULL` (default) runs all active, live gauges.

- n_workers:

  Integer. Number of parallel workers; `1` runs sequentially in the
  current session. Default: one fewer than the detected cores, capped at
  4.

## Value

The log `data.table` for this run invisibly, with columns `run_at`
(character, UTC), `gauge_id`, `data_type`, `watermark` (the latest
timestamp found before the run), `end_date`, `status` (`"SUCCESS"`,
`"EMPTY"`, `"NO_NEW_DATA"`, or `"FAILED"`), `rows`, `elapsed_s`, and
`error`.

## Details

Gauges with no existing Bronze data fall back to `default_start`, so
`run_incremental()` is safe to run on a partially backfilled registry.
Registry rows with `live = FALSE` (for example historical WISKI `.all`
dumps) are skipped.

Like
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md),
work is distributed across workers and every outcome is logged to a CSV;
a fetch error is logged as `FAILED`, never as `EMPTY`. A steward alert
warning is raised if more than 5% of gauges fail.

### Deduplication

Bronze is append-only and rows at or before the watermark are discarded,
so normal runs do not create duplicates. If overlap does occur (for
example a gauge re-backfilled later),
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
keeps the most recently received row for each timestamp.

### Watermark

The watermark is the maximum Bronze `timestamp` for the gauge and data
type, taken from the newest observation-year directory only. If a gauge
has several series of one type (WISKI traces) the watermark is the
maximum across all of them, and it is applied to every series fetched.
Because the fetch starts on the watermark's own day, rows from earlier
that day are fetched again and discarded. Values that arrive late or are
revised with a timestamp at or before the watermark are not picked up;
use
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
for those.

### Date window

`end_date` is exclusive and the API works in whole days. A series whose
watermark day is on or after `end_date` is logged `NO_NEW_DATA` without
a request. With the default `end_date` (today) the current, incomplete
day is therefore never fetched.

### Status values

- `SUCCESS`: new rows were written (`rows` counts them).

- `NO_NEW_DATA`: already up to date, or the source returned only rows at
  or before the watermark.

- `EMPTY`: the source returned nothing for the requested days.

- `FAILED`: an error was raised (including a registry row whose
  `source_system` or `data_type` cannot be resolved, such as an `NA`
  `data_type`). The message is in `error`.

### Order of work and side effects

Workers read the watermark, fetch, filter and write Bronze files. Once
every gauge has finished, the main process appends the provenance rows
to the register CSV, then appends this run's rows to `log_path` (columns
are unioned, so older logs with a different layout stay readable).
Unlike
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
there is no batching: if the run is interrupted, Bronze files already
written have no register records. The registry is not modified, so
`backfill_done` is untouched.

Bronze file names end in the received date (see
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)).
If a series is written twice for the same observation year on the same
calendar day, for example by a second run or by this function after a
same-day
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md),
the new rows are merged into the existing file rather than replacing it,
so nothing already stored is lost.

`gauge_ids` that are not in the registry at all, and ids that are
registered but skipped because the row is inactive or has
`live = FALSE`, are warned about separately. It is an error only if no
requested gauge is left to run.

## EA fair use

The EA Hydrology API fair-use guidance asks for one request at a time,
and each HDE worker issues its own requests. The default `n_workers` is
therefore capped at 4. Increase it only for sources that are not rate
limited, such as local WISKI `.all` files.

## Examples

``` r
if (FALSE) { # \dontrun{
# Sync all active gauges up to today
log_dt <- run_incremental(
  registry_path = "data/hydrometric/register/gauge_registry.parquet",
  output_dir    = "data/hydrometric",
  log_path      = "logs/incremental_log.csv"
)

# Sync a specific subset of gauges
log_dt <- run_incremental(
  registry_path = "data/hydrometric/register/gauge_registry.parquet",
  output_dir    = "data/hydrometric",
  gauge_ids     = c("39001", "39002")
)

# Read a gauge back (duplicates across files are resolved for you)
obj <- read_bronze("data/hydrometric", "39001", "Q")
} # }
```
