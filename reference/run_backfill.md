# Run a parallelised backfill across all active gauges

Distributes all active gauges in the registry across workers using
[`future.apply::future_lapply()`](https://future.apply.futureverse.org/reference/future_lapply.html).
Each gauge is routed to its source system via
[`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md),
and the resulting data is written to the Bronze tier as Parquet, one
file per calendar year of observations
(`bronze/<category>/<supplier>/<data_type>/<YYYY>/<dataset_id>.parquet`).
Per-gauge success, failure, and row counts are logged to a CSV file.

## Usage

``` r
run_backfill(
  registry_path,
  output_dir,
  start_date,
  end_date,
  register_path = file.path(output_dir, "register", "hydrometric_data_register.csv"),
  log_path = "logs/backfill_log.csv",
  failed_only = FALSE,
  n_workers = .default_workers(),
  batch_size = max(50L, 10L * as.integer(n_workers))
)
```

## Arguments

- registry_path:

  Character. Path to the gauge registry Parquet file written by
  [`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md).

- output_dir:

  Character. Root of the data store. Bronze files are written under
  `output_dir/bronze/<category>/<SupplierCode>/<DataType>/<YYYY>/`.

- start_date:

  Character. Backfill start date (inclusive) in `"YYYY-MM-DD"` format.

- end_date:

  Character. Backfill end date (**exclusive**) in `"YYYY-MM-DD"` format.

- register_path:

  Character. Path to the Hydrometric Data Register CSV. A provenance
  record is appended for each Bronze file written. Defaults to
  `<output_dir>/register/hydrometric_data_register.csv`.

- log_path:

  Character. Path to write the per-gauge result log CSV. Directory is
  created if absent. Default `"logs/backfill_log.csv"`.

- failed_only:

  Logical. If `TRUE` and `log_path` exists, restrict the run to gauges
  recorded as `"FAILED"` in the previous log. Default `FALSE`.

- n_workers:

  Integer. Number of parallel workers; `1` runs sequentially in the
  current session. Default: one fewer than the detected cores, capped at
  4 (see *EA fair use*).

- batch_size:

  Integer. Gauges per batch between log/register checkpoints. Default
  `max(50, 10 * n_workers)`.

## Value

The log `data.table` invisibly, with columns `gauge_id`, `data_type`,
`status` (`"SUCCESS"`, `"EMPTY"`, or `"FAILED"`), `rows`, `elapsed_s`,
and `error`. The log is also written to `log_path`. With
`failed_only = TRUE` the returned (and written) log is the previous log
updated with the re-run results.

## Details

Gauges are processed in batches. After every batch the log is rewritten,
provenance records are appended to the register, and successful gauges
are marked `backfill_done = TRUE` in the registry, so an interrupted run
keeps its progress.

Supports re-running only previously failed gauges with
`failed_only = TRUE`, which restricts the run to rows recorded as
`"FAILED"` in the existing log. The new results replace those rows in
the log; rows for gauges that succeeded earlier are kept.

A steward alert warning is raised if more than 5% of gauges fail, to
prompt investigation before results are promoted to Silver.

### What is processed

Only registry rows with `active == TRUE` are run. The `live` flag is
ignored here (unlike
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)),
so historical `WISKI_ALL` rows can be backfilled. A registry row is one
series (`gauge_id` + `data_type`), so a gauge with flow and level is
fetched twice. `backfill_done` is a record, not a filter: a plain re-run
fetches every active row again and adds new, dated Bronze files
alongside the old ones (Bronze is append-only;
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
resolves the overlap).

### Order of work

Workers fetch and write Bronze files; they never touch the register or
the registry. After each batch the main process (in this order) appends
the batch's provenance rows to the register CSV, sets
`backfill_done = TRUE` for `SUCCESS` rows only (`EMPTY` and `FAILED`
stay `FALSE`), and rewrites the log. Doing these in the main process
avoids concurrent CSV appends and Parquet rewrites. Each batch rewrites
the whole registry file once, which is one reason the work is batched.

### Status values

`FAILED` means the fetch or the store step raised an error; `EMPTY`
means the source genuinely returned nothing. The distinction matters for
`failed_only`, which re-runs `FAILED` rows only. Files written by a
gauge that then fails part-way stay on disk without register records.

### Log handling and reruns

A normal run overwrites `log_path` (it does not append, unlike
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)).
With `failed_only = TRUE`, failed rows are matched to the registry on
`gauge_id` + `data_type` (on `gauge_id` alone if the old log has no
`data_type` column) and replaced in the previous log by the new results.
Edge cases:

- If `log_path` does not exist, the function errors before doing
  anything.

- If the log holds no `FAILED` rows, the previous log is returned
  unchanged.

- A failed series that is no longer `active` is not re-run and stays
  `FAILED` in the log.

- After an interrupted run, gauges in batches that never started have no
  log row, so `failed_only` does not pick them up; re-run the full
  range.

The steward alert compares failures with the number of gauges in *this*
run, so on a `failed_only` re-run the denominator is the re-run subset.
The warning is raised after the log is saved.

## EA fair use

The EA Hydrology API fair-use guidance asks for one request at a time,
and each HDE worker issues its own requests. The default `n_workers` is
therefore capped at 4. Increase it only for sources that are not rate
limited, such as local WISKI `.all` files.

## Examples

``` r
if (FALSE) { # \dontrun{
# First full run
log_dt <- run_backfill(
  registry_path = "data/hydrometric/register/gauge_registry.parquet",
  output_dir    = "data/hydrometric",
  start_date    = "2000-01-01",
  end_date      = "2025-01-01",
  log_path      = "logs/backfill_log.csv"
)

# Re-run failed gauges only
log_dt <- run_backfill(
  registry_path = "data/hydrometric/register/gauge_registry.parquet",
  output_dir    = "data/hydrometric",
  start_date    = "2000-01-01",
  end_date      = "2025-01-01",
  log_path      = "logs/backfill_log.csv",
  failed_only   = TRUE
)
} # }
```
