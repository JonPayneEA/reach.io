# Read QC-flagged data for a single gauge from the Silver store

Locates all Silver Parquet files for the specified gauge and data type,
applies optional date and quality filters, and returns an S7
`FlodeHydroData` object consistent with the output of
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md).

## Usage

``` r
read_silver(
  root,
  gauge_id,
  data_type,
  start = NULL,
  end = NULL,
  min_quality = 1L,
  cols = NULL,
  trace = NULL,
  supplier_code = NULL,
  period = NULL
)
```

## Arguments

- root:

  Character. Root of the data store (the directory containing
  `silver/`).

- gauge_id:

  Character. Site identifier (as used in `site_id` and the `dataset_id`
  embedded in file names).

- data_type:

  Character. Framework data type code: `"Q"` (flow), `"H"`
  (stage/level), or `"P"` (rainfall).

- start:

  Date, POSIXct or character (`"YYYY-MM-DD"` or `"YYYY-MM-DD HH:MM:SS"`)
  or `NULL`. Earliest timestamp to include (a bare date means midnight
  UTC). `NULL` reads from the beginning of the record.

- end:

  Date, POSIXct or character or `NULL`. Latest timestamp to include; a
  bare date includes the whole of that day. `NULL` reads to the end of
  the record.

- min_quality:

  Integer or `NULL`. Maximum `qc_flag` value to include. `1` = Good
  only; `2` = Good + Estimated; `3` = Good + Estimated + Suspect; `NULL`
  = all flags including Rejected (4). Default `1L`.

- cols:

  Character vector or `NULL`. Additional columns from the Silver schema
  to include in `@readings` beyond the defaults. `NULL` returns all
  columns.

- trace, supplier_code:

  Character or `NULL`. Which series to read, where the gauge holds
  several of the data type. `trace = ""` is the series with no trace.

- period:

  Character or `NULL`. Keep only readings stored at this resolution,
  such as `"15min"` or `"daily"`. Needed only where a store holds both
  as one series.

## Value

An S7 object of the appropriate `FlodeHydroData` subclass
([reach.utils::FlodeFlow_15min](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
[reach.utils::FlodeLevel_15min](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
[reach.utils::FlodeRainfall_15min](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
[reach.utils::FlodeFlow_Daily](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
etc.), depending on the data type and observed timestep. The `@readings`
slot is a `data.table` containing `dateTime`, `date`, `value`
(`qc_value`), `measure_notation`, `raw_value`, `supplier_flag`,
`site_id`, `qc_flag`, `qc_y_code`, and `qc_flagged_at`.

## Details

The primary `value` column in `@readings` is `qc_value` (the QC-accepted
reading). The original observed `value` is retained as `raw_value`.
`qc_flag` and `qc_y_code` are always present in `@readings` so callers
can apply their own thresholds if needed.

Processing order: the data type is validated, matching files are located
(narrowed by the year directories implied by `start` and `end`), read
and combined, trimmed to the exact `start`/`end` window, filtered on
`qc_flag`, sorted by time, and wrapped in the S7 class. Files that
cannot be read are skipped with a warning; an error is raised if no file
can be read or if a filter leaves no rows. There is no fallback to
Bronze: if Silver is absent the call stops, and the message points to
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md).

`end` is inclusive (a bare date covers the whole day, in UTC), unlike
the exclusive `to_date`/`end_date` arguments of
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md),
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
and
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md).

The quality filter keeps rows with `qc_flag <= min_quality`, so rows
with a missing flag are dropped whenever a threshold is set. A message
gives the number of readings left out, by flag; those times are gaps in
the series returned. `qc_value` is `NA` for Rejected rows, so with
`min_quality = NULL` those rows have an `NA` `value` and the observation
survives only in `raw_value`.

If a series was received and promoted more than once, each time appears
once, from the latest copy, as in
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md).
The latest copy is chosen before the quality filter, so a reading it
rejects does not come back from an older one. Files are matched on the
gauge ID and data type across all categories. A gauge that holds several
series, from two WISKI traces or two suppliers, stops with an error that
lists them until you choose one. The S7 class comes from the stored
`period` or, if that is missing, the median timestep of the rows
returned. Hourly readings come back as a
[reach.utils::FlodeSeries](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html).
`cols` only chooses among the columns listed under Value; unknown names
are ignored, and `dateTime`, `date`, `value` and `measure_notation` are
always kept.

## Examples

``` r
if (FALSE) { # \dontrun{
# Good-only 15-min flow for gauge 39001
obj <- read_silver("data/hydro", "39001", "Q",
                   start = "2024-01-01", end = "2024-12-31")

# Include Suspect readings too
obj <- read_silver("data/hydro", "39001", "Q", min_quality = 3L)

# All flags (including Rejected) for diagnostics
obj <- read_silver("data/hydro", "39001", "Q", min_quality = NULL)
} # }
```
