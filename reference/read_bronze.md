# Read raw data for a single gauge from the Bronze store

Locates all Bronze Parquet files for the specified gauge and data type,
applies optional date filters, and returns an S7 `FlodeHydroData` object
consistent with the output of
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md).

## Usage

``` r
read_bronze(
  root,
  gauge_id,
  data_type,
  supplier_code = "EA",
  category = "hydrometric",
  start = NULL,
  end = NULL,
  trace = NULL,
  period = NULL
)
```

## Arguments

- root:

  Character. Root of the data store (the directory containing
  `bronze/`).

- gauge_id:

  Character. Site identifier matching the `site_id` column in the Bronze
  Parquet files and embedded in their filenames.

- data_type:

  Character. Framework data type code: `"Q"` (flow), `"H"`
  (stage/level), or `"P"` (rainfall).

- supplier_code:

  Character. Supplier code used when the data was ingested. Default
  `"EA"` (HDE downloads).

- category:

  Character. Data category. Default `"hydrometric"`.

- start:

  Date, POSIXct or character (`"YYYY-MM-DD"` or `"YYYY-MM-DD HH:MM:SS"`)
  or `NULL`. Earliest timestamp to include (a bare date means midnight
  UTC). `NULL` reads from the beginning of the record.

- end:

  Date, POSIXct or character or `NULL`. Latest timestamp to include; a
  bare date includes the whole of that day. `NULL` reads to the end of
  the record.

- trace:

  Character or `NULL`. Series discriminator for gauges that hold several
  series of the same data type (e.g. WISKI `"sg"` and `"sg_ds"` stage,
  or `"daily_mean"` from the EA). `""` is the series with no trace.
  `NULL` is fine when the gauge has a single series; if several are
  present an error lists them.

- period:

  Character or `NULL`. Keep only readings stored at this resolution,
  such as `"15min"` or `"daily"`. Needed only for stores written before
  version 0.3.0, where both could be filed as one series.

## Value

An S7 object of the appropriate `FlodeHydroData` subclass
([reach.utils::FlodeFlow_15min](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
[reach.utils::FlodeLevel_15min](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
[reach.utils::FlodeRainfall_15min](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
[reach.utils::FlodeFlow_Daily](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
etc.), depending on the data type and stored period. The `@readings`
slot is a `data.table` with columns `dateTime`, `date`, `value`,
`measure_notation`, `supplier_flag`, `site_id`, and `data_type`.

## Details

The returned object contains the raw observed `value` as stored in
Bronze, plus `supplier_flag`, `site_id`, and `data_type` as additional
columns in `@readings`. No QC has been applied — use
[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
for quality-filtered data.

Bronze is append-only, so re-downloading a gauge adds new files rather
than rewriting old ones. `read_bronze()` resolves any overlap: for each
series and timestamp the row from the most recently received file is
kept.

Files are located by observation year, so stores written before Bronze
was partitioned by observation year (one file per ingest, filed under
the ingest year) should be re-ingested for date-range reads to be
reliable.

Rows are matched as "the same observation" by series and timestamp,
where the series is the `dataset_id` with its received-date suffix
removed. That keeps the supplier, site, data type and trace, so two
traces of one gauge are never merged into each other. Duplicates are
resolved before `start` and `end` are applied, and the result is sorted
by time. The returned `from_date` and `to_date` are the first and last
timestamps actually returned, not the bounds you asked for.

`end` is inclusive: a bare date such as `"2023-12-31"` includes the
whole of that day. This differs from the `to_date`/`end_date` arguments
of
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md),
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
and
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md),
which are exclusive. Bounds are interpreted as UTC, like the stored
timestamps.

A file that cannot be read produces a warning and is skipped, so a
damaged year does not hide the rest; an error is raised only if nothing
could be read at all. Absent Bronze data is always an error (there is no
fallback to another tier). Each failure to find data (no store, no such
data type, no file for the gauge, nothing in the range) has its own
message.

If the series has more than one `trace` and none is chosen, the call
stops and names the available traces rather than guessing. The S7 class
comes from the stored `period` (or, if that is missing, the median
timestep). A series holding readings at two resolutions stops with an
error until you choose one with `period`. 15-minute and daily series
have a class each; any other period, such as hourly, comes back as a
[reach.utils::FlodeSeries](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html).
No QC or unit conversion is applied. See
[`read_bronze_multi()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_multi.md)
and
[`read_bronze_catchment()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_catchment.md)
to read several gauges at once.

## See also

[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
for QC-filtered Silver-tier data;
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
for writing data to Bronze.

## Examples

``` r
if (FALSE) { # \dontrun{
obj <- read_bronze("data/hydro", "SS92F014", "P",
                   start = "2023-01-01", end = "2023-12-31")
obj@period_name  # "15min"
obj@readings     # data.table of raw observations
} # }
```
