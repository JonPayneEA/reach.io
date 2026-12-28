# Download hydrology readings from the EA Hydrology API

Single entry point for downloading rainfall, flow, and/or level data
from the Environment Agency Hydrology API. At least one station
identifier argument (`wiski_ids`, `rloi_ids`, or `notations`) should
normally be supplied — omitting all three will attempt to download every
station, which is a very large request.

## Usage

``` r
download_hydrology(
  parameters = c("rainfall", "flow", "level"),
  from_date = "2020-01-01",
  to_date = "2023-12-31",
  method = c("sync", "batch"),
  output = c("memory", "disk"),
  out_dir = NULL,
  category = "hydrometric",
  register_path = NULL,
  period_name = NULL,
  value_type = NULL,
  observation_type = NULL,
  wiski_ids = NULL,
  rloi_ids = NULL,
  notations = NULL,
  chunk_by_year = TRUE,
  max_wait_s = 600
)
```

## Arguments

- parameters:

  Character vector. Any combination of `"rainfall"`, `"flow"`, and
  `"level"`. Default is all three.

- from_date:

  Start date (inclusive): a `"YYYY-MM-DD"` string, a `Date` or a
  `POSIXct`. Any other string is an error before the download starts.

- to_date:

  End date (**exclusive**), in the same forms as `from_date`; to include
  31 December pass 1 January of the following year.

- method:

  Character. `"sync"` (default) or `"batch"`.

- output:

  Character. `"memory"` (default) or `"disk"`.

- out_dir:

  Character or `NULL`. Root of the data store (the directory that
  contains, or will contain, `bronze/`). Required when
  `output = "disk"`. Bronze Parquet files are written under
  `out_dir/bronze/<category>/EA/<data_type>/<YYYY>/`.

- category:

  Character. Bronze data category used in the output path when
  `output = "disk"`; one of `"hydrometric"`, `"radarH19"` or `"MOSES"`.
  Default `"hydrometric"`. Ignored in memory mode.

- register_path:

  Character or `NULL`. Hydrometric Data Register CSV to which a
  provenance record is appended for every Bronze file written
  (`output = "disk"` only). `NULL` (default) uses
  `<out_dir>/register/hydrometric_data_register.csv`.

- period_name:

  Character. Temporal resolution: `"daily"` or `"15min"`. `NULL`
  (default) uses each parameter's default from `PARAMETER_CONFIG`
  (currently `"15min"`).

- value_type:

  Character or `NULL`. Value statistic filter, e.g. `"mean"`, `"max"`,
  `"total"`. `"all"` skips the filter. `NULL` uses each parameter's
  built-in default.

- observation_type:

  Character or `NULL`. `"Qualified"` for quality-controlled data,
  `"Measured"` for raw. `NULL` returns both. Applies to
  `method = "sync"` only.

- wiski_ids:

  Character vector or `NULL`. Filter to stations with these WISKI
  identifiers.

- rloi_ids:

  Character vector or `NULL`. Filter to stations with these RLOIid
  identifiers.

- notations:

  Character vector or `NULL`. Filter to stations with these notation
  (SUID) values.

- chunk_by_year:

  Logical. Split the date range into annual chunks? Default `TRUE`.
  Applies to `method = "sync"` only.

- max_wait_s:

  Numeric. Maximum seconds to wait per batch job. Default 600. Applies
  to `method = "batch"` only.

## Value

In `"memory"` mode: a named list with one `data.table` per requested
parameter plus a `summary` `data.table` with columns `parameter`,
`measure`, `file`, `rows`, and `ok`. In `"disk"` mode: the summary
`data.table` invisibly, with Bronze Parquet written under `out_dir`
(`file` holds the paths written, joined by `"; "`).

## Details

### Methods

- **`"sync"`** — Calls the synchronous readings endpoint directly. The
  date range is split into annual chunks to stay within the API's hard
  limit of 2,000,000 rows. Best for modest date ranges or small station
  sets.

- **`"batch"`** — Submits requests to the asynchronous batch endpoint,
  polls for completion, and downloads the resulting S3 CSVs. Better
  suited to large bulk downloads where synchronous requests would time
  out.

### Output modes

- **`"memory"`** — Returns a named list with one `data.table` per
  parameter (e.g. `result$flow`, `result$rainfall`) plus a `summary`
  element. No files are written.

- **`"disk"`** — Writes one Bronze-tier Parquet file per measure per
  observation year under `out_dir`, following the path convention
  `bronze/hydrometric/EA/<data_type>/<YYYY>/<dataset_id>.parquet`.
  Returns the summary `data.table` invisibly.

The EA API fair-use guidance asks that automated users issue only one
request at a time. Both methods are intentionally sequential.

### Station resolution

If any of `wiski_ids`, `rloi_ids` or `notations` is supplied,
[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
is called once up front (one request per identifier) and its
one-row-per-measure table is reused for every parameter, filtered to
that parameter's `period_name` and `value_type`. Identifiers that match
no station are warned about by
[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md);
the call stops only if none of them resolve. The station identifier
recorded in the Bronze `site_id` is the WISKI ID, falling back to the
station notation (SUID) when the station has no WISKI ID.

If no identifier is supplied,
[`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md)
is queried once per parameter and every matching measure in the country
is downloaded.

### Defaults and filters

`period_name = NULL` and `value_type = NULL` fall back, per parameter,
to the defaults in `PARAMETER_CONFIG` (currently 15-minute data;
instantaneous for flow and level, no value-type filter for rainfall).
The value `"all"` skips the corresponding filter, but
`period_name = "all"` is only meaningful when station identifiers are
supplied: the
[`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md)
path passes the period straight to the API. `parameters` is not
validated against `PARAMETER_CONFIG`; an unrecognised name surfaces as
"no measures" (or an error from
[`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md)).

### Ordering and failure handling

Parameters are processed in the order given and, within a parameter,
measures in the order returned by the lookup. A failed fetch for one
measure (or one sync chunk) is reported as a message rather than an
error: the loop carries on and the failure is recorded as `ok = FALSE`
in `summary`, with the dates not fetched in `missing`. A warning at the
end names them. An error while writing Parquet is recorded in the same
way.

In sync mode a failed chunk leaves partial data. In memory you get every
chunk that succeeded, with a gap. On disk the download of that measure
stops at the failure and stores the record up to it, so that
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
carries on from there and leaves no gap. `rows` counts rows fetched, and
is `NA` for a failed batch job.

### Memory mode

Each parameter's readings are combined across measures and wrapped in
the S7 class for that parameter and period (see
[`reach.utils::series_class()`](https://rdrr.io/pkg/reach.utils/man/series_class.html)),
or a
[reach.utils::FlodeSeries](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html)
where none is named. With `period_name = "all"` a plain `data.table` is
returned with a warning. A parameter with no data is simply absent from
the result list, so index it defensively; `summary` is always present.

### Disk mode

- Each measure is written by `handle_output()` through the shared
  year-partitioned Bronze writer, so sync and batch give the same
  layout. `dataset_id` ends in the date of receipt, so Bronze is
  append-only: downloading the same series on a later day adds files,
  while repeating it on the same day merges the new rows into that day's
  files (new values win for timestamps present in both).

- A `dataset_id` carries the site and data type but not the period or
  value type. The default measure (15-minute, and instantaneous for flow
  and level) has the plain `dataset_id`. Any other has a trace built
  from its period and value type, such as `"daily_mean"`, so the two are
  never mixed in one file, whether you download them together or in
  separate runs. Where a station holds more than one, choose with
  `read_bronze(trace = )`; `trace = ""` is the plain series.

- One provenance row per file written is appended to the Hydrometric
  Data Register at `register_path` (default
  `<out_dir>/register/hydrometric_data_register.csv`).

- `download_summary.csv` is written to `out_dir` and replaced on every
  call.

- Under `method = "batch"` each measure's whole CSV is held in memory
  while it is converted, so very large batch results need
  correspondingly large RAM.

### Network

Requests are strictly sequential, with a one second pause after each
sync chunk that returns data and after each batch download. Station
lookup costs one request per identifier. See
[`fetch_readings()`](https://jonpaynea.github.io/reach.io/reference/fetch_readings.md)
for the sync request and
[`make_date_chunks()`](https://jonpaynea.github.io/reach.io/reference/make_date_chunks.md)
for the annual chunking.

## Examples

``` r
if (FALSE) { # \dontrun{
# In-memory download by WISKI ID
result <- download_hydrology(
  parameters = c("flow", "level"),
  from_date  = "2022-01-01",
  to_date    = "2023-01-01",
  wiski_ids  = c("SS92F014", "S11512_FW")
)
result$flow
result$level
result$summary

# By RLOIid, to disk
download_hydrology(
  parameters = "flow",
  from_date  = "2022-01-01",
  to_date    = "2023-01-01",
  output     = "disk",
  out_dir    = "hydrology_data",
  rloi_ids   = c("5022", "7001")
)

# From find_stations() output
stns <- find_stations(names = "Avon")
result <- download_hydrology(
  parameters = "rainfall",
  from_date  = "2022-01-01",
  to_date    = "2023-01-01",
  wiski_ids  = stns$wiskiID
)

# Batch method, qualified data only
download_hydrology(
  parameters       = c("flow", "level"),
  from_date        = "2015-01-01",
  to_date          = "2023-12-31",
  method           = "batch",
  output           = "disk",
  out_dir          = "hydrology_data",
  observation_type = "Qualified",
  wiski_ids        = "SS92F014"
)
} # }
```
