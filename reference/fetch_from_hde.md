# Fetch data from the EA Hydrology Data Explorer (HDE)

Calls the EA Hydrology API for a single gauge and returns readings
normalised to the Bronze Parquet schema. Resolves the station and
measure notation via
[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md),
selecting the measure that matches `PARAMETER_CONFIG` (e.g. 15-minute
instantaneous flow), then fetches readings in annual chunks via
[`fetch_readings()`](https://jonpaynea.github.io/reach.io/reference/fetch_readings.md).

## Usage

``` r
fetch_from_hde(
  gauge_id,
  data_type,
  start_date,
  end_date,
  on_error = c("warn", "stop")
)
```

## Arguments

- gauge_id:

  Character. WISKI ID for HDE-sourced gauges.

- data_type:

  Character. Parameter: `"flow"`, `"level"`, or `"rainfall"`.

- start_date:

  Character. Start date (inclusive) in `"YYYY-MM-DD"` format.

- end_date:

  Character. End date (**exclusive**) in `"YYYY-MM-DD"` format.

- on_error:

  Character. `"warn"` (default) turns problems into warnings and returns
  what was fetched (or an empty table); `"stop"` raises an error
  instead, for an unknown gauge, a missing measure, or (after all chunks
  have been tried) one or more failed chunks.

## Value

A `data.table` conforming to the Bronze schema (`timestamp`, `value`,
`supplier_flag`, `dataset_id`, `site_id`, `data_type`), or an empty
`data.table` if no data found.

## Details

- **Fixed resolution.** The measure is chosen from `PARAMETER_CONFIG`
  (its `default_period`, plus `value_type` where one is set), so this
  function cannot be pointed at a different resolution, such as daily
  means; use
  [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
  for that. If more than one measure matches, the first returned by the
  API is used without warning.

- **Requests.** One station lookup
  ([`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)),
  then one readings request per annual chunk from
  [`make_date_chunks()`](https://jonpaynea.github.io/reach.io/reference/make_date_chunks.md),
  with a one second pause after every chunk. Nothing is written to disk:
  the caller (for example
  [`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
  or
  [`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md),
  via
  [`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md))
  stores the result.

- **Missing data.** An unknown gauge, or a gauge with no matching
  measure, gives a warning (the latter lists the resolutions that do
  exist) and an empty `data.table` with `on_error = "warn"`; with
  `"stop"` it is an error, so an orchestrator records the gauge as
  `FAILED` rather than `EMPTY`. A chunk whose request fails is handled
  according to `on_error`: with `"warn"` (the default) each failure is a
  warning, the remaining chunks are still fetched and the data returned
  is incomplete; with `"stop"` all chunks are still attempted and then
  an error is raised naming the chunks that failed, so a partial series
  is never returned as if it were complete.
  [`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
  passes its own `on_error` through, which is how
  [`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
  and
  [`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
  record such a gauge as `FAILED`. Errors from the station lookup itself
  (for example an HTTP failure) are always raised.

- **Timestamps.** `timestamp` comes from the readings' `dateTime`. For
  daily aggregates that is midnight UTC; the time of occurrence of a
  daily maximum or minimum is not available from this endpoint. If no
  valid `dateTime` is present, the date-only `date` column is used
  instead, with a warning.

- **Bronze fields.** `supplier_flag` is the EA `quality` code, `site_id`
  is `gauge_id`, and `dataset_id` uses supplier code `"EA"` and today's
  date as the received date.

## Examples

``` r
if (FALSE) { # \dontrun{
fetch_from_hde("SS92F014", "flow", "2020-01-01", "2021-01-01")
} # }
```
