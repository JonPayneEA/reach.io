# Fetch data from WISKI / KiWIS

**DRAFT — not yet operational.** The EA WISKI API is not currently
available. This function is implemented against the KiWIS REST API
specification (`getTimeseriesValues` endpoint) as documented in the
Kisters KiWIS QueryServices reference, and will be activated once the
endpoint is accessible. Calling it now raises an error.

## Usage

``` r
fetch_from_wiski(gauge_id, data_type, start_date, end_date)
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

## Value

A `data.table` conforming to the Bronze schema, or an empty `data.table`
if no data found.

## Details

When live, connection details will be read from environment variables
`WISKI_BASE_URL` and optionally `WISKI_API_KEY`.

Because the function stops before doing anything else, it makes no
network request and reads no environment variables today. A registry row
with `source_system = "WISKI"` therefore fails:
[`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
returns `NULL` with a warning under `on_error = "warn"`, and
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
and
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
record the gauge as `FAILED`. For WISKI data use
[`fetch_from_wiski_all()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_wiski_all.md)
(`source_system = "WISKI_ALL"`) or
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md).

The source below the [`stop()`](https://rdrr.io/r/base/stop.html) is the
intended KiWIS implementation and is kept unreachable (and excluded from
coverage) until the endpoint is available. One point to revisit when it
is activated: `gauge_id` is passed straight through as the KiWIS
`ts_id`, so it would have to be a time-series id rather than a station
number. (It already treats `end_date` as exclusive, like the rest of the
package, and records the series `period` in Bronze.)

## Examples

``` r
if (FALSE) { # \dontrun{
# Not yet operational — WISKI API endpoint not available
Sys.setenv(WISKI_BASE_URL = "https://wiski.example.com/KiWIS/KiWIS")
fetch_from_wiski("12345678", "level", "2020-01-01", "2020-12-31")
} # }
```
