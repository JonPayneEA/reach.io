# Fetch data from a WISKI .all export file

Locates the `.all` file for a gauge under `WISKI_ALL_ROOT`, runs
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
into a temporary store, and returns the resulting Bronze-schema data for
the requested data type and date range. The file root is read from the
environment variable `WISKI_ALL_ROOT`. Within that root, files are
expected at:

    <WISKI_ALL_ROOT>/<gauge_id>.all

## Usage

``` r
fetch_from_wiski_all(
  gauge_id,
  data_type,
  start_date,
  end_date,
  on_error = c("warn", "stop")
)
```

## Arguments

- gauge_id:

  Character. Gauge identifier matching `gauge_id` in the registry, and
  the station number embedded in the `.all` file.

- data_type:

  Character. Parameter type: `"flow"`, `"level"`, or `"rainfall"`. A
  `.all` file carries all parameters for a station together; this
  selects which to return.

- start_date:

  Character. Start date (inclusive) in `"YYYY-MM-DD"` format.

- end_date:

  Character. End date (**exclusive**) in `"YYYY-MM-DD"` format.

- on_error:

  Character. `"warn"` (default) gives a warning and an empty result when
  the `.all` file is missing or holds no series of the requested type;
  `"stop"` raises an error instead, which
  [`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
  passes down so the orchestrators log such a gauge as `FAILED` rather
  than `EMPTY`.

## Value

A `data.table` conforming to the Bronze schema (`timestamp`, `value`,
`supplier_flag`, `dataset_id`, `site_id`, `data_type`, `period`),
filtered to the requested date range. A station with several series of
the requested type (e.g. upstream and downstream stage) returns all of
them, distinguished by `dataset_id`. Returns an empty `data.table` if no
file or matching series is found.

## Details

Set the root path before use:

    Sys.setenv(WISKI_ALL_ROOT = "/mnt/wiski/exports")

The whole `.all` file is parsed on every call, so for large exports
prefer
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
once rather than fetching gauge by gauge.

This is the `WISKI_ALL` branch of
[`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md).
The file is ingested into a throwaway store with
`category = "hydrometric"` and the default `tz = "UTC"` (neither can be
set from the registry), so the provenance rows it writes go to that
temporary register and nothing is added to your real register or Bronze
store. Every station and parameter in the file is ingested, not only the
requested ones; only the requested `data_type` is read back. The store
is deleted when the function exits.

The date filter is half-open, `[start_date, end_date)`, with both dates
read as UTC midnight.

A missing file only produces a warning and an empty result. Through
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
or
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
(which call
[`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
with `on_error = "stop"`) that is therefore logged as `EMPTY`, not
`FAILED`; a missing `WISKI_ALL_ROOT`, an unsupported `data_type` or a
parsing error is an error and is logged `FAILED`. An empty result also
occurs when the file holds no series of the requested type.

## Examples

``` r
if (FALSE) { # \dontrun{
Sys.setenv(WISKI_ALL_ROOT = "/mnt/wiski/exports")
fetch_from_wiski_all("2723TH", "flow", "2010-01-01", "2013-01-01")
} # }
```
