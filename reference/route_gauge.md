# Route a single gauge fetch to the correct source system

Reads the `source_system` field of a one-row registry `data.table` and
dispatches to
[`fetch_from_hde()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_hde.md),
[`fetch_from_wiski()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_wiski.md),
or
[`fetch_from_wiski_all()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_wiski_all.md).

## Usage

``` r
route_gauge(gauge_row, start_date, end_date, on_error = c("warn", "stop"))
```

## Arguments

- gauge_row:

  A one-row `data.table` from the gauge registry. Must contain columns
  `gauge_id`, `source_system`, and `data_type`.

- start_date:

  Character. Start date in `"YYYY-MM-DD"` format.

- end_date:

  Character. End date (**exclusive**) in `"YYYY-MM-DD"` format.

- on_error:

  Character. `"warn"` (default) returns `NULL` with a warning when the
  fetch fails; `"stop"` re-raises the error.

## Value

A `data.table` conforming to the Bronze schema (empty if no data was
found), or `NULL` if the fetch failed and `on_error = "warn"`.

## Details

With the default `on_error = "warn"`, fetch errors are caught and `NULL`
is returned with a warning, which suits interactive use. Orchestrators
such as
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
use `on_error = "stop"` so that a failed fetch is recorded as `FAILED`
rather than being mistaken for an empty response.

To add a new source system: write a `fetch_from_<n>()` function
returning the Bronze schema, add a case to the
[`switch()`](https://rdrr.io/r/base/switch.html) below, update
`VALID_SOURCES` in `package.R`, and re-run
[`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md).

- **Dispatch.** `source_system` selects the client (`"HDE"`, `"WISKI"`
  or `"WISKI_ALL"`); any other value raises
  `No client for source_system`, which is then handled according to
  `on_error` like any fetch error. `gauge_id` and `data_type` are passed
  through unchanged along with the dates, so `end_date` keeps the
  package-wide exclusive meaning. Pass exactly one row, such as
  `registry_dt[gauge_id == "39001"]`; a multi-row input fails inside
  [`switch()`](https://rdrr.io/r/base/switch.html) and is handled as a
  fetch error.

- **Errors versus empty data.** An empty `data.table` is a normal result
  (the source had nothing) and is returned as is, whereas an error is a
  failure. With `on_error = "warn"` a failure comes back as `NULL`,
  which a caller that treats `NULL` and empty alike would read as "no
  data" (the orchestrators would log `EMPTY`). Batch workflows should
  therefore use `"stop"` and record the failure, as
  [`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
  and
  [`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
  do. The re-raised error is prefixed with the gauge ID and drops the
  original call.

- **Warnings are not errors.** Problems the clients report as warnings
  (for example an unknown gauge in
  [`fetch_from_hde()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_hde.md))
  are not intercepted here and do not trigger `on_error`. A failed HDE
  chunk is handled separately: `on_error` is passed down, so with
  `"stop"` it becomes an error here.

- **Side effects.** None of its own: the network or file access is done
  by the chosen client, and the result is not written to Bronze here.
  [`fetch_from_wiski()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_wiski.md)
  always errors at present.

## Examples

``` r
if (FALSE) { # \dontrun{
registry_dt <- data.table::as.data.table(
  arrow::read_parquet(
    "data/hydrometric/register/gauge_registry.parquet"
  )
)
dt <- route_gauge(registry_dt[gauge_id == "39001"],
                  start_date = "2020-01-01",
                  end_date   = "2021-01-01")
} # }
```
