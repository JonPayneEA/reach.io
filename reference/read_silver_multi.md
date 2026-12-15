# Read Silver data for multiple gauges

Calls
[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
for each supplied `gauge_id` and returns the results as a named list.
Gauges that fail (e.g. no Silver data exists) are skipped with a warning
rather than stopping the whole call.

## Usage

``` r
read_silver_multi(root, gauge_ids, data_type, ...)
```

## Arguments

- root:

  Character. Root of the data store.

- gauge_ids:

  Character vector. One or more site identifiers.

- data_type:

  Character. Framework data type code (`"Q"`, `"H"`, `"P"`).

- ...:

  Additional arguments passed to
  [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  (e.g. `start`, `end`, `min_quality`).

## Value

A named list of S7 `FlodeHydroData` objects, one per successfully read
gauge. Names match `gauge_ids`. Gauges with no data are omitted.

## Details

Gauges are read sequentially with identical arguments, so one `start`,
`end` and `min_quality` applies to all of them. Every failure, including
a gauge whose rows all fail the quality filter, becomes a warning, so
compare `names(result)` with `gauge_ids` to see what was skipped. If
every gauge fails the result is an empty list rather than an error; only
an empty `gauge_ids` stops the call. For raw, un-flagged data use
[`read_bronze_multi()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_multi.md).

## Examples

``` r
if (FALSE) { # \dontrun{
objs <- read_silver_multi("data/hydro", c("39001", "39002"), "Q",
                          start = "2024-01-01", min_quality = 3L)
objs[["39001"]]
} # }
```
