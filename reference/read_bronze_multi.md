# Read Bronze data for multiple gauges

Calls
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
for each supplied `gauge_id` and returns the results as a named list.
Gauges that fail (e.g. no Bronze data exists) are skipped with a warning
rather than stopping the whole call.

## Usage

``` r
read_bronze_multi(root, gauge_ids, data_type, ...)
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
  [`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
  (e.g. `supplier_code`, `start`, `end`).

## Value

A named list of S7 `FlodeHydroData` objects, one per successfully read
gauge. Names match `gauge_ids`. Gauges with no data are omitted.

## Details

Gauges are read one after another with identical arguments, so a single
`start`, `end`, `supplier_code`, `category` and `trace` applies to all
of them. Every failure becomes a warning, including the error raised
when a gauge holds several series and no `trace` was given; check
`names(result)` against `gauge_ids` to find what was skipped. If every
gauge fails the result is an empty list, not an error. Only an empty
`gauge_ids` stops the call.

## Examples

``` r
if (FALSE) { # \dontrun{
objs <- read_bronze_multi("data/hydro", c("SS92F014", "SS92F015"), "P",
                          start = "2023-01-01")
objs[["SS92F014"]]
} # }
```
