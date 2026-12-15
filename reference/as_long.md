# Reshape a FlodeHydroData object to long format

`as_long()` is an S7 generic. Adds a `parameter` column and reorders so
results from multiple parameter objects can be combined with
[`rbind()`](https://rdrr.io/r/base/cbind.html).

## Usage

``` r
as_long(x, ...)
```

## Arguments

- x:

  A
  [FlodeRainfall_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_Daily.md),
  [FlodeRainfall_15min](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_15min.md),
  [FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md),
  [FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md),
  [FlodeLevel_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_Daily.md),
  or
  [FlodeLevel_15min](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_15min.md)
  object.

- ...:

  Additional arguments for methods (currently unused).

## Value

A `data.table` with columns `parameter`, `measure_notation`, `date`,
`dateTime`, `value`, and any other columns present in the readings (e.g.
`quality`, `completeness`).

## Details

Works on a copy, so the object is unchanged. The `parameter` column
holds `"rainfall"`, `"flow"` or `"level"`. The first five columns are
`parameter`, `measure_notation`, `date`, `dateTime` and `value`; any
other columns follow in their original order. Binding results for
different parameters with [`rbind()`](https://rdrr.io/r/base/cbind.html)
needs identical columns, so use
[`data.table::rbindlist()`](https://rdrr.io/pkg/data.table/man/rbindlist.html)
with `fill = TRUE` if some carry extras (for example `doubtful` from
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)).
No method exists for potential evaporation objects.

## Examples

``` r
if (FALSE) { # \dontrun{
result <- download_hydrology(c("flow", "level"), "2022-01-01", "2022-12-31",
                             wiski_ids = "SS92F014")
combined <- rbind(as_long(result$flow), as_long(result$level))
} # }
```
