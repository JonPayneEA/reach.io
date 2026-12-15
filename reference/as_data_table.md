# Extract the readings data.table from a FlodeHydroData object

`as_data_table()` is an S7 generic. Returns the inner `data.table` from
any `FlodeHydroData`- or `FlodePotEvapData`-derived object for direct
use with `data.table` or `arrow` without touching `@readings`.

## Usage

``` r
as_data_table(x, ...)
```

## Arguments

- x:

  A
  [FlodeRainfall_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_Daily.md),
  [FlodeRainfall_15min](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_15min.md),
  [FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md),
  [FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md),
  [FlodeLevel_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_Daily.md),
  [FlodeLevel_15min](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_15min.md),
  [FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md),
  [FlodePotEvap_Hourly](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Hourly.md),
  or
  [FlodePotEvap_15min](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_15min.md)
  object.

- ...:

  Additional arguments for methods (currently unused).

## Value

A `data.table` of readings.

## Details

The table returned is the one stored in the object, not a copy, so
changing it by reference (`:=`,
[`set()`](https://rdrr.io/pkg/data.table/man/assign.html),
[`setorder()`](https://rdrr.io/pkg/data.table/man/setorder.html)) also
changes the object. Take
[`data.table::copy()`](https://rdrr.io/pkg/data.table/man/copy.html)
first if the object must stay intact;
[`as_long()`](https://jonpaynea.github.io/reach.io/reference/as_long.md)
returns a copy. Methods exist for the hydrometric and potential
evaporation classes only.

## Examples

``` r
if (FALSE) { # \dontrun{
result <- download_hydrology("flow", "2022-01-01", "2022-12-31",
                             wiski_ids = "SS92F014")
dt <- as_data_table(result$flow)
} # }
```
