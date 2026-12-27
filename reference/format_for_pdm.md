# Format a time series for PDM for PCs software

Reshapes a `data.table` (or `data.frame`) containing a `dateTime` and
`value` column into the column layout expected by the PDM for PCs
rainfall-runoff modelling software:

## Usage

``` r
format_for_pdm(dt, measure = c("rainfall", "flow", "level"), tz = "GMT")
```

## Arguments

- dt:

  A `data.table` or `data.frame` with at least two columns: `dateTime`
  (POSIXct) and `value` (numeric).

- measure:

  Character. One of `"rainfall"`, `"flow"`, or `"level"`. Names the data
  column in the output.

- tz:

  Character. Time zone used when decomposing `dateTime` into its
  components. Defaults to `"GMT"`.

## Value

A plain `data.frame` (not a `data.table`) with columns `year`, `month`,
`day`, `hour`, `minute`, `second`, and `<measure>`.

## Details

`year | month | day | hour | minute | second | <measure>`

The measure column is named `"rainfall"`, `"flow"`, or `"level"`
according to the `measure` argument.

Rows are reshaped one-for-one and in the order given: nothing is sorted,
de-duplicated, gap-filled or unit-converted, and `value` is passed
through untouched (including `NA`). Any other columns in `dt` are
dropped. The date-time components are expressed in `tz`, so supply the
zone the model expects; the default `"GMT"` has no daylight-saving
shift, which avoids duplicated or missing local hours in the output.
Seconds are truncated to whole numbers. Nothing is written to disk; to
take data from the store first use
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md),
and see
[`format_for_fmp()`](https://jonpaynea.github.io/reach.io/reference/format_for_fmp.md)
for the Flood Modeller equivalent.

## Examples

``` r
library(data.table)
#> 
#> Attaching package: ‘data.table’
#> The following object is masked from ‘package:base’:
#> 
#>     %notin%
dt <- data.table(
  dateTime = as.POSIXct("2024-03-15 09:30:00", tz = "GMT"),
  value    = 2.5
)
format_for_pdm(dt, "rainfall")
#>   year month day hour minute second rainfall
#> 1 2024     3  15    9     30      0      2.5
```
