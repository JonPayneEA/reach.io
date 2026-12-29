# First and last reading of a measure

Asks the EA Hydrology API when each measure's record starts and ends,
without downloading the record between. A record still running ends
about now.

## Usage

``` r
record_span(measure_notation)
```

## Arguments

- measure_notation:

  Character. One or more measure notations, as in the `measure_notation`
  column of
  [`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md).

## Value

A data.table with a row for each notation, in the order given:
`measure_notation`, and `first` and `last`, the times of its first and
last readings (POSIXct, GMT). They are missing where the API has no
readings.

## See also

[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md),
[`fetch_readings()`](https://jonpaynea.github.io/reach.io/reference/fetch_readings.md)

## Examples

``` r
if (FALSE) { # \dontrun{
stns <- find_stations(wiski_ids = "S11512_FW")
record_span(stns[parameter == "flow" & period == 900, measure_notation])
} # }
```
