# Disaggregate potential evaporation to 15-minute intervals

`disagg_to_15min()` is an S7 generic. Converts a
[FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md)
or
[FlodePotEvap_Hourly](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Hourly.md)
object to a
[FlodePotEvap_15min](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_15min.md)
object using uniform disaggregation:

## Usage

``` r
disagg_to_15min(x, ...)
```

## Arguments

- x:

  A
  [FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md)
  or
  [FlodePotEvap_Hourly](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Hourly.md)
  object.

- ...:

  Additional arguments for methods (currently unused).

## Value

A
[FlodePotEvap_15min](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_15min.md)
object whose readings contain columns `dateTime` (POSIXct), `date`
(Date), and `value` (numeric).

## Details

- **From hourly**: each hourly value is divided equally across four
  consecutive 15-minute intervals (method `"uniform_hourly"`).

- **From daily**: each daily value is divided equally across 96
  consecutive 15-minute intervals (method `"uniform_daily"`).

Values are assumed to represent totals (e.g. mm) and are split
proportionally. If your values are rates (mm/hr), convert to totals
first.

The hourly method treats each `dateTime` as the start of its hour and
adds offsets of 0, 15, 30 and 45 minutes. The daily method builds 96
steps of 15 minutes from the start of each `date` (not from `dateTime`),
in the time zone of the `dateTime` column (UTC if none is recorded); the
fixed 96 steps assume 24-hour days, so a time zone with daylight saving
would not line up on changeover days. In both cases `date` is recomputed
from the new `dateTime`, other columns are repeated on every
sub-interval, `NA` values stay `NA`, and the sub-interval values sum to
the original value. `source_name`, `from_date` and `to_date` are carried
over, `created_at` is the time of conversion, and the input object is
not modified. Each input row expands in place, so sorted input stays
sorted.

## Examples

``` r
if (FALSE) { # \dontrun{
pe_hr  <- FlodePotEvap_Hourly(readings = hourly_dt, source_name = "CHESS-PE")
pe_15m <- disagg_to_15min(pe_hr)
} # }
```
