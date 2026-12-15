# Generate a synthetic daily PE series from sine curve parameters

Produces a daily PE time series over a specified date range using the
standard annual sine model: \$\$PE(t) = \max\bigl(0,\\ B + A
\sin\\\left(\frac{2\pi}{365.25}(doy - \phi)\right)\bigr)\$\$ Values are
clamped to zero so physically impossible negative PE is never returned.

## Usage

``` r
generate_pe_sine(B, A, phi, start, end, as_s7 = TRUE)
```

## Arguments

- B:

  Numeric. Annual mean PE (mm day\\^{-1}\\).

- A:

  Numeric. Amplitude (mm day\\^{-1}\\).

- phi:

  Numeric. Phase offset: the day of year at which the curve rises
  through `B` (peak PE is about 91 days later, so about 81 for a UK-like
  mid-June peak).

- start:

  Date or character (`"YYYY-MM-DD"`). Start of the output series
  (inclusive).

- end:

  Date or character (`"YYYY-MM-DD"`). End of the output series
  (inclusive).

- as_s7:

  Logical. If `TRUE` (default), wrap the result in a
  [FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md)
  S7 object with `source_name = "sine_curve"`. If `FALSE`, return a
  plain `data.table` with columns `date` and `pe`.

## Value

A
[FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md)
S7 object (when `as_s7 = TRUE`) or a `data.table` with columns `date`
(Date) and `pe` (numeric, mm day\\^{-1}\\) (when `as_s7 = FALSE`).

## Details

The series is daily from `start` to `end` inclusive, using the same
day-of-year (1 to 366) and 365.25-day period as
[`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md),
so parameters fitted there reproduce the same curve here. Because
negative values are clamped to zero, a series with `A > B` has a mean
above `B` and does not round-trip exactly through
[`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md).

With `as_s7 = TRUE` the readings table has columns `dateTime` (midnight
UTC of each date), `date` and `value`; with `as_s7 = FALSE` the same
numbers come back as `date` and `pe`. `from_date` / `to_date` on the S7
object are the requested range. Nothing is written to disk. Use
[`disagg_to_15min()`](https://jonpaynea.github.io/reach.io/reference/disagg_to_15min.md)
on the S7 result for a finer timestep.

## Examples

``` r
# Generate 5 years of synthetic PE from fitted parameters
params <- list(B = 2.5, A = 2.0, phi = 172)
pe_obj <- generate_pe_sine(params$B, params$A, params$phi,
                           start = "2010-01-01", end = "2014-12-31")
pe_obj  # FlodePotEvap_Daily S7 object
#> <reach.io::FlodePotEvap_Daily>
#> Slots (@):
#>   @source_name    sine_curve
#>   @period_name    daily
#>   @from_date      2010-01-01
#>   @to_date        2014-12-31
#>   @n_rows         1,826
#>   @created_at     2026-12-15 14:21:32 UTC
#>   @readings       data.table [1,826 × 3]
#>       $dateTime                POSIXct
#>       $date                    Date
#>       $value                   numeric

# Plain data.table output
dt <- generate_pe_sine(2.5, 2.0, 172,
                       start = "2020-01-01", end = "2020-12-31",
                       as_s7 = FALSE)
head(dt)
#>          date       pe
#>        <Date>    <num>
#> 1: 2020-01-01 2.102704
#> 2: 2020-01-02 2.069045
#> 3: 2020-01-03 2.035514
#> 4: 2020-01-04 2.002120
#> 5: 2020-01-05 1.968874
#> 6: 2020-01-06 1.935785
```
