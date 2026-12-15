# Add hydrological year columns to a data.table

Adds two integer columns to a `data.table` in place:

- `hydro_year`:

  The hydrological year (Oct–Sep). Observations on or after 1 October
  are assigned to the following calendar year — e.g. a date of
  2023-10-15 gets `hydro_year = 2024`.

- `hydro_year_day`:

  Day number within the hydrological year, where 1 October = day 1. Leap
  years are handled correctly via `Date` arithmetic, so a leap
  hydrological year (one that contains 29 February) has 366 days.

## Usage

``` r
add_hydro_year(dt, date_col = "dateTime")
```

## Arguments

- dt:

  A `data.table`.

- date_col:

  Character scalar. Name of the column containing date or datetime
  values. Defaults to `"dateTime"`. The column may be `POSIXct`,
  `POSIXlt`, or `Date`; it is coerced to `Date` internally.

## Value

`dt`, invisibly, with `hydro_year` and `hydro_year_day` columns added
(or overwritten if they already exist).

## Details

The function modifies `dt` by reference (data.table semantics) and
returns it invisibly, so it can be chained: `add_hydro_year(dt)[]`.

Only the calendar date is used: the time of day is discarded, so every
reading on one date gets the same `hydro_year` and `hydro_year_day`.
`POSIXct` input is converted with
[`as.Date()`](https://rdrr.io/r/base/as.Date.html), which reads it in
UTC unless told otherwise, so a timestamp is labelled by its UTC date.
If the hydrological day should follow local time, convert to `Date` in
the required time zone before calling.

Missing dates are not supported: remove or fill them first (depending on
where it sits, a missing date can make
[`as.Date()`](https://rdrr.io/r/base/as.Date.html) fail inside the
function).

Existing `hydro_year` / `hydro_year_day` columns are replaced without
warning. Because `dt` is modified by reference, the caller's table
changes even when the return value is not assigned; take
[`data.table::copy()`](https://rdrr.io/pkg/data.table/man/copy.html)
first to keep the original intact.

## Examples

``` r
library(data.table)
#> 
#> Attaching package: ‘data.table’
#> The following object is masked from ‘package:base’:
#> 
#>     %notin%
dt <- data.table(
  dateTime = as.POSIXct(c("2023-09-30", "2023-10-01", "2024-09-30"), tz = "UTC")
)
add_hydro_year(dt)
# hydro_year:     2023, 2024, 2024
# hydro_year_day:  365,    1,  366  (2024 is a leap hydro year)
```
