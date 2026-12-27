# S7 class for daily river flow readings

Wraps daily mean flow readings from
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md).
Typical units: m3/s. One row per day per measure.

## Usage

``` r
FlodeFlow_Daily(readings, from_date = NA_character_, to_date = NA_character_)
```

## Arguments

- readings:

  A `data.table` with columns `dateTime` (POSIXct), `date` (Date),
  `value` (numeric, m3/s), `measure_notation` (character), and
  optionally `quality` and `completeness`.

- from_date, to_date:

  Requested date range: a `"YYYY-MM-DD"` string, a `Date` or a `POSIXct`
  (taken as the date it shows in its own time zone). Stored as a
  `"YYYY-MM-DD"` string. Default `NA`. Other strings (for example
  `"01/02/2020"`, which is ambiguous, or `"2020-02-30"`) are an error.

## Value

A `FlodeFlow_Daily` S7 object.

## Details

Construction and validation are as for
[FlodeRainfall_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_Daily.md).
Flow rated from level by `reach.rate::rate_level()` carries extra
columns, such as `extrapolated`, which are kept and not validated.

## Additional properties

- `@parameter`:

  Always `"flow"`.

- `@period_name`:

  Always `"daily"`.

- `@n_measures`:

  Number of distinct measure notations.

- `@n_rows`:

  Total reading rows.

- `@downloaded_at`:

  POSIXct timestamp of object construction.
