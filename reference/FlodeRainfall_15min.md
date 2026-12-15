# S7 class for 15-minute rainfall readings

Wraps 15-minute cumulative rainfall readings from
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md).
Typical units: mm. One row per 15-minute interval per measure.

## Usage

``` r
FlodeRainfall_15min(
  readings,
  from_date = NA_character_,
  to_date = NA_character_
)
```

## Arguments

- readings:

  A `data.table` with columns `dateTime` (POSIXct), `date` (Date),
  `value` (numeric, mm), `measure_notation` (character), and optionally
  `quality` and `completeness`.

- from_date, to_date:

  Requested date range: a `"YYYY-MM-DD"` string, a `Date` or a `POSIXct`
  (taken as the date it shows in its own time zone). Stored as a
  `"YYYY-MM-DD"` string. Default `NA`. Other strings (for example
  `"01/02/2020"`, which is ambiguous, or `"2020-02-30"`) are an error.

## Value

A `FlodeRainfall_15min` S7 object.

## Details

Construction and validation are as for
[FlodeRainfall_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_Daily.md).
Nothing checks that the rows really are 15 minutes apart: the class only
labels `period_name`.

## Additional properties

- `@parameter`:

  Always `"rainfall"`.

- `@period_name`:

  Always `"15min"`.

- `@n_measures`:

  Number of distinct measure notations.

- `@n_rows`:

  Total reading rows.

- `@downloaded_at`:

  POSIXct timestamp of object construction.
