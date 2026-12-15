# S7 class for daily water level readings

Wraps daily water level readings from
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md).
Typical units: mAOD or mASD. Multiple value types (min, max,
instantaneous) may be present depending on the `value_type` argument
used when downloading.

## Usage

``` r
FlodeLevel_Daily(readings, from_date = NA_character_, to_date = NA_character_)
```

## Arguments

- readings:

  A `data.table` with columns `dateTime` (POSIXct), `date` (Date),
  `value` (numeric, m), `measure_notation` (character), and optionally
  `quality` and `completeness`.

- from_date, to_date:

  Requested date range: a `"YYYY-MM-DD"` string, a `Date` or a `POSIXct`
  (taken as the date it shows in its own time zone). Stored as a
  `"YYYY-MM-DD"` string. Default `NA`. Other strings (for example
  `"01/02/2020"`, which is ambiguous, or `"2020-02-30"`) are an error.

## Value

A `FlodeLevel_Daily` S7 object.

## Details

Construction and validation are as for
[FlodeRainfall_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_Daily.md).
Stage is stored as supplied: the vertical datum is neither recorded nor
checked. Use
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
to convert to flow.

## Additional properties

- `@parameter`:

  Always `"level"`.

- `@period_name`:

  Always `"daily"`.

- `@n_measures`:

  Number of distinct measure notations.

- `@n_rows`:

  Total reading rows.

- `@downloaded_at`:

  POSIXct timestamp of object construction.
