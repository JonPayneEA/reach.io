# S7 class for daily rainfall readings

Wraps daily cumulative rainfall readings from
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md).
Typical units: mm. One row per day per measure.

## Usage

``` r
FlodeRainfall_Daily(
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

A `FlodeRainfall_Daily` S7 object.

## Details

The constructor first checks that `readings` is a table (anything else
is an immediate error), then fills in the properties: `parameter` and
`period_name` are fixed by the class (they are not arguments), and
`n_rows`, `n_measures` and `downloaded_at` are computed at construction.
`downloaded_at` is the time the object was built, not the original
download time, so an object read back with
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
carries the read time.

Validation requires columns `dateTime` (`POSIXct`), `date` (`Date`),
`value` (numeric) and `measure_notation` (character); extra columns such
as `quality` are kept untouched. It does not check that `date` agrees
with `dateTime`, that rows are sorted or unique, that the spacing
matches the period, or the units. `n_rows` and `n_measures` are not
recomputed if `@readings` is replaced later. All six hydrometric classes
share these rules.

## Additional properties

- `@parameter`:

  Always `"rainfall"`.

- `@period_name`:

  Always `"daily"`.

- `@n_measures`:

  Number of distinct measure notations.

- `@n_rows`:

  Total reading rows.

- `@downloaded_at`:

  POSIXct timestamp of object construction.
