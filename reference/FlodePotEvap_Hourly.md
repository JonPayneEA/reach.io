# S7 class for hourly potential evaporation readings

Wraps hourly PE values sourced directly from an external PE dataset.
Units are typically mm/hr. One row per hour.

## Usage

``` r
FlodePotEvap_Hourly(
  readings,
  source_name = NA_character_,
  from_date = NA_character_,
  to_date = NA_character_
)
```

## Arguments

- readings:

  A `data.table` with columns `dateTime` (POSIXct), `date` (Date),
  `value` (numeric, mm/hr), and optionally any additional columns
  present in the source.

- source_name:

  Character. Origin of the PE data. Default `NA`.

- from_date, to_date:

  Data range: a `"YYYY-MM-DD"` string, a `Date` or a `POSIXct` (taken as
  the date it shows in its own time zone). Stored as a `"YYYY-MM-DD"`
  string. Default `NA`. Other strings (for example `"01/02/2020"`, which
  is ambiguous, or `"2020-02-30"`) are an error.

## Value

A `FlodePotEvap_Hourly` S7 object.

## Details

Construction and validation are as for
[FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md).
Nothing checks that the rows are one hour apart.
[`disagg_to_15min()`](https://jonpaynea.github.io/reach.io/reference/disagg_to_15min.md)
converts this class to
[FlodePotEvap_15min](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_15min.md),
treating each value as an hourly total.

## Additional properties

- `@period_name`:

  Always `"hourly"`.

- `@n_rows`:

  Total reading rows.

- `@created_at`:

  POSIXct timestamp of object construction.
