# S7 class for daily potential evaporation readings

Wraps daily PE values sourced directly from an external PE dataset (e.g.
CEH CHESS-PE, MORECS). Units are typically mm/day.

## Usage

``` r
FlodePotEvap_Daily(
  readings,
  source_name = NA_character_,
  from_date = NA_character_,
  to_date = NA_character_
)
```

## Arguments

- readings:

  A `data.table` with columns `dateTime` (POSIXct), `date` (Date),
  `value` (numeric, mm/day), and optionally any additional columns
  present in the source (e.g. `quality`).

- source_name:

  Character. Origin of the PE data. Default `NA`.

- from_date, to_date:

  Data range: a `"YYYY-MM-DD"` string, a `Date` or a `POSIXct` (taken as
  the date it shows in its own time zone). Stored as a `"YYYY-MM-DD"`
  string. Default `NA`. Other strings (for example `"01/02/2020"`, which
  is ambiguous, or `"2020-02-30"`) are an error.

## Value

A `FlodePotEvap_Daily` S7 object.

## Details

The constructor checks that `readings` is a table, fixes `period_name`,
and computes `n_rows` and `created_at` (the construction time).
Validation requires `dateTime` (`POSIXct`), `date` (`Date`) and `value`
(numeric), and a length-one `source_name` (`NA` is accepted). Extra
columns are kept; units, sorting, spacing and agreement between `date`
and `dateTime` are not checked, and `from_date` / `to_date` are labels
only.
[`generate_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/generate_pe_sine.md)
returns this class, and
[`disagg_to_15min()`](https://jonpaynea.github.io/reach.io/reference/disagg_to_15min.md)
converts it to
[FlodePotEvap_15min](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_15min.md).

## Additional properties

- `@period_name`:

  Always `"daily"`.

- `@n_rows`:

  Total reading rows.

- `@created_at`:

  POSIXct timestamp of object construction.
