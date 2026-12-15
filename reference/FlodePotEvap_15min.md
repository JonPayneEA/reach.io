# S7 class for 15-minute potential evaporation (calculated)

Wraps 15-minute PE values that have been **disaggregated** from a
coarser timestep via
[`disagg_to_15min()`](https://jonpaynea.github.io/reach.io/reference/disagg_to_15min.md).
This class is not intended to be constructed directly; use
[`disagg_to_15min()`](https://jonpaynea.github.io/reach.io/reference/disagg_to_15min.md)
instead.

## Usage

``` r
FlodePotEvap_15min(
  readings,
  source_name = NA_character_,
  from_date = NA_character_,
  to_date = NA_character_,
  disagg_method = NA_character_
)
```

## Arguments

- readings:

  A `data.table` with columns `dateTime` (POSIXct), `date` (Date),
  `value` (numeric, mm/15min).

- source_name:

  Character. Inherited from the parent object. Default `NA`.

- from_date, to_date:

  Data range: a `"YYYY-MM-DD"` string, a `Date` or a `POSIXct` (taken as
  the date it shows in its own time zone). Stored as a `"YYYY-MM-DD"`
  string. Default `NA`. Other strings (for example `"01/02/2020"`, which
  is ambiguous, or `"2020-02-30"`) are an error.

- disagg_method:

  Character. How disaggregation was performed. One of `"uniform_hourly"`
  or `"uniform_daily"`. Default `NA`.

## Value

A `FlodePotEvap_15min` S7 object.

## Details

Validation runs the parent checks (as for
[FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md))
and then requires `disagg_method` to be `"uniform_hourly"` or
`"uniform_daily"`. The constructor's default of `NA` fails that check,
so building one directly means naming a method;
[`disagg_to_15min()`](https://jonpaynea.github.io/reach.io/reference/disagg_to_15min.md)
does this for you. `is_calculated` is set to `TRUE` by the constructor
and is not an argument, so the check on it only matters if the slot is
overwritten later with `@<-`.

## Additional properties

- `@period_name`:

  Always `"15min"`.

- `@n_rows`:

  Total reading rows.

- `@created_at`:

  POSIXct timestamp of object construction.

- `@is_calculated`:

  Logical. Always `TRUE` — 15-min PE is never sourced directly; it is
  always derived.
