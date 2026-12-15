# Map a source_system value to a supplier code

Converts the `source_system` column values used in the gauge registry to
the EA-standard supplier codes used in dataset IDs.

## Usage

``` r
source_to_supplier(source_system)
```

## Arguments

- source_system:

  Character vector. One or more `source_system` values from the gauge
  registry.

## Value

Character vector of supplier codes, NA for unrecognised values.

## Details

A plain lookup in the internal supplier table: `"HDE"` maps to `"EA"`,
and both `"WISKI"` and `"WISKI_ALL"` map to `"WISKI"`. The orchestrators
([`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md),
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md))
treat `NA` as an error so that an unrecognised `source_system` cannot
create a stray supplier directory; check for it yourself if you call
this directly. Lookup is exact and case-sensitive.

## Examples

``` r
source_to_supplier("HDE")     # "EA"
#> [1] "EA"
source_to_supplier("WISKI")   # "WISKI"
#> [1] "WISKI"
```
