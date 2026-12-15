# Set up the hydrometric data store directory structure

Creates the full directory tree for Bronze, Silver, Gold, and Register
storage. The structure follows the convention:

## Usage

``` r
setup_hydro_store(
  root,
  categories = list(hydrometric = list(suppliers = c("EA", "WISKI", "NRFA",
    "rating_curves"), data_types = c("Q", "H", "P")), radarH19 = list(suppliers = "MO",
    data_types = "P"), MOSES = list(suppliers = "MO", data_types = c("SM", "PE"))),
  gold_purposes = list(hydrometric = list(Q = c("FFA"), P = c("catchment_average"))),
  verbose = TRUE
)
```

## Arguments

- root:

  Character. Root directory for the data store, e.g.
  `"data/hydrometric"`.

- categories:

  Named list. Each name is a category (e.g. `"hydrometric"`,
  `"radarH19"`, `"MOSES"`). Each element is a named list with
  `suppliers` (character vector of supplier codes) and `data_types`
  (character vector of framework data type codes). Defaults to the
  standard set for the three default categories.

- gold_purposes:

  Named list. Top-level names are categories; each element is a named
  list mapping data type codes to a character vector of Gold purpose
  subdirectory names. Set to `NULL` to skip Gold purpose subdirectories.

- verbose:

  Logical. Print each directory as it is created. Default `TRUE`.

## Value

A `data.table` manifest with columns `path` and `created` (logical).
Returned invisibly.

## Details

`<tier>/<category>/<supplier>/<data_type>/`

where category is one of `"hydrometric"`, `"radarH19"`, or `"MOSES"`.

    <root>/
    ├── bronze/
    │   ├── hydrometric/
    │   │   ├── EA/Q/  EA/H/  EA/P/
    │   │   ├── WISKI/Q/  WISKI/H/
    │   │   └── NRFA/Q/
    │   ├── radarH19/
    │   │   └── MO/P/
    │   └── MOSES/
    │       └── MO/SM/  MO/PE/
    ├── silver/
    │   ├── hydrometric/Q/  hydrometric/H/  hydrometric/P/
    │   ├── radarH19/P/
    │   └── MOSES/SM/  MOSES/PE/
    ├── bronze/
    │   └── hydrometric/
    │       └── rating_curves/ratings/
    ├── silver/
    │   └── hydrometric/
    │       └── rating_curves/ratings/
    ├── gold/
    │   ├── hydrometric/
    │   │   ├── rating_curves/ratings/
    │   │   ├── Q/FFA/
    │   │   └── P/catchment_average/
    │   ├── radarH19/P/
    │   └── MOSES/SM/  MOSES/PE/
    └── register/

Safe to re-run on an existing store — existing directories are
untouched.

Only the tier, category, supplier and data-type folders are created. The
`<YYYY>` observation-year folders under Bronze are not made here: the
Bronze writers create them when data first lands (see
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
and
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)).
The `register/` folder is created, but the register CSV itself is only
created by the first provenance record.

How `categories` is applied:

- Bronze folders are made per supplier and data type, except that the
  `NRFA` supplier only gets `Q` (it carries flow only), whatever
  `data_types` says.

- Silver and Gold folders are made per data type, not per supplier.

- `gold_purposes` entries add `gold/<category>/<data_type>/<purpose>/`
  folders, and only for data types listed in that category's
  `data_types`.

- Rating folders (`<tier>/hydrometric/rating_curves/ratings/` in every
  tier) are created only when `"rating_curves"` is listed as a
  `hydrometric` supplier. It is not a data supplier, so no `<data_type>`
  folders are created for it (earlier versions made empty
  `bronze/hydrometric/rating_curves/{Q,H,P}/` folders as well).

The returned manifest has one row per directory considered, with
`created` `FALSE` for those that already existed, so it doubles as a
check of what a re-run changed. `verbose = FALSE` silences the
per-directory messages but not the closing summary.

Run this before
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md),
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
or
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
if you want the full tree up front. Their writers create what they need
on demand.

## Examples

``` r
if (FALSE) { # \dontrun{
# Standard setup — all three default categories
setup_hydro_store("data/hydrometric")

# Custom: hydrometric only, EA and WISKI sources, flow and level only
setup_hydro_store(
  "data/hydrometric",
  categories = list(
    hydrometric = list(
      suppliers  = c("EA", "WISKI"),
      data_types = c("Q", "H")
    )
  )
)
} # }
```
