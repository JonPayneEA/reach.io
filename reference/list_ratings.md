# List saved rating curve versions from the governance register

Reads `<root>/register/rating_register.csv` and prints a summary of
stored versions. Optionally filtered to one or more sites.

## Usage

``` r
list_ratings(root, site_id = NULL, tier = NULL)
```

## Arguments

- root:

  Character. Root of the data store.

- site_id:

  Character vector or `NULL`. Filter to specific site(s). `NULL`
  (default) shows all sites.

- tier:

  Character vector or `NULL`. Filter to one or more tiers (`"bronze"`,
  `"silver"`, `"gold"`). `NULL` (default) shows all tiers.

## Value

The register `data.table`, invisibly.

## Details

Only the register is read (not the Parquet), so the listing shows what
was recorded at save time, including each version's `status`:
`"Superseded"` rows stay listed. Filters are exact any-of matches. If
the register is missing, or nothing matches, a message (not an error) is
issued and an empty table is returned.

The printed table is a condensed view (identity, validity, provenance
and note columns; `file_path` and any other columns are left out), but
the invisibly returned value is the complete filtered register. Column
types here come from
[`fread()`](https://rdrr.io/pkg/data.table/man/fread.html) autodetection
(`version` is integer), unlike
[`save_rating()`](https://jonpaynea.github.io/reach.io/reference/save_rating.md),
which reads the register as text. Related:
[`save_rating()`](https://jonpaynea.github.io/reach.io/reference/save_rating.md),
[`load_rating()`](https://jonpaynea.github.io/reach.io/reference/load_rating.md).

## Examples

``` r
if (FALSE) { # \dontrun{
list_ratings("data/hydro")
list_ratings("data/hydro", site_id = "510310")
list_ratings("data/hydro", tier = "gold")
list_ratings("data/hydro", site_id = "510310", tier = c("silver", "gold"))
} # }
```
