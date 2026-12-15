# Load rating curve(s) from the Gold calibration store

Reads the shared ratings Parquet, filters to `site_id`, and reconstructs
either one
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
(when `version` is specified) or a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md)
containing every stored version for that site (default).

## Usage

``` r
load_rating(site_id, root, tier = "gold", version = NULL)
```

## Arguments

- site_id:

  Character. Station identifier (must match the `station_id` used when
  the curve was saved).

- root:

  Character. Root of the data store.

- tier:

  Character. Tier to load from: `"bronze"`, `"silver"`, or `"gold"`
  (default).

- version:

  Integer or `NULL`. When `NULL` (default), all versions are loaded and
  returned as a
  [FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md)
  ordered by version number. When a specific integer is given, only that
  version is returned as a
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md).

## Value

A
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
(single version) or
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md)
(all versions).

## Details

The shared Parquet of the chosen tier is read in full and filtered to
`site_id`. The register is not consulted, so a version's `status`
(`"Active"` or `"Superseded"`) has no effect on what is loaded. Each
stored version is rebuilt through the
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
constructor, which re-validates it. A missing Parquet, an unknown site
and an unknown `version` are errors; nothing is printed.

With `version = NULL` all versions are returned as a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md),
whose validator requires non-overlapping validity windows. A window with
`valid_to = NA` is open-ended, so an earlier version saved without a
`valid_to` overlaps any later version that has a `valid_from`, and
loading fails with the set's overlap error. Give superseded versions a
closed window when saving them, or load them one at a time with
`version`. A version saved without `valid_from` loads, but cannot be
selected by
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
inside a set.

Related:
[`save_rating()`](https://jonpaynea.github.io/reach.io/reference/save_rating.md),
[`list_ratings()`](https://jonpaynea.github.io/reach.io/reference/list_ratings.md),
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md).

## Examples

``` r
if (FALSE) { # \dontrun{
# Gold (default) — all versions as a FlodeRatingSet for apply_rating()
rs   <- load_rating("510310", root = "data/hydro")
flow <- apply_rating(level_obj, rs)

# Load from bronze to compare against gold
rc_bronze <- load_rating("510310", root = "data/hydro", tier = "bronze",
                         version = 1)
rc_gold   <- load_rating("510310", root = "data/hydro", version = 1)
} # }
```
