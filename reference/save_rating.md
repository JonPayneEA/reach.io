# Save a rating curve to the hydrometric ratings store

Writes a
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
(or every curve in a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md))
into the shared `<root>/<tier>/hydrometric/ratings/ratings.parquet` file
and appends a governance row to `<root>/register/rating_register.csv`.

## Usage

``` r
save_rating(x, ...)
```

## Arguments

- x:

  A
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
  or
  [FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md).
  The curve's `station_id` slot must be set to a non-empty string.

- ...:

  Arguments passed to the method. For a
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
  or
  [FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md)
  these are:

  - `root`: Character. Root of the data store (the directory that
    contains `bronze/`, `silver/`, `gold/`, `register/`).

  - `tier`: Character. Storage tier: `"bronze"`, `"silver"`, or `"gold"`
    (default).

  - `saved_by`: Character. Name or username of the person saving the
    curve. Recorded in the register. Defaults to `Sys.info()[["user"]]`.

  - `method_of_receipt`: Character. How the rating was obtained, e.g.
    `"WISKI export"`, `"consultant report"`, `"manual entry"`. Recorded
    in the register. Defaults to `NA`.

  - `derivation_method`: Character. How the rating was developed.
    Suggested values: `"spot gaugings"` (field measurements only),
    `"hydraulic model"` (e.g. HEC-RAS, ISIS, TUFLOW),
    `"statistical model"`, or `"mixed"` (gaugings calibrated to a
    model). Free text is also accepted. Defaults to `NA`.

  - `model_or_project`: Character. Name of the hydraulic model,
    statistical framework, project, or team that produced the rating
    (free text). Useful when the same site has ratings from different
    sources over time. Defaults to `NA`.

  - `notes`: Character. Optional free-text note appended to the register
    row (e.g. `"Post-survey 2023 refit - upper limb revised"`).

## Value

The path(s) to the written Parquet file(s), invisibly.

## Details

Three tiers are supported, matching the observation data lifecycle:

- `"bronze"`:

  As-received from the source system (WISKI export, consultant report,
  etc.). Immutable once saved.

- `"silver"`:

  QC-reviewed: continuity checked, limb boundaries verified, but not yet
  formally signed off.

- `"gold"`:

  Approved for production use. Default tier.

Each call is assigned the next available version number for that
`station_id` **within** the target tier. Existing versions are never
overwritten — the Parquet accumulates all sites and versions,
differentiated by `site_id` and `version`. The register records `tier`
so the full lineage (bronze → silver → gold) is traceable.

The ratings directory and register are created automatically if they do
not yet exist (no need to call
[`setup_hydro_store()`](https://jonpaynea.github.io/reach.io/reference/setup_hydro_store.md)
first).

Order of work: the curve's `station_id` is checked (a missing or empty
one is an error); the next version number is read from the register; the
limbs are appended to the tier's Parquet (the whole file is read, the
new rows stacked on, and the file rewritten); then earlier `"Active"`
rows for the same site and tier are marked `"Superseded"` and the new
register row is appended. The register, not the Parquet, is the source
of version numbers, and numbers are never reused.

Each file is replaced atomically (written to a temporary file, then
moved into place, and read without memory-mapping so the replace also
works on Windows), but the two writes together are not atomic. If the
process stops after the Parquet is rewritten but before the register is,
the Parquet holds a version the register does not know about, and the
next save for that site and tier takes the same number again. Writers
are also not safe to run concurrently against one store, since each does
a read-modify-write of the whole Parquet and register.

Validity windows are stored as given and are not compared with those of
existing versions at save time. Overlaps only surface when the versions
are loaded together (see
[`load_rating()`](https://jonpaynea.github.io/reach.io/reference/load_rating.md)).

For a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md),
each curve is saved in list order through the same method, using the
curve's own `station_id` (the set's is ignored). Each gets its own
version and register row. The members of a set are the rating for
different periods, so they are all current together: the site's previous
`"Active"` versions are marked `"Superseded"` once, before the set is
saved, and every member of the new set is left `"Active"`. The return
value is one path per curve, all the same file.

Directories are created as needed. A message reports any superseding and
the file written. Related:
[`list_ratings()`](https://jonpaynea.github.io/reach.io/reference/list_ratings.md),
[`load_rating()`](https://jonpaynea.github.io/reach.io/reference/load_rating.md),
[`check_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/check_limb_continuity.md),
[`fix_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/fix_limb_continuity.md).

## Provenance register

Every saved curve gets a unique `rating_id` of the form
`{site_id}_RATING_{tier}_v{version}` (e.g. `510310_RATING_gold_v2`). The
register also records a `status` column. When a new version is saved,
any previously `"Active"` version for the same site and tier (other
tiers are not affected) is automatically updated to `"Superseded"`, so
[`list_ratings()`](https://jonpaynea.github.io/reach.io/reference/list_ratings.md)
always shows which version is currently in use.

## Examples

``` r
if (FALSE) { # \dontrun{
# Bronze — as received from WISKI
save_rating(rc_raw, root = "data/hydro", tier = "bronze",
            saved_by = "J.Payne", method_of_receipt = "WISKI export",
            derivation_method = "spot gaugings",
            notes = "WISKI export 2023-11-01")

# Silver — after continuity check and correction
rc_fixed <- fix_limb_continuity(rc_raw)
save_rating(rc_fixed, root = "data/hydro", tier = "silver",
            saved_by = "J.Payne", method_of_receipt = "derived from bronze v1",
            derivation_method = "spot gaugings",
            notes = "Continuity corrected")

# Gold — modelled rating from a hydraulic model project
save_rating(rc_model, root = "data/hydro", tier = "gold",
            saved_by = "J.Payne", method_of_receipt = "ISIS 2D model output",
            derivation_method = "hydraulic model",
            model_or_project  = "TUFLOW_Phase2_2023",
            notes = "Approved by lead hydrologist")

# Gold — mixed: field gaugings calibrated against hydraulic model
save_rating(rc_fixed, root = "data/hydro", tier = "gold",
            saved_by = "J.Payne", method_of_receipt = "approved from silver v1",
            derivation_method = "mixed",
            model_or_project  = "Flood Risk Assessment 2023, Hydrology Team",
            notes = "Approved by lead hydrologist")

# Save an entire time-varying set in one call
save_rating(rating_set, root = "data/hydro", tier = "bronze",
            saved_by = "J.Payne", method_of_receipt = "WISKI export",
            derivation_method = "spot gaugings")
} # }
```
