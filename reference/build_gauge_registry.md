# Build the master gauge registry Parquet table

Reads a raw gauge list CSV, validates it, adds pipeline metadata
columns, and writes the result as a Parquet file that every other
pipeline tool reads from. Must be run before any backfill starts.

## Usage

``` r
build_gauge_registry(input_csv, output_path, overwrite = TRUE)
```

## Arguments

- input_csv:

  Character. Path to the raw gauge list CSV. Must contain columns:
  `gauge_id`, `source_system`, `data_type`, `category`, `catchment`,
  `ea_site_ref`. `category` must be one of `"hydrometric"`,
  `"radarH19"`, `"MOSES"`.

- output_path:

  Character. Directory to write the registry Parquet file into. Created
  if it does not exist. The file is written as `gauge_registry.parquet`
  inside this directory.

- overwrite:

  Logical. If `TRUE` (default), replace any existing registry. If
  `FALSE`, merge new series into the existing registry, preserving
  metadata for series already registered.

## Value

The registry `data.table` invisibly (full merged registry when
`overwrite = FALSE`). The primary side-effect is writing
`<output_path>/gauge_registry.parquet` to disk.

## Details

A registry row is one *series*: the key is `gauge_id` + `data_type`, so
a gauge that records both flow and level has two rows. The input is
validated before anything is written: `gauge_id` must be non-empty,
`data_type` must be present for every source except `"WISKI_ALL"` (whose
files hold several parameters), and each key may appear only once.

By default (`overwrite = TRUE`) the existing registry is replaced. Set
`overwrite = FALSE` to merge new series into an existing registry:
series already present (matched on `gauge_id` + `data_type`) are left
untouched, and only new rows are appended. This lets you update the
gauge list CSV without losing `backfill_done` status or other metadata
already written for existing series.

### Validation and defaults

Checks run in this order and the first failure stops the function,
before anything is written, so a bad CSV can never replace a good
registry: required columns, empty `gauge_id`, missing `data_type`,
duplicate keys, unknown `source_system` (see `VALID_SOURCES`), unknown
`category`. Both `gauge_id` and `data_type` are read as character and
trimmed, so numeric IDs such as `39001` keep their identity; an empty
`data_type` becomes `NA`.

Pipeline columns are added with fixed defaults: `active = TRUE`,
`live = TRUE`, `backfill_done = FALSE`, `notes = NA` and `date_added`
set to today. Any other columns in the CSV are dropped, so the stored
schema does not depend on the input file.
[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
and
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
only process rows with `active == TRUE`, and
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
also skips `live == FALSE`. These flags cannot be set from the CSV (any
such columns are overwritten); change them in the Parquet file.

A `WISKI_ALL` row may have no `data_type`, but the orchestrators need a
concrete type to fetch a series and log such a row as `FAILED`.

### Overwrite versus merge

With `overwrite = TRUE` the registry is rebuilt from the CSV, so
existing `backfill_done`, `active`, `live` and `notes` values are lost.
With `overwrite = FALSE` only series not yet present are appended:
attributes of an existing series (for example a changed `catchment`) are
*not* updated from the CSV, and series missing from the CSV are not
removed. If no registry exists yet, `overwrite = FALSE` behaves like a
first build. Rows that
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
adds (when given a `registry_path`) use the same `gauge_id` +
`data_type` key.

## Windows file-locking

Arrow memory-maps Parquet files on Windows when reading, keeping a file
handle open. Writing back to the same path while that map is live causes
**Windows error 1224** ("The requested operation cannot be performed on
a file with a user-mapped section open"). This function writes to a
temporary `.tmp` file and then replaces the target (renaming, or copying
if the rename is refused). If the target still cannot be replaced the
function **stops with an error** rather than silently keeping the old
registry — check that no other process (e.g. an open R session or file
explorer preview) is holding the registry file open.

## Examples

``` r
if (FALSE) { # \dontrun{
# First-time build
registry_dt <- build_gauge_registry(
  input_csv   = "data/ea_gauge_list.csv",
  output_path = "data/fw_bronze/gauge_registry"
)

# Add new gauges without overwriting existing metadata
registry_dt <- build_gauge_registry(
  input_csv   = "data/ea_gauge_list_v2.csv",
  output_path = "data/fw_bronze/gauge_registry",
  overwrite   = FALSE
)
} # }
```
