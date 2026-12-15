# List all gauges available in the Bronze store

Reads the governance register and returns a catalogue of every gauge
(unique `site_id` + `data_type` combination) for which Bronze data has
been ingested. Results can be filtered to a specific category, supplier,
or data type.

## Usage

``` r
list_available_gauges(root, category = NULL, supplier = NULL, data_type = NULL)
```

## Arguments

- root:

  Character. Root of the data store (the directory containing `bronze/`,
  `register/`, etc.).

- category:

  Character vector or `NULL`. Filter to one or more data categories,
  e.g. `"hydrometric"`, `"radarH19"`, `"MOSES"`. `NULL` (default)
  returns all categories.

- supplier:

  Character vector or `NULL`. Filter to one or more supplier codes, e.g.
  `"EA"`, `"WISKI"`. `NULL` (default) returns all suppliers.

- data_type:

  Character vector or `NULL`. Filter to one or more framework data type
  codes, e.g. `"Q"`, `"H"`, `"P"`. `NULL` (default) returns all types.

## Value

A `data.table` with one row per unique site + data-type combination,
printed as a formatted catalogue. Returned invisibly. Columns:
`site_id`, `category`, `supplier_code`, `data_type`,
`temporal_resolution`, `start`, `end`, `n_datasets`.

## Details

The register is the primary source of truth. If it does not yet exist, a
message is printed and an empty table is returned.

Only the register is consulted; the file system is not scanned. Files
that exist on disk but were never registered do not appear, and
registered files that have since been deleted still do. Use
[`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md)
when the Parquet files themselves matter.

Only Bronze rows are kept (where the register has a `tier` column). The
register written by this package has no category column, so `category`
is derived from each `file_path` as the first directory below
`<root>/bronze/`; that works only if the recorded paths sit under
`root`. Filters are exact matches (any-of when a vector is given) and
are applied before summarising. A filter whose column is absent from the
register is ignored rather than raising an error.

Rows are grouped by site, category, supplier, data type and temporal
resolution, so one site can appear several times (for example when two
suppliers hold it). `start` and `end` are the earliest and latest period
dates recorded (`"YYYY-MM-DD"` text). `n_datasets` counts register rows:
the Bronze writers record one row per year file and every ingest appends
more (a same-day re-ingest merges into the existing file but still adds
a row), so it counts registered files rather than distinct series.

A header line and the table are printed to the console. When the
register is missing or nothing matches, a message (not an error) is
issued and an empty table is returned. Related:
[`summarise_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_coverage.md),
[`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md),
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md),
[`setup_hydro_store()`](https://jonpaynea.github.io/reach.io/reference/setup_hydro_store.md).

## Examples

``` r
if (FALSE) { # \dontrun{
# All gauges
list_available_gauges("data/hydro")

# Hydrometric flow gauges from the EA only
list_available_gauges("data/hydro",
                      category  = "hydrometric",
                      supplier  = "EA",
                      data_type = "Q")
} # }
```
