# Summarise QC coverage for Silver store gauges

Reads a subset of columns from every Silver Parquet file and returns
per-gauge statistics: date range, total row count, and the distribution
of QC flags (counts and percentage Good).

## Usage

``` r
summarise_silver_coverage(root, data_type = NULL, site_id = NULL)
```

## Arguments

- root:

  Character. Root of the data store.

- data_type:

  Character vector or `NULL`. Filter to one or more data type codes.
  `NULL` (default) shows all types.

- site_id:

  Character vector or `NULL`. Filter to one or more sites. `NULL`
  (default) shows all sites.

## Value

A `data.table` with one row per site + data-type, printed as a coverage
summary. Returned invisibly.

## Details

Files are selected by path fragment (`/<data_type>/` directory and
`_<site_id>_` in the file name; several values are OR-ed) before
anything is read, then only `timestamp`, `site_id`, `data_type` and
`qc_flag` are loaded. A file that cannot be read is skipped silently, so
a corrupt file simply drops out of the totals.

Each reading is counted once. If a series was received and promoted more
than once, the latest copy counts, as in
[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md).
`pct_good` is the share of all rows with `qc_flag == 1` (rows with a
missing flag stay in the denominator), rounded to one decimal. `start`
and `end` are the first and last dates as `"YYYY-MM-DD"` text. Messages
(not errors) are issued, with an empty table returned, when the store,
files or matches are missing. Related:
[`list_silver_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_silver_gauges.md),
[`check_silver_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_silver_gaps.md),
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md).

## Examples

``` r
if (FALSE) { # \dontrun{
summarise_silver_coverage("data/hydro")
summarise_silver_coverage("data/hydro", data_type = "Q", site_id = "39001")
} # }
```
