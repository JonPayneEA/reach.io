# List all gauges available in the Silver store

Scans the Silver store directory tree and returns a catalogue of every
gauge (unique `site_id` + `data_type` combination) for which Silver data
has been promoted from Bronze.

## Usage

``` r
list_silver_gauges(root, data_type = NULL)
```

## Arguments

- root:

  Character. Root of the data store.

- data_type:

  Character vector or `NULL`. Filter to one or more framework data type
  codes, e.g. `"Q"`, `"H"`, `"P"`. `NULL` (default) returns all types.

## Value

A `data.table` with columns `site_id`, `category`, `data_type`,
`year_min`, `year_max`, and `file_count`, printed as a formatted
catalogue. Returned invisibly.

## Details

Only file names and directories are inspected: no Parquet file is opened
and the register is not used. Silver files are expected at
`<root>/silver/<category>/<data_type>/<YYYY>/<dataset_id>.parquet`, and
the year folder is the year the Bronze data was *received* (the end of
the `dataset_id`), not an observation year, so `year_min` and `year_max`
are ingest years. `site_id` is taken as the second underscore-separated
field of the file name (`EA_39001_Q_20240101` gives `39001`), so site
ids that themselves contain an underscore are mis-parsed. Paths of the
wrong depth or with too few name fields are skipped without comment.

`file_count` is the number of Parquet files, not rows. Messages (not
errors) are issued, with an empty table returned, when there is no
Silver store, no files, or nothing matches. Related:
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md),
[`summarise_silver_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_silver_coverage.md),
[`check_silver_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_silver_gaps.md),
[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md).

## Examples

``` r
if (FALSE) { # \dontrun{
list_silver_gauges("data/hydro")
list_silver_gauges("data/hydro", data_type = "Q")
} # }
```
