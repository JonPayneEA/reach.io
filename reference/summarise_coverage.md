# Summarise date coverage for Bronze store gauges

Reports, for each gauge in the Bronze store, the time span held and the
number of observations that span *should* contain at the register's
resolution. Both come from the register (`time_period_start` /
`time_period_end` / `temporal_resolution`) without reading the
underlying Parquet files, so they describe the *intended* coverage
rather than the literal row count.

## Usage

``` r
summarise_coverage(root, site_id = NULL, category = NULL, data_type = NULL)
```

## Arguments

- root:

  Character. Root of the data store.

- site_id:

  Character vector or `NULL`. Filter to one or more sites. `NULL`
  (default) shows all sites.

- category:

  Character vector or `NULL`. Filter to one or more categories. `NULL`
  shows all.

- data_type:

  Character vector or `NULL`. Filter to one or more data type codes.
  `NULL` shows all.

## Value

A `data.table` with one row per site + data-type, printed as a coverage
summary. Returned invisibly.

## Details

To inspect actual record counts or detect individual missing timesteps,
use
[`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md).

Like
[`list_available_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_available_gauges.md),
this reads only the register (Bronze rows; `category` derived from
`file_path`) and opens no Parquet files, so it cannot report actual
record counts or a completeness percentage (the table has neither); use
[`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md)
for that. Rows are grouped by site, category, supplier, data type and
temporal resolution, and the table adds:

- `start`, `end`: earliest and latest period dates recorded, as
  `"YYYY-MM-DD"` text.

- `n_datasets`: number of register rows (one per year file; every ingest
  appends more).

- `days_held`: whole days between `start` and `end`. Gaps inside the
  span are not subtracted.

- `expected_obs`: the number of steps of the register's resolution in
  the whole days from `start` to `end` inclusive (for example 96 per day
  for 15-minute data). It is a count for the span, not for the data
  held: gaps are not subtracted. It is `NA` where the resolution is
  missing or not one of `"15min"`, `"hourly"`, `"daily"`.

Filters are exact any-of matches applied before summarising, and one
whose column is absent from the register is ignored. A message (not an
error) is issued, with an empty table returned, when the register is
missing or nothing matches. Related:
[`list_available_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_available_gauges.md),
[`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md).

## Examples

``` r
if (FALSE) { # \dontrun{
# Coverage for all gauges
summarise_coverage("data/hydro")

# Flow coverage for a specific site
summarise_coverage("data/hydro", site_id = "39001", data_type = "Q")
} # }
```
