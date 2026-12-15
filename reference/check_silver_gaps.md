# Identify missing timesteps for a Silver gauge series

Reads timestamps from all Silver Parquet files for the specified
`site_id` and `data_type`, infers the expected observation interval, and
reports any contiguous periods of missing data.

## Usage

``` r
check_silver_gaps(root, site_id, data_type, expected_interval = NULL)
```

## Arguments

- root:

  Character. Root of the data store.

- site_id:

  Character. Site identifier.

- data_type:

  Character. Framework data type code (`"Q"`, `"H"`, `"P"`, etc.).

- expected_interval:

  Character or `NULL`. Expected time step: `"15min"`, `"hourly"`, or
  `"daily"`. When `NULL` (default), inferred from the median observed
  gap.

## Value

A `data.table` with columns `gap_start` (POSIXct), `gap_end` (POSIXct),
and `n_missing` (integer). An empty table means no gaps. Returned
invisibly.

## Details

Same method as
[`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md)
but for the Silver tier: timestamps are pooled from every file found
under `<root>/silver` whose path contains `/<data_type>/` and
`_<site_id>_` (any category), duplicates are removed, and a regular grid
from the first to the last timestamp is compared with what was found.
Differences from the Bronze version: the register is never consulted, so
the interval comes from `expected_interval` or, failing that, the median
observed spacing (reported in a message); and files that cannot be read
are skipped silently.

A grid step is present only on an exact timestamp match, so off-grid
timestamps leave the steps around them reported as missing (see
[`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md)).
`gap_start` and `gap_end` are the first and last missing steps of a
period. Messages (not errors) are issued, with an empty table returned,
when no files match or fewer than two timestamps are found; an
unrecognised `expected_interval` is an error. A summary and the gap
table are printed. Related:
[`list_silver_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_silver_gauges.md),
[`summarise_silver_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_silver_coverage.md).

## Examples

``` r
if (FALSE) { # \dontrun{
check_silver_gaps("data/hydro", site_id = "39001", data_type = "Q")
} # }
```
