# Identify missing timesteps for a Bronze gauge series

Reads all Bronze Parquet files for the specified `site_id` and
`data_type`, deduplicates timestamps (which may overlap across ingest
batches), and identifies any missing timesteps given the expected
observation interval.

## Usage

``` r
check_gaps(
  root,
  site_id,
  data_type,
  category = "hydrometric",
  expected_interval = NULL
)
```

## Arguments

- root:

  Character. Root of the data store.

- site_id:

  Character. Site identifier.

- data_type:

  Character. Framework data type code (`"Q"`, `"H"`, `"P"`, etc.).

- category:

  Character. Data category subdirectory. Default `"hydrometric"`.

- expected_interval:

  Character or `NULL`. Expected time step between observations:
  `"15min"`, `"hourly"`, or `"daily"`. When `NULL` (default), the
  interval is inferred from the register if available, otherwise
  estimated from the observed median gap between successive timestamps.

## Value

A `data.table` with columns `gap_start` (POSIXct), `gap_end` (POSIXct),
and `n_missing` (integer). An empty table means no gaps were found. Also
prints a summary header. Returned invisibly.

## Details

Gaps are reported as a `data.table` of contiguous missing periods, each
described by its `gap_start`, `gap_end`, and `n_missing` (number of
missing timesteps within that period).

Order of work: the interval is resolved first (the `expected_interval`
argument, else the register's `temporal_resolution` for this site and
data type, else the median spacing of the timestamps found); the
`timestamp` column of every matching file is then read and pooled; and a
regular grid from the first to the last timestamp is compared with what
was found. Each grid step with no observation is a missing timestep, and
runs of consecutive missing steps are reported as one period.

Files are found by scanning `<root>/bronze/<category>/` for paths
containing `/<data_type>/` and `_<site_id>_`, not through the register.
All suppliers and WISKI traces held for the site and type are therefore
pooled, and duplicate timestamps (Bronze is append-only, so re-ingests
overlap) are counted once. A gap in one supplier's record is hidden if
another supplier covers it.

A grid step is present only if a timestamp equals it exactly. Off-grid
timestamps (for example 09:14:00 in a 15-minute series) do not fill any
step, so the steps around them are reported as missing; resolve them
first (see
[`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md)
for 15-minute data). Steps are fixed lengths in seconds, which assumes
timestamps stored in UTC. `gap_start` and `gap_end` are the first and
last missing steps of a period, not the neighbouring observations.

A message (not an error) is issued, with an empty table returned, when
no files match or fewer than two distinct timestamps are found; an
unrecognised `expected_interval` is an error. When the interval is
inferred, a message reports it. A summary and the gap table are printed
to the console. Related:
[`list_available_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_available_gauges.md),
[`summarise_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_coverage.md),
[`check_silver_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_silver_gaps.md).

## Examples

``` r
if (FALSE) { # \dontrun{
# Check for gaps in 15-min flow record
check_gaps("data/hydro", site_id = "39001", data_type = "Q")

# Force daily interval check on a stage gauge
check_gaps("data/hydro", site_id = "2723TH", data_type = "H",
           expected_interval = "daily")
} # }
```
