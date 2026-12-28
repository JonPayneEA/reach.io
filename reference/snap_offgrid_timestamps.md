# Snap or drop off-grid timestamps in a 15-min data.table

Resolves timestamps that fall outside the expected 15-min grid
(`:00 / :15 / :30 / :45`) by comparing each off-grid row against the
on-grid readings already present for the same site:

## Usage

``` r
snap_offgrid_timestamps(dt)
```

## Arguments

- dt:

  A `data.table` with at least columns `site_id` (character) and
  `timestamp` (POSIXct, UTC), and optionally `period`. The input is not
  modified.

## Value

A new `data.table` with a `.snapped` logical column appended (`TRUE` for
rows whose timestamp was adjusted).

## Details

- If the nearest 15-min slot is already occupied by an on-grid reading
  for the same site, the off-grid row is **dropped** (redundant copy).

- Otherwise the timestamp is **snapped** to the nearest slot and the row
  is retained with `.snapped = TRUE`. If several off-grid rows compete
  for the same empty slot, only the nearest is retained and the others
  are dropped.

A [`warning()`](https://rdrr.io/r/base/warning.html) is emitted for each
class of action taken (drops and snaps reported separately). The
function is called automatically inside
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md),
but can also be used standalone when cleaning data before ad-hoc
analysis.

The algorithm works on *slots*: the slot index of a timestamp is its
Unix time divided by 900 seconds, so every 15-minute boundary has a
unique integer index and the comparison does not depend on time zone or
on string formatting. For each off-grid row the nearest slot is found by
rounding to the closest multiple of 900 seconds, and the slot is looked
up (per `site_id`, and per series where there is a `dataset_id`) in the
set of slots already held by on-grid rows.

Dropping rather than snapping when the slot is taken is deliberate: an
off-grid reading next to a genuine on-grid reading is almost always a
duplicate transmission or clock-drift copy, and keeping both would
create two values for one timestamp. When the slot is empty there is no
better record, so the reading is moved onto the grid and `.snapped` is
set so that
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
can downgrade it to *Estimated*.

A timestamp is on the grid only if it is an exact multiple of 15
minutes, so a reading at `00:15:30` is off-grid even though its minute
is 15. A row with a missing (`NA`) timestamp is left as it is: it is
never snapped. The input is not modified and Bronze files are never
touched; the original timestamp of a snapped row exists only in the data
passed in. Use the warnings (which give the number dropped and snapped)
to see how much was adjusted.

Rows that are already on the grid, and rows exempted by the `period`
rule below, are returned unchanged. If two *different* off-grid rows of
a site round to the same empty slot, only the one nearest the slot (the
earlier, on a tie) is snapped and the other is dropped as redundant, so
snapping never creates two rows for one site and timestamp.

Only 15-minute data is touched. If `dt` has a `period` column (as Bronze
data does), rows whose `period` is non-missing and not `"15min"` are
left exactly as they are, so hourly, daily, or irregular (e.g.
tipping-bucket) series are never snapped or dropped. Without a `period`
column every row is treated as 15-minute data.

## Examples

``` r
dt <- data.table::data.table(
  site_id   = "A",
  timestamp = as.POSIXct(c("2022-01-01 00:01", "2022-01-01 00:15"), tz = "UTC"),
  value     = c(1.5, 2.0)
)
snap_offgrid_timestamps(dt)
#> Warning: 1 off-grid timestamp(s) snapped to nearest 15-min slot; flagged Estimated.
#>    site_id           timestamp value .snapped
#>     <char>              <POSc> <num>   <lgcl>
#> 1:       A 2022-01-01 00:15:00   2.0    FALSE
#> 2:       A 2022-01-01 00:00:00   1.5     TRUE
```
