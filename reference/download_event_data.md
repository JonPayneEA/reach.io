# Fetch the record around each event

Fetches the 15-minute flow or level from the EA Hydrology API for a
window either side of each peak, and can write a file for each in the
layout PDM for PCs reads.

## Usage

``` r
download_event_data(events, hours = 72, out_dir = NULL)
```

## Arguments

- events:

  A table from
  [`read_performance_events()`](https://jonpaynea.github.io/reach.io/reference/read_performance_events.md),
  or any with columns `site_id` (WISKI number), `type` (`"flow"` or
  `"level"`), `event` and `time` (POSIXct).

- hours:

  Hours to fetch either side of each peak.

- out_dir:

  A folder to write a CSV to for each event, made if it is not there.
  `NULL` writes none. A file is named by its site, type, rank and date,
  and replaces one of the same name.

## Value

A `data.table` of readings: `site_id`, `type`, `event`, `peak_time`,
`dateTime`, `value` and `quality`. With `out_dir`, attribute `files`
holds the paths written.

## Details

A site that is not on the API, or has no 15-minute record there, is
named in a warning and left out. So is an event with no readings in its
window, which may be older than the record.

## See also

[`read_performance_events()`](https://jonpaynea.github.io/reach.io/reference/read_performance_events.md),
[`format_for_pdm()`](https://jonpaynea.github.io/reach.io/reference/format_for_pdm.md)

## Examples

``` r
if (FALSE) { # \dontrun{
events <- read_performance_events("PT_raw_data.csv", sites = "405553", type = "level", n = 10)
readings <- download_event_data(events, hours = 72, out_dir = "events")
} # }
```
