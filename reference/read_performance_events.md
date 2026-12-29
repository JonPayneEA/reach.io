# Read the performance testing events

Reads the ranked flow and level events from the performance testing
table, `PT_raw_data.csv`. The table repeats each event for every
forecast tested; each comes back once.

## Usage

``` r
read_performance_events(
  path,
  sites = NULL,
  type = c("flow", "level"),
  n = NULL,
  tz = "GMT"
)
```

## Arguments

- path:

  The CSV file.

- sites:

  WISKI site numbers to keep, as text. `NULL` keeps every site. A site
  with no events is named in a warning.

- type:

  `"flow"` or `"level"`. The file calls level `Stage`.

- n:

  How many events to keep for each site, largest first. `NULL` keeps
  them all.

- tz:

  Time zone of the file's times. They are taken as GMT.

## Value

A `data.table`, one row for each event: `site_id`, `location`, `type`,
`event` (its rank), `time` (UTC) and `value` (m3/s or m).

## Details

The file needs the columns `WISKI`, `Location`, `Type` (`Flow` or
`Stage`), `EventID` (the rank, 1 for the largest), `Datetime_obs` (day
first, or `YYYY-MM-DD`) and `Obs` (the observed peak). Others are
ignored.

Site numbers are matched without their leading zeros, as a spreadsheet
drops them. `site_id` is as you gave it in `sites`, so give them in full
if you mean to fetch data next.

## See also

[`download_event_data()`](https://jonpaynea.github.io/reach.io/reference/download_event_data.md)
for the record around each event;
[`reach.viz::plot_event_season()`](https://rdrr.io/pkg/reach.viz/man/plot_event_season.html)
for when in the year they came.

## Examples

``` r
file <- tempfile(fileext = ".csv")
writeLines(c("WISKI,Location,Type,EventID,Datetime_obs,Obs,Lead",
             "1234,River Made-up,Flow,1,24/12/2013 06:15,41.2,2",
             "1234,River Made-up,Flow,1,24/12/2013 06:15,41.2,6",
             "1234,River Made-up,Flow,2,05/02/2014 18:00,37.9,2"), file)
read_performance_events(file, sites = "001234", type = "flow")
#>    site_id      location   type event                time value
#>     <char>        <char> <char> <num>              <POSc> <num>
#> 1:  001234 River Made-up   flow     1 2013-12-24 06:15:00  41.2
#> 2:  001234 River Made-up   flow     2 2014-02-05 18:00:00  37.9
```
