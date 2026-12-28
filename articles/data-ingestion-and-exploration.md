# Data ingestion and exploration

## Overview

This vignette walks through the interactive data workflow in reach.io:
discovering stations, downloading flow, level, and rainfall data from
the EA Hydrology API, and exploring the results. It assumes the package
is installed and you have internet access to the EA API.

    1. find_stations()        — discover stations and available measures
    2. download_hydrology()   — download readings into memory as S7 objects
    3. Inspect S7 objects     — understand the structure of returned data
    4. Explore readings       — filter, reshape, and plot the data
    5. Multiple gauges        — split a combined download by station
    6. check_gaps()           — identify missing timesteps in the Bronze store

For bulk pipeline ingestion (registry + Parquet store) see
[`vignette("bronze-ingestion")`](https://jonpaynea.github.io/reach.io/articles/bronze-ingestion.md).

------------------------------------------------------------------------

## 1. Station discovery

Before downloading, use
[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
to confirm which stations are available and what measures each one
carries. You can search by WISKI ID, River Levels on the Internet
(RLOIid), station name, notation, or geographic proximity.

``` r

library(reach.io)
library(reach.utils)   # the classes, as_data_table() and as_long()

# Look up a single station by its WISKI ID
stns <- find_stations(wiski_ids = "SS92F014")
stns
#>    label    notation     wiskiID RLOIid     lat    long easting northing
#> 1: ...      <uuid>       SS92F014  5022   51.47  -0.31  ...     ...
#>    riverName   measure_notation               parameter value_type period
#> 1: Thames      <uuid>-flow-i-900-m3s-...      flow      instantaneous  15min
#> 2: Thames      <uuid>-flow-m-86400-m3s-...    flow      mean           daily
#> 3: Thames      <uuid>-level-i-900-mASD-...    level     instantaneous  15min
```

The returned table has **one row per measure** — not one row per
station. The key columns are:

| Column | Description |
|----|----|
| `notation` | Station UUID — use this to filter `@readings` after download |
| `wiskiID` | WISKI identifier |
| `measure_notation` | Full measure notation passed to the readings endpoint (`station.notation` is a deprecated alias) |
| `parameter` | `"flow"`, `"level"`, or `"rainfall"` |
| `value_type` | `"mean"`, `"instantaneous"`, `"total"`, etc. |
| `period` | `"daily"` or `"15min"` |

``` r

# Look up several stations at once — results are pooled and de-duplicated
stns <- find_stations(wiski_ids = c("SS92F014", "356337"))

# Fuzzy name search
thames <- find_stations(names = "Thames")

# By RLOIid
stns_rloi <- find_stations(rloi_ids = c("5022", "7001"))

# Proximity search — all stations within 15 km of a point
nearby <- find_stations(lat = 51.47, long = -0.31, dist = 15)

# Combine methods — any mix of identifiers is valid
combined <- find_stations(wiski_ids = "SS92F014",
                          lat = 51.47, long = -0.31, dist = 15)
```

To see only specific parameters after the lookup:

``` r

# All 15-minute instantaneous flow measures at these stations
stns[parameter == "flow" & period == "15min" & value_type == "instantaneous"]

# Available daily rainfall
stns[parameter == "rainfall" & period == "daily"]
```

------------------------------------------------------------------------

## 2. Downloading data

[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
fetches readings for one or more stations and returns typed S7 objects
ready for analysis.

### 2.1 In-memory download

``` r

result <- download_hydrology(
  parameters = c("flow", "rainfall"),
  from_date  = "2020-01-01",
  to_date    = "2023-12-31",
  wiski_ids  = c("SS92F014", "356337")
)
```

The return value is a named list — one element per requested parameter
plus a `$summary` table:

``` r

names(result)
#> [1] "flow"     "rainfall" "summary"
```

The summary gives a quick ingestion report:

``` r

result$summary
#>    parameter  measure                                     file  rows    ok
#> 1: flow       <uuid>-flow-i-900-m3s-qualified              NA  140256  TRUE
#> 2: rainfall   <uuid>-rainfall-t-900-mm-qualified           NA  140256  TRUE
```

### 2.2 Choosing period and value type

The default period is **`"15min"`** for all parameters. Override with
`period_name` when daily aggregates are preferred:

``` r

# Daily aggregates for flow and level
result_daily <- download_hydrology(
  parameters  = c("flow", "level"),
  from_date   = "2023-01-01",
  to_date     = "2023-12-31",
  period_name = "daily",
  wiski_ids   = "SS92F014"
)
```

`value_type` defaults to `"instantaneous"` for flow and level, and
`"total"` for rainfall (the only type available). Pass `"all"` to
retrieve every statistic for a parameter:

``` r

# All daily level statistics (mean, min, max, instantaneous)
result_h <- download_hydrology(
  parameters  = "level",
  from_date   = "2023-01-01",
  to_date     = "2023-12-31",
  period_name = "daily",
  value_type  = "all",
  wiski_ids   = "SS92F014"
)
```

### 2.3 Saving to disk

For large date ranges or routine extracts, write directly to the Bronze
tier as Parquet (one file per measure per calendar year) with a
provenance record in the data register. Create the store first with
[`setup_hydro_store()`](https://jonpaynea.github.io/reach.io/reference/setup_hydro_store.md):

``` r

download_hydrology(
  parameters       = c("flow", "level"),
  from_date        = "2015-01-01",
  to_date          = "2023-12-31",
  output           = "disk",
  out_dir          = "hydrology_data",
  observation_type = "Qualified",
  wiski_ids        = "SS92F014"
)
# Files written (under hydrology_data/):
#   bronze/hydrometric/EA/Q/<year>/EA_<site>_Q_<date>.parquet
#   bronze/hydrometric/EA/H/<year>/...
#   the register: register/hydrometric_data_register.csv
#   download_summary.csv
# Read it back with read_bronze("hydrology_data", "SS92F014", "Q")
```

------------------------------------------------------------------------

## 3. Inspecting S7 objects

Each element of `result` is a typed S7 object. Printing one at the
console shows all available slots and the column names of `@readings`:

``` r

result$flow
#> <reach.utils::FlodeFlow_15min>
#> Slots (@):
#>   @parameter      flow
#>   @period_name    15min
#>   @from_date      2020-01-01
#>   @to_date        2023-12-31
#>   @n_measures     1
#>   @n_rows         140,256
#>   @downloaded_at  2026-04-15 09:30:00 UTC
#>   @readings       data.table [140,256 × 5], 0 missing
#>       $dateTime                POSIXct
#>       $date                    Date
#>       $value                   numeric
#>       $measure_notation        character
#>       $quality                 character
```

Access any slot with `@`:

``` r

result$flow@parameter     # "flow"
result$flow@period_name   # "15min"
result$flow@n_measures    # 1
result$flow@n_rows        # 140256
result$flow@from_date     # "2020-01-01"
```

------------------------------------------------------------------------

## 4. Exploring readings

`@readings` is a plain `data.table` — all standard `data.table`
operations apply directly.

``` r

result$flow@readings
#>                    dateTime       date  value         measure_notation quality
#>    1: 2020-01-01 00:00:00 UTC 2020-01-01  12.34  <uuid>-flow-i-900-...      G
#>    2: 2020-01-01 00:15:00 UTC 2020-01-01  12.41  <uuid>-flow-i-900-...      G
#>    3: 2020-01-01 00:30:00 UTC 2020-01-01  12.38  <uuid>-flow-i-900-...      G
#>  ...
```

``` r

dt <- result$flow@readings

# Filter by date range
dt[date >= as.Date("2022-01-01") & date <= as.Date("2022-12-31")]

# Daily summary statistics from 15-minute data
dt[, .(mean_flow = mean(value, na.rm = TRUE),
       max_flow  = max(value,  na.rm = TRUE),
       n_obs     = .N),
   by = date]

# Check for missing values
dt[is.na(value)]
```

### 4.1 Extract as a plain data.table

``` r

# Equivalent to result$flow@readings but more explicit
dt <- as_data_table(result$flow)
```

### 4.2 Reshape to long format

[`as_long()`](https://rdrr.io/pkg/reach.utils/man/as_long.html) prepends
a `parameter` column, making it easy to bind different parameter types
into one table:

``` r

flow_long <- as_long(result$flow)
rain_long <- as_long(result$rainfall)

all_data <- rbind(flow_long, rain_long, fill = TRUE)
all_data[, .(rows = .N), by = parameter]
#>    parameter  rows
#> 1: flow       140256
#> 2: rainfall   140256
```

### 4.3 Basic plotting

For most plots it is easier to aggregate 15-minute data to daily
resolution first. With 15-minute data, merging directly by `date` would
produce multiple matches per day — always aggregate or merge by
`dateTime` instead.

``` r

library(ggplot2)
library(reach.viz)

# Aggregate to daily mean before plotting
dt_daily <- result$flow@readings[, .(value = mean(value, na.rm = TRUE)),
                                 by = date]

ggplot(dt_daily, aes(x = date, y = value)) +
  geom_line(colour = flood_colours("observed")) +
  labs(
    title    = "Daily mean flow (aggregated from 15-minute)",
    subtitle = "SS92F014",
    x        = NULL,
    y        = "Flow (m\u00b3/s)"
  ) +
  theme_flood()
```

``` r

# Aggregate both series to daily before merging
dt_flow <- result$flow@readings[,
                                .(flow_m3s = mean(value, na.rm = TRUE)), by = date]
dt_rain <- result$rainfall@readings[,
                                    .(rain_mm  = sum(value,  na.rm = TRUE)), by = date]

combined <- merge(dt_flow, dt_rain, by = "date", all = TRUE)

# Rain hangs from the top of a panel of its own, with flow below it on the same dates.
span <- range(combined$date)
old <- flood_par()
graphics::layout(matrix(1:2), heights = c(1, 2.6))
flood_rain(combined$date, combined$date + 1, combined$rain_mm, xlim = span,
           main = "Daily flow and rainfall")
flood_par(mar = c(3.6, 4.4, 0.6, 1))
flood_plot(combined$date, combined$flow_m3s, type = "l", lwd = 2, xlim = span,
           col = flood_colours("observed"), xlab = "", ylab = "Flow (m\u00b3/s)")
graphics::layout(1)
graphics::par(old)
```

------------------------------------------------------------------------

## 5. Working with multiple gauges

When you download multiple WISKI IDs, all gauges for a parameter are
combined into **one S7 object**. The `measure_notation` column
identifies which gauge each row belongs to.

``` r

result <- download_hydrology(
  parameters = c("flow", "rainfall"),
  from_date  = "2022-01-01",
  to_date    = "2024-12-31",
  wiski_ids  = c("SS92F014", "S11512_FW", "356337")
)

result$flow@n_measures     # 2 (one per flow gauge)
result$rainfall@n_measures # 1
```

### 5.1 Look up station UUIDs

`measure_notation` is a UUID-based EA string
(`<station-uuid>-flow-i-900-m3s-qualified`). The `notation` column
returned by
[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
is the matching station UUID prefix.

``` r

stns <- find_stations(wiski_ids = c("SS92F014", "S11512_FW", "356337"))
stns[, .(wiskiID, notation, label)]
#>        wiskiID                               notation  label
#> 1:    SS92F014  47ed0d00-d4ab-4f3a-84c9-c9571d1a1cc1  ...
#> 2:   S11512_FW  a3b4c5d6-...                           ...
#> 3:      356337  f1e2d3c4-...                           ...

uuid_flow_a <- stns[wiskiID == "SS92F014",  notation[1L]]
uuid_flow_b <- stns[wiskiID == "S11512_FW", notation[1L]]
uuid_rain   <- stns[wiskiID == "356337",    notation[1L]]
```

### 5.2 Split into per-gauge S7 objects

``` r

flow_a <- FlodeFlow_15min(
  readings  = result$flow@readings[startsWith(measure_notation, uuid_flow_a)],
  from_date = result$flow@from_date,
  to_date   = result$flow@to_date
)

flow_b <- FlodeFlow_15min(
  readings  = result$flow@readings[startsWith(measure_notation, uuid_flow_b)],
  from_date = result$flow@from_date,
  to_date   = result$flow@to_date
)

rain <- FlodeRainfall_15min(
  readings  = result$rainfall@readings[startsWith(measure_notation, uuid_rain)],
  from_date = result$rainfall@from_date,
  to_date   = result$rainfall@to_date
)

flow_a@n_rows  # rows for SS92F014 only
flow_b@n_rows  # rows for S11512_FW only
```

### 5.3 Compare gauges in one table

Aggregate to daily before comparing to avoid multiple rows per date:

``` r

dt_a <- flow_a@readings[, .(flow_a = mean(value, na.rm = TRUE)), by = date]
dt_b <- flow_b@readings[, .(flow_b = mean(value, na.rm = TRUE)), by = date]

comparison <- merge(dt_a, dt_b, by = "date", all = TRUE)
comparison[, ratio := flow_a / flow_b]

# Correlation of daily means
cor(comparison$flow_a, comparison$flow_b, use = "complete.obs")
```

------------------------------------------------------------------------

## 6. Annual summaries by water year

[`reach.utils::record_water_year()`](https://rdrr.io/pkg/reach.utils/man/record_water_year.html)
gives the water year of each reading, named by the year it starts in:
09:00 GMT on 1 October 2023 starts 2023. Daily values go by their date,
as here.
[`water_year_label()`](https://rdrr.io/pkg/reach.utils/man/water_year_label.html)
writes it as `2023/24`.

``` r

dt <- result$flow@readings

# Summarise at daily level first, then by water year
dt_daily <- dt[, .(mean_flow = mean(value, na.rm = TRUE),
                   water_year = reach.utils::record_water_year(date[1L])),
               by = date]

dt_daily[, .(
  mean_flow  = mean(mean_flow, na.rm = TRUE),
  total_days = data.table::uniqueN(date)
), by = .(water_year = reach.utils::water_year_label(water_year))]
#>    water_year mean_flow total_days
#> 1:    2021/22     23.14        365
#> 2:    2022/23     18.92        365
#> 3:    2023/24     29.71        366
```

------------------------------------------------------------------------

## 7. Double-mass plot

[`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
compares cumulative volumes on two axes — useful for checking whether
the flow record is consistent with the weighted rainfall input.

``` r

p <- double_mass_plot(
  x_data             = flow_a,
  y_data             = list(rain),
  catchment_area_km2 = 245.0,
  output_units       = "Ml",
  title              = "Flow vs areal rainfall — Thames tributary"
)
p

# Inspect the underlying cumulative series
attr(p, "data")
```

A straight line indicates a consistent ratio between flow and rainfall
over the period. A break or change of gradient shows that the
relationship between the two records changed there; it does not by
itself show which record, or whether a gauge, is at fault (land-use
change, abstractions or a change in the reference gauges look the same).

Missing readings are never treated as zero: with the default
`missing = "complete"` only timestamps where every source is present are
accumulated, and the diagnostics in `attr(p, "diagnostics")` count what
was left out. Rainfall can also be compared directly in millimetres
(`output_units = "mm"`, no catchment area needed) against normalised
reference weights (`weights_mode = "normalised"`). See
[`vignette("rainfall-double-mass")`](https://jonpaynea.github.io/reach.io/articles/rainfall-double-mass.md)
for a worked rainfall-gauge example.

------------------------------------------------------------------------

## 8. Catalogue and gap detection

If data has been ingested to a Bronze store, the catalogue functions let
you query what is available without reading any Parquet files.

``` r

# All gauges in the store
list_available_gauges(root = "data/hydrometric")

# Date coverage per gauge
summarise_coverage(root = "data/hydrometric", data_type = "Q")
#>    site_id  category     data_type  start       end         n_datasets
#> 1: SS92F014 hydrometric  Q         2010-01-01  2024-12-31   15
#> 2: S11512FW hydrometric  Q         2015-06-01  2024-12-31    9
```

[`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md)
reads the Parquet files for a gauge, deduplicates on timestamp, and
reports runs of missing observations:

``` r

check_gaps(
  root      = "data/hydrometric",
  site_id   = "SS92F014",
  data_type = "Q"
)
#> Gap analysis: SS92F014 | Q
#> Expected interval: 15min
#> ─────────────────────────────────────────────────────────────────────
#>    gap_start               gap_end                 n_missing
#> 1: 2018-03-01 06:00:00 UTC 2018-03-01 09:45:00 UTC 16
#> 2: 2020-11-15 12:00:00 UTC 2020-11-15 12:00:00 UTC  1
```

------------------------------------------------------------------------

## Summary of key functions

| Task | Function |
|----|----|
| Discover stations | `find_stations(wiski_ids, rloi_ids, names, lat/long/dist)` |
| List measures | `get_measures(parameter, period_name, value_type)` |
| Download to memory | `download_hydrology(..., output = "memory")` |
| Download to disk | `download_hydrology(..., output = "disk", out_dir)` |
| Extract data.table | `as_data_table(obj)` or `obj@readings` |
| Long format | `as_long(obj)` |
| Water year of a reading | `reach.utils::record_water_year(dateTime)` |
| Double-mass plot | `double_mass_plot(x_data, y_data, catchment_area_km2)` |
| List Bronze gauges | `list_available_gauges(root)` |
| Date coverage | `summarise_coverage(root)` |
| Find data gaps | `check_gaps(root, site_id, data_type)` |
