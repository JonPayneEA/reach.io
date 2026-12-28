# Checking a rainfall gauge with a double-mass plot

## Overview

A double-mass plot accumulates a **target** record against a
**reference** record built from neighbouring gauges. If the relationship
between the two stays the same, the curve is a straight line. A change
of gradient shows that the relationship *changed* at that point.

This article uses synthetic daily rainfall so that it runs without any
data store. It shows

- a target gauge and three reference gauges,
- normalised weights, so the reference is a weighted **mean**,
- explicit handling of missing data,
- output in millimetres (no catchment area needed),
- how to read the result.

## Synthetic gauges

The target gauge reads the same rain as the references until day 200,
then catches 20 % less (imagine a new obstruction next to the gauge). A
few days are missing from one reference gauge, and one is missing
entirely from another.

``` r

set.seed(2024)
n    <- 365
days <- as.POSIXct("2022-01-01", tz = "UTC") + 86400 * (seq_len(n) - 1L)
rain_day <- rexp(n, rate = 1 / 3) * (runif(n) < 0.6)    # shared weather signal

gauge <- function(values, ts = days) {
  FlodeRainfall_Daily(
    readings = data.table(dateTime = ts, date = as.Date(ts),
                          value = round(values, 1), measure_notation = "demo"),
    from_date = as.Date(min(ts)),          # a Date is fine
    to_date   = as.Date(max(ts)) + 1
  )
}

catch  <- c(rep(1, 199), rep(0.8, n - 199))             # the target changes at day 200
target <- gauge(rain_day * catch * runif(n, 0.95, 1.05))
ref_a  <- gauge(rain_day * 1.05 * runif(n, 0.95, 1.05))
ref_b_all <- rain_day * 0.95 * runif(n, 0.95, 1.05)
ref_b_all[c(40:44, 300)] <- NA                          # six missing readings
ref_b  <- gauge(ref_b_all)
ref_c_all <- rain_day * 1.00 * runif(n, 0.95, 1.05)
ref_c  <- gauge(ref_c_all[-(120:122)], ts = days[-(120:122)])   # three days absent
```

## The plot

Three reference gauges are combined with weights 0.5, 0.3 and 0.2. With
`weights_mode = "normalised"` the weights are scaled to sum to one, so
the X axis is the weighted mean daily rainfall of the references, in
millimetres.

``` r

p <- double_mass_plot(
  x_data       = list(ref_a, ref_b, ref_c),
  y_data       = target,
  weights_x    = c(0.5, 0.3, 0.2),
  weights_mode = "normalised",
  missing      = "complete",
  output_units = "mm",
  fit          = "origin",
  markers      = as.Date("2022-07-19"),
  title        = "Target gauge against three reference gauges"
)
#> double_mass_plot (missing = "complete"): 9 X timestamp(s) without every source present; 9 Y timestamp(s) with no matching X. See attr(p, "diagnostics").
p
```

![](rainfall-double-mass_files/figure-html/plot-1.png)

The dotted blue line is a least-squares line through the origin, and the
orange point is a break date supplied by us (`markers`). Nothing is
detected automatically: the package draws the change you tell it about.

## Missing data are never zero

`missing = "complete"` (the default) computes the reference value on a
day only when **all three** reference gauges have a reading. Days with a
gap in any reference are left out of *both* axes, so the target is
accumulated over exactly the same days as the reference. The message
printed above, and the diagnostics, say how many days were left out.

``` r

d <- attr(p, "diagnostics")
d$n_aligned
#> [1] 356
d$n_incomplete_x       # reference days dropped for a missing gauge
#> [1] 9
d$gradient             # final target / final reference, over the aligned days
#> [1] 0.9225203
d$segments             # gradient before and after the marker
#>    segment       from         to     slope
#>      <int>     <POSc>     <POSc>     <num>
#> 1:       1 2022-01-01 2022-07-19 0.9937692
#> 2:       2 2022-07-20 2022-12-31 0.7908415
```

The other policies are

| `missing` | A day with some references absent |
|----|----|
| `"complete"` | removed from the series (default) |
| `"propagate"` | kept as `NA`; not accumulated, so the curve is unchanged |
| `"renormalise"` | the mean of the gauges that are present, weights rescaled to sum to one |

`"renormalise"` keeps more days, at the cost of a reference that is
built from fewer gauges on those days. It is only allowed with
normalised weights, because rescaling *absolute* contributions (for
example separate sub-catchments) would inflate the ones that remain.

``` r

p2 <- double_mass_plot(
  x_data       = list(ref_a, ref_b, ref_c),
  y_data       = target,
  weights_x    = c(0.5, 0.3, 0.2),
  weights_mode = "normalised",
  missing      = "renormalise",
  output_units = "mm"
)
#> double_mass_plot (missing = "renormalise"): 9 X timestamp(s) without every source present. See attr(p, "diagnostics").
c(complete = nrow(attr(p, "data")), renormalise = nrow(attr(p2, "data")))
#>    complete renormalise 
#>         356         365
```

A genuine observed zero is always kept as zero. A missing reading is
never turned into zero rainfall: older versions did this, and it made
the reference too small on days when a gauge was missing.
`missing = "legacy"` reproduces that behaviour for comparison only.

## Reading the curve

The gradient before the marker is close to one: the target and the
weighted reference accumulate at about the same rate. After the marker
it is lower. That is a **change in the relationship** between the two
records starting around July.

``` r

attr(p, "diagnostics")$segments
#>    segment       from         to     slope
#>      <int>     <POSc>     <POSc>     <num>
#> 1:       1 2022-01-01 2022-07-19 0.9937692
#> 2:       2 2022-07-20 2022-12-31 0.7908415
```

What it does *not* tell you is why. A lower gradient is consistent with
the target gauge under-catching, but equally with a change in the
reference gauges, a change of exposure, or a break in the data supply. A
gradient different from one is not an error either: gauges at different
sites need not receive the same rain. Use the curve to decide *where to
look*, then check site records.

The gradient values are descriptive. Points on a cumulative curve are
strongly autocorrelated, so no significance test or confidence interval
is offered, and no change points are searched for automatically.

## Rainfall depth and volume

In millimetres, rainfall needs no catchment area. To compare rainfall
with flow, use a volume unit and supply the area: one millimetre over
one square kilometre is one megalitre.

``` r

unit_check <- double_mass_plot(
  x_data = gauge(1, days[1]), y_data = gauge(1, days[1]),
  catchment_area_km2 = 1, output_units = "Ml"
)
attr(unit_check, "data")$x_val
#> [1] 1
```

Rainfall depth (`"mm"`) and flow volume are never mixed in one plot.

## Temporal alignment

- Sources are matched on exact `dateTime`. Every source on both axes
  must have the same resolution; daily and 15-minute series are not
  combined, and nothing is aggregated or resampled for you.
- Duplicate timestamps in a source are an error.
- Off-grid timestamps (for example a 15-minute reading at 13:05) are
  counted in the diagnostics and never snapped; they just fail to match.
  To resolve them deliberately, see
  [`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md).
- Whether a 15-minute value is a complete accumulation period cannot be
  known from the data object. If your data carry a `completeness` label,
  pass the labels you accept with `completeness = "Complete"` and the
  rest are treated as missing.
