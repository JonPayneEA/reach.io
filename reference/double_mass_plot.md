# Double-mass plot for hydrological volume or rainfall-depth comparison (trial)

Builds two cumulative series, one for each axis, from any combination of
[FlodeRainfall_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_Daily.md),
[FlodeRainfall_15min](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_15min.md),
[FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md),
[FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md),
[FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md),
[FlodePotEvap_Hourly](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Hourly.md),
or
[FlodePotEvap_15min](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_15min.md)
objects, then plots the cumulative X series against the cumulative Y
series. A constant ratio between the two records plots as a straight
line. Values are volumes (`"m3"`, `"Ml"`, `"Gl"`) or, for rainfall and
potential evaporation only, depth in millimetres (`"mm"`).

## Usage

``` r
double_mass_plot(
  x_data,
  y_data,
  catchment_area_km2 = NULL,
  weights_x = NULL,
  weights_y = NULL,
  pe = NULL,
  output_units = "Ml",
  title = "Double-mass plot",
  subtitle = NULL,
  label_x = NULL,
  label_y = NULL,
  weights_mode = c("absolute", "normalised"),
  missing = c("complete", "renormalise", "propagate", "legacy"),
  completeness = NULL,
  fit = NULL,
  rolling_window = NULL,
  markers = NULL
)
```

## Arguments

- x_data:

  A `FlodeHydroData` or `FlodePotEvapData` object, **or** a list of such
  objects, contributing to the X axis.

- y_data:

  A `FlodeHydroData` or `FlodePotEvapData` object, **or** a list of such
  objects, contributing to the Y axis.

- catchment_area_km2:

  Numeric scalar. Catchment area in km². Needed to turn rainfall or
  potential evaporation (mm) into a **volume**; not needed when
  `output_units = "mm"`.

- weights_x:

  Numeric vector, length `length(x_data)`. Weight of each X source (see
  the Weights section). Defaults to `1` for all sources, or to equal
  weights when `weights_mode = "normalised"`.

- weights_y:

  Numeric vector, length `length(y_data)`. As `weights_x` for the Y
  sources.

- pe:

  An optional
  [FlodePotEvap_Daily](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md)
  object. When provided, the PE signal is subtracted from every rainfall
  source on both axes before any scaling or weighting is applied.

- output_units:

  Character scalar. `"m3"` (cubic metres), `"Ml"` (megalitres, default),
  `"Gl"` (gigalitres), or `"mm"` (rainfall depth). `"mm"` is valid only
  when every source is rainfall or potential evaporation; it is never
  mixed with flow or any volume. One millimetre over one square
  kilometre is one megalitre.

- title:

  Character scalar. Plot title.

- subtitle:

  Character scalar. Defaults to the overlapping date range of the
  aligned data.

- label_x, label_y:

  Axis labels. Auto-generated from the source parameter types, the
  weighting and `output_units` when `NULL`.

- weights_mode:

  `"absolute"` (default) or `"normalised"`; see Weights.

- missing:

  Missing-data rule: `"complete"` (default), `"propagate"`,
  `"renormalise"` or `"legacy"`; see Missing data.

- completeness:

  `NULL` (default) or a character vector of accepted labels. If given,
  every source needs a `completeness` column and readings whose label is
  not in this set (or is `NA`) are treated as missing. Use it with data
  that carries such a label; no particular labels are assumed.

- fit:

  `NULL` (default), `"origin"` or `"lm"`. Draws and reports a fitted
  line through the cumulative points: `"origin"` is least squares
  through (0, 0), `"lm"` has a free intercept. Descriptive only; no
  significance is reported because the points are autocorrelated.

- rolling_window:

  `NULL` (default) or a whole number of timesteps. Adds a `local_slope`
  column to `attr(p, "data")`: the change in Y divided by the change in
  X over the preceding window.

- markers:

  `NULL` (default) or `Date` / `POSIXct` values at which you suspect a
  change. They are drawn on the curve and the gradient of each segment
  between them is returned in `attr(p, "diagnostics")$segments`. They
  are supplied by you; no change points are detected automatically.

## Value

A `ggplot` object (requires the suggested package 'ggplot2'). The
aligned, cumulative `data.table` used to build the plot is attached as
`attr(p, "data")` (columns `dateTime`, `x_val`, `y_val`, `cum_x`,
`cum_y`, the number of sources used `n_x`, `n_y`, and `local_slope` if
requested). `attr(p, "diagnostics")` is a list describing the sources,
the weights actually used, how many timestamps were left out and why,
the overall gradient (final Y / final X), and any fitted line or marker
segments.

## Details

Dashed reference lines are drawn at 1:1 and at ±(final Y − final X) to
give a visual sense of overall balance and drift. They are visual
guides, not a test of consistency.

## Note

This function will be moved to the `reach.viz` package in a future
release and deprecated here once that package is available.

## Interpreting the curve

A break or change of gradient shows that the *relationship between the
two records* changed at that point. It is not, on its own, evidence that
either gauge failed: a real change in the catchment, in the reference
gauges, in exposure, in abstraction, or in the data supply can all do
the same. A gradient different from one is not an error either (the two
axes need not be in the same units or have the same catchment-wide
scale). Use the curve to decide where to look, not to decide what went
wrong.

## Missing data

Missing readings are never treated as zero rainfall (or zero flow). A
source is *present* at a timestamp when it has a row there, its value is
not `NA` and, if `completeness` is given, its label is accepted.
`missing` sets the rule when some sources of an axis are absent at a
timestamp:

- `"complete"` (default):

  The combined value is calculated only when **all** sources of that
  axis are present. Other timestamps are removed from that axis's
  series.

- `"propagate"`:

  The timestamp is kept with an `NA` combined value when any source is
  missing. `NA` values are not accumulated, so the plotted series is the
  same as with `"complete"`; the difference is that the gaps remain
  visible in the intermediate series.

- `"renormalise"`:

  The combined value is the weighted mean of the sources that are
  present, with their weights rescaled to sum to one. Only allowed with
  `weights_mode = "normalised"`: rescaling *absolute* contributions (for
  example separate sub-catchments) would inflate the ones that remain.
  If every source is missing the value is `NA`, not 0.

- `"legacy"`:

  Reproduces the behaviour before these policies existed: missing values
  contribute 0, so an all-missing timestamp becomes 0. It warns, and
  exists only to reproduce older results.

A genuine observed zero is always kept as zero. Timestamps are
accumulated only where **both** axes have a value, so X and Y always
cover identical timestamps; everything left out is counted in
`attr(p, "diagnostics")` and summarised in one message. A missing PE day
is the one exception: it subtracts 0 mm (so rainfall is left unreduced)
and is counted.

## Weights

`weights_mode = "absolute"` (default) uses the weights as given, so each
source contributes `weight x value`: right for separate contributions to
a water balance, and unchanged from earlier versions. Negative absolute
weights are allowed (for example an abstraction or transfer that is
subtracted). `weights_mode = "normalised"` divides the weights of each
axis by their sum, giving a weighted **mean**: right for a rainfall
reference built from several gauges. Normalised weights must not be
negative or sum to zero. Weights must always be finite, one per source.

## Temporal alignment

Sources are matched on exact `dateTime`. Every source on both axes must
share one temporal resolution (`period_name`); mixing daily with
15-minute data is an error because nothing is resampled or aggregated
here. Duplicate timestamps within a source are an error. Off-grid
timestamps (not on the source's own :00/:15/:30/:45, hourly or daily
grid) are counted but never snapped or modified; they simply fail to
match another source and are reported. Whether a 15-minute value
represents a complete accumulation period cannot be known from the
generic objects: a row with a value is taken at face value unless
`completeness` is used with a `completeness` column.

## PE subtraction

When `pe` is supplied, the daily PE signal is subtracted from every
rainfall source on both axes before conversion. The PE value is
distributed evenly across sub-daily rainfall intervals (e.g. ÷96 for
15-minute data).

## Not yet supported

Level gauge data requires rating equations and is not currently handled.
Convert level to flow before passing data to this function.

## Examples

``` r
# Rainfall-gauge double-mass check in millimetres: a target gauge against
# the weighted mean of three reference gauges (synthetic data).
if (requireNamespace("ggplot2", quietly = TRUE)) {
  set.seed(1)
  days <- as.POSIXct("2022-01-01", tz = "UTC") + 86400 * (0:364)
  rain <- function(scale) {
    FlodeRainfall_Daily(
      readings = data.table::data.table(
        dateTime = days, date = as.Date(days),
        value = round(rexp(365, 1 / 3) * scale, 1), measure_notation = "demo"
      )
    )
  }
  target <- rain(1)
  refs   <- list(rain(1), rain(1.1), rain(0.9))

  p <- double_mass_plot(
    x_data       = refs,
    y_data       = target,
    weights_x    = c(0.5, 0.3, 0.2),   # rescaled to sum to one
    weights_mode = "normalised",
    missing      = "complete",         # only days with all references present
    output_units = "mm",
    fit          = "origin",
    title        = "Target gauge against reference gauges"
  )
  p
  # A straight curve means a stable relationship; a change of gradient marks
  # where the relationship changed (not necessarily a faulty gauge).
  attr(p, "diagnostics")$gradient
}
#> [1] 0.9359255

if (FALSE) { # \dontrun{
# Daily flow vs weighted rainfall, as a volume (catchment area required)
p <- double_mass_plot(
  x_data             = flow_obj,
  y_data             = list(rain_a, rain_b),
  catchment_area_km2 = 120.5,
  weights_y          = c(0.6, 0.4),
  output_units       = "Ml",
  title              = "Flow vs weighted rainfall"
)

# With PE correction applied to rainfall
p2 <- double_mass_plot(
  x_data             = flow_obj,
  y_data             = rain_obj,
  catchment_area_km2 = 120.5,
  pe                 = pe_daily_obj,
  output_units       = "Gl"
)
} # }
```
