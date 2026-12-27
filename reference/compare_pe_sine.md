# Compare an observed PE series against a fitted sine curve

Evaluates the goodness-of-fit of a sine curve (defined by parameters
`B`, `A`, `phi`) against an observed PE series. Returns RMSE, bias, and
\\R^2\\, and optionally a `ggplot2` plot overlaying the observed and
fitted series.

## Usage

``` r
compare_pe_sine(pe, dates, B, A, phi, plot = FALSE)
```

## Arguments

- pe:

  Numeric vector. Observed daily PE (mm day\\^{-1}\\).

- dates:

  Date vector. Dates corresponding to `pe`.

- B:

  Numeric. Annual mean parameter from
  [`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md).

- A:

  Numeric. Amplitude parameter from
  [`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md).

- phi:

  Numeric. Phase offset parameter from
  [`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md).

- plot:

  Logical. If `TRUE`, return a `ggplot2` plot instead of (in addition
  to) the numeric diagnostics. The plot is attached to the return list
  as element `$plot`. Default `FALSE`.

## Value

A named list with elements:

- `rmse`:

  Root mean squared error (mm day\\^{-1}\\).

- `bias`:

  Mean signed error — fitted minus observed (mm day\\^{-1}\\). Positive
  values indicate the model overestimates PE.

- `r_squared`:

  Coefficient of determination.

- `fitted`:

  `data.table` with columns `date`, `observed`, `fitted`.

- `plot`:

  A `ggplot` object (only present when `plot = TRUE`).

## Details

The fitted series is `max(0, B + A sin(2 pi / 365.25 (doy - phi)))`: the
same curve and zero floor as
[`generate_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/generate_pe_sine.md).
[`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md)
does not apply the floor, so its own `rmse` and `r_squared` can differ
slightly from the values here for series that dip below zero.

`bias` is fitted minus observed, so a positive value means the model
over-estimates. `r_squared` is `1 - SS_res / SS_tot` against the mean of
`pe`: it is negative when the curve fits worse than a constant at the
observed mean, and `NA` when `pe` is constant. Dates need not be
contiguous or sorted, and `B`, `A` and `phi` are not validated beyond
being used in the formula. The `fitted` element holds `date`, `observed`
and the (floored) curve for every input row.

## Note

The `plot = TRUE` functionality will be moved to the `reach.viz` package
in a future release. The diagnostic return values (`rmse`, `bias`,
`r_squared`, `fitted`) will remain in `reach.io`.

## Examples

``` r
dates  <- seq(as.Date("2010-01-01"), as.Date("2019-12-31"), by = "day")
doy    <- as.integer(format(dates, "%j"))
pe_obs <- 2.5 + 2.0 * sin(2 * pi / 365.25 * (doy - 172)) +
          stats::rnorm(length(dates), sd = 0.3)

params <- fit_pe_sine(pe_obs, dates)
diag   <- compare_pe_sine(pe_obs, dates, params$B, params$A, params$phi,
                          plot = TRUE)
diag$rmse
#> [1] 0.294661
diag$bias
#> [1] 7.799711e-16
diag$plot
```
