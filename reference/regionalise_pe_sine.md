# Regionalise PE sine parameters by pooling fitted gauges

Combines
[`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md)
results from multiple gauges into a single set of regional parameters,
using weighted or equal averaging. Useful for estimating PE at ungauged
catchments by pooling neighbouring gauges.

## Usage

``` r
regionalise_pe_sine(params_list, weights = NULL)
```

## Arguments

- params_list:

  Named list of
  [`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md)
  results, one per gauge. `NULL` entries (failed fits) are silently
  dropped. Must contain at least one non-NULL entry.

- weights:

  Numeric vector or `NULL`. Importance weights, one per entry in
  `params_list` (including NULL entries, which are dropped before
  weighting). Weights are normalised to sum to 1. If `NULL`, equal
  weighting is used.

## Value

A named list with elements:

- `B`:

  Weighted mean annual PE (mm day\\^{-1}\\).

- `A`:

  Weighted mean amplitude (mm day\\^{-1}\\).

- `phi`:

  Phase-aware weighted mean phase (day of year).

- `n_gauges`:

  Number of gauges used after dropping NULLs.

- `gauge_ids`:

  Names of the gauges used, from `names(params_list)`.

## Details

Phase (\\\phi\\) averaging is performed on the unit circle to avoid
wrap-around artefacts when gauges span the day 0/365 boundary (e.g.
mixing gauges with \\\phi = 5\\ and \\\phi = 360\\).

Order of operations: `NULL` entries are dropped first. `weights`, if
given, are checked against the length of the original `params_list` (so
they line up with the `NULL` entries too), reduced to the kept fits, and
rescaled to sum to 1. A weight attached to a failed fit is therefore
discarded, and weights that sum to zero over the kept fits are an error.

`B` and `A` are weighted arithmetic means. `phi` is treated as an angle
on a circle of 365.25 days and averaged as a weighted mean of unit
vectors, so phases either side of the year boundary combine sensibly.
The length of the mean vector is discarded; if the phases cancel exactly
(for example two equally weighted gauges half a year apart) the result
is arbitrary.

Only the `B`, `A` and `phi` elements of each entry are read, so any list
with those elements works. A fit from `fit_pe_sine(method = "nls")` can
carry a negative `A`; averaging it with positive amplitudes mixes sign
conventions, so the default `"lm_fourier"` fits (always `A >= 0`) are
the safer input. The result can be passed to
[`generate_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/generate_pe_sine.md).

## Examples

``` r
dates  <- seq(as.Date("2010-01-01"), as.Date("2019-12-31"), by = "day")
doy    <- as.integer(format(dates, "%j"))

# Three gauges with slightly different parameters
make_pe <- function(B, A, phi)
  B + A * sin(2 * pi / 365.25 * (doy - phi))

fits <- list(
  gauge_A = fit_pe_sine(make_pe(2.4, 1.9, 170), dates),
  gauge_B = fit_pe_sine(make_pe(2.6, 2.1, 174), dates),
  gauge_C = fit_pe_sine(make_pe(2.5, 2.0, 172), dates)
)

# Equal weighting
regional <- regionalise_pe_sine(fits)

# Area weighting (catchment areas in km2)
regional_w <- regionalise_pe_sine(fits, weights = c(120, 85, 200))
```
