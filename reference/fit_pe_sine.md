# Fit a sine curve to an observed PE series

Estimates the three parameters of the annual PE sine model: \$\$PE(t) =
B + A \sin\\\left(\frac{2\pi}{365.25}(doy - \phi)\right)\$\$ where \\B\\
is the annual mean (mm day\\^{-1}\\), \\A\\ is the amplitude (mm
day\\^{-1}\\), and \\\phi\\ is the phase offset: the day of year at
which the curve rises through the annual mean \\B\\. PE peaks about 91
days later (\\\phi + 365.25/4\\), so a UK-like mid-June peak (day of
year about 172) corresponds to \\\phi\\ of roughly 81, not 172.

## Usage

``` r
fit_pe_sine(pe, dates, method = c("lm_fourier", "nls"))
```

## Arguments

- pe:

  Numeric vector. Daily PE values (mm day\\^{-1}\\). Must not contain
  NA.

- dates:

  Date vector. Dates corresponding to `pe`. Must be the same length as
  `pe` and must not contain NA.

- method:

  Character. Fitting method: `"lm_fourier"` (default, stable) or `"nls"`
  (direct nonlinear fit, may not converge for noisy series).

## Value

A named list with elements:

- `B`:

  Annual mean PE (mm day\\^{-1}\\).

- `A`:

  Amplitude (mm day\\^{-1}\\).

- `phi`:

  Phase offset: day of year at which the curve rises through `B`. Peak
  PE falls about 91 days later (`phi + 91.3`).

- `r_squared`:

  Coefficient of determination of the sine fit.

- `rmse`:

  Root mean squared error (mm day\\^{-1}\\).

- `method`:

  The method actually used (may differ from `method` if NLS fell back to
  `"lm_fourier"`).

- `n_obs`:

  Number of observations used in the fit.

## Details

Two fitting methods are available. `"lm_fourier"` (the default) rewrites
the model as a linear regression via a Fourier identity, making it
numerically stable and guaranteed to converge. `"nls"` fits the model
directly using nonlinear least squares; if NLS fails to converge it
falls back to `"lm_fourier"` with a warning.

The sine approximation is reliable for UK lowland catchments. In upland
or coastal sites where PE timing is shifted by elevation or sea surface
temperature, inspect `r_squared` before using the fitted curve
operationally.

**Day of year.** `doy` is the day of year (1 to 366) of each date and is
the only time variable: all years supplied are pooled into one mean
annual cycle. The period is fixed at 365.25 days, so day 366 of a leap
year lies just past one full cycle rather than wrapping to day 1.

**Meaning of `phi`.** As coded, the curve rises through `B` at
`doy = phi` and reaches its maximum about 91 days later, at
`phi + 365.25 / 4`. `phi` is therefore the day the curve crosses the
annual mean going upward, not the day of peak PE. Parameters from this
function are consistent with
[`generate_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/generate_pe_sine.md)
and
[`compare_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/compare_pe_sine.md),
which use the same formula; the date of maximum PE is `phi + 91.3`
(wrapped at 365.25).

**Methods.** `"lm_fourier"` expands the sine into
`B + C1 sin(w doy) + C2 cos(w doy)` (with `w = 2 pi / 365.25`), fits it
by ordinary least squares, and recovers `A = sqrt(C1^2 + C2^2)` and
`phi = atan2(-C2, C1) / w`, wrapped into `[0, 365.25)`. `A` is a norm,
so it is never negative. `"nls"` fits `B`, `A` and `phi` directly,
starting from the `"lm_fourier"` solution (the exact least-squares
answer for this model, so NLS refines rather than searches), without
bounds, so `A` can come back negative (equivalent to shifting `phi` by
half a year); `phi` is wrapped but the sign of `A` is not normalised. If
NLS fails, a warning is issued and the `"lm_fourier"` result is returned
instead; check the `method` element to see which was used.

**Fit statistics.** `r_squared` and `rmse` are computed on the fitted
sine without the zero floor that
[`generate_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/generate_pe_sine.md)
and
[`compare_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/compare_pe_sine.md)
apply, so they can differ slightly from
[`compare_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/compare_pe_sine.md)
where the curve dips below zero. `r_squared` is `NA` for a constant
series.

**Data requirements.** At least 14 non-missing observations are
required, but that is only a guard on the count: nothing checks that the
data span a full year, and a short window leaves `A` and `phi` poorly
determined. Observations need not be sorted. Apart from the NLS warning
the function has no side effects.

## Examples

``` r
# Synthetic noiseless series with known parameters
dates  <- seq(as.Date("2010-01-01"), as.Date("2014-12-31"), by = "day")
doy    <- as.integer(format(dates, "%j"))
pe_obs <- 2.5 + 2.0 * sin(2 * pi / 365.25 * (doy - 172))

params <- fit_pe_sine(pe_obs, dates)
params$B    # ~2.5
#> [1] 2.5
params$A    # ~2.0
#> [1] 2
params$phi  # ~172
#> [1] 172

# NLS method
params_nls <- fit_pe_sine(pe_obs, dates, method = "nls")
```
