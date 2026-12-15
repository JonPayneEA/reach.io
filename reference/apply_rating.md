# Convert stage readings to rated discharge using a rating curve

Applies the stage-discharge rating equation \\Q = C(h - a)^b\\ to each
observation in a
[FlodeLevel_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_Daily.md)
or
[FlodeLevel_15min](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_15min.md)
object and returns a
[FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md)
or
[FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md)
object of the same period.

## Usage

``` r
apply_rating(level, rating, measure_notation = "rated_flow")
```

## Arguments

- level:

  A
  [FlodeLevel_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_Daily.md)
  or
  [FlodeLevel_15min](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_15min.md)
  object.

- rating:

  A
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
  or
  [FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md).

- measure_notation:

  Character scalar placed in the `measure_notation` column of the
  output. Defaults to `"rated_flow"`.

## Value

A
[FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md)
or
[FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md)
object matching the timestep of `level`. Rated flows are in m³/s
(consistent with the rating equation). Stages below the lowest limb
boundary, or outside the validity window of any curve in a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md),
are returned as `NA`.

## Details

When `rating` is a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md),
each observation is matched to whichever
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
has a validity window that spans that observation's date. Observations
that fall outside all validity windows are set to `NA`.

The output `readings` data.table carries an extra `doubtful` column
(`TRUE` where the applicable rating limb has its doubtful flag set).

Each stage is rated as follows:

- An `NA` stage stays `NA`.

- A stage below the lowest limb's `lower` has no rating and gives `NA`,
  so a negative stage on a curve whose first limb starts at 0 is `NA`,
  not zero flow.

- Otherwise the limb with the greatest `lower` not above the stage is
  used. A stage exactly on a junction therefore uses the upper limb, and
  stages above the last limb's `upper` are extrapolated with the last
  limb.

- A stage at or below the limb's datum offset `a` gives `Q = 0`, not
  `NA`.

With a single
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md),
`valid_from` / `valid_to` are **not** consulted: the curve is applied to
every row. Validity windows take effect only through a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md),
where each row is matched on its `date` column (calendar date, both ends
inclusive, `valid_to = NA` open-ended; the time of day plays no part). A
curve whose `valid_from` is `NA` never matches inside a set.

Counts of rows set to `NA` are reported as warnings, not errors: one for
stages below the lowest limb and, for a set, one for rows outside every
validity window. The input object is not modified. The output keeps the
input columns (such as `quality`), replaces `value` with discharge, sets
`measure_notation` to the single label given (so the result has one
measure whatever the input had), and adds `doubtful`, which is `NA`
where no limb applied. `from_date` and `to_date` are copied from
`level`. See also
[`apply_inverse_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_inverse_rating.md)
for the reverse conversion and
[`check_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/check_limb_continuity.md)
to inspect a curve before using it.

## Examples

``` r
if (FALSE) { # \dontrun{
limbs <- data.table::data.table(
  lower    = c(0.00, 0.50),
  upper    = c(0.50,  Inf),
  C        = c(12.25, 23.25),
  a        = c(-0.003, -0.098),
  b        = c(1.641, 2.706),
  doubtful = c(FALSE, TRUE)
)
rc    <- FlodeRatingCurve(limbs, station_id = "510310", source = "WISKI")
flow  <- apply_rating(level_obj, rc)
} # }
```
