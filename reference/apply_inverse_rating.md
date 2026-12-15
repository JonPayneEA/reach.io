# Convert rated discharge back to stage using an inverse rating curve

Applies the inverse of the stage-discharge equation \\Q = C(h - a)^b\\,
solving for \\h\\:

## Usage

``` r
apply_inverse_rating(flow, rating, measure_notation = "rated_level")
```

## Arguments

- flow:

  A
  [FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md)
  or
  [FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md)
  object.

- rating:

  A
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
  or
  [FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md).

- measure_notation:

  Character scalar placed in the `measure_notation` column of the
  output. Defaults to `"rated_level"`.

## Value

A
[FlodeLevel_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_Daily.md)
or
[FlodeLevel_15min](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_15min.md)
object matching the timestep of `flow`. Stage values are in metres. Flow
values of `NA` or below zero are returned as `NA`.

## Details

\$\$h = \left(\frac{Q}{C}\right)^{1/b} + a\$\$

to each observation in a
[FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md)
or
[FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md)
object and returns a
[FlodeLevel_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_Daily.md)
or
[FlodeLevel_15min](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_15min.md)
object of the same period.

When `rating` is a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md),
each observation is matched to the applicable
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
by date, exactly as
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
does for the forward direction.

**Discontinuity gaps:** Where consecutive limbs do not meet at their
shared boundary (i.e.
[`check_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/check_limb_continuity.md)
reports a non-zero gap), a flow value that falls inside the gap is
mapped to the junction stage (the upper boundary of the lower limb). Use
[`fix_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/fix_limb_continuity.md)
to remove gaps before inverting if this behaviour is undesirable.

Each flow is inverted as follows:

- An `NA` or negative flow gives `NA`. A zero flow gives the first
  limb's `lower`, not the datum `a`.

- A positive flow is assigned to the first limb whose discharge at its
  upper boundary (from that limb's own equation) reaches the flow, then
  inverted with the equation above. If limbs overlap in discharge
  because the curve steps down at a junction, the lower limb wins. Flows
  above the last limb are extrapolated with the last limb.

- A flow inside a gap between limbs gives the junction stage (see
  above).

- A flow below the discharge the first limb gives at its own `lower` is
  inverted by extending the first limb below that stage, whereas
  [`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
  returns `NA` for such stages, so a round trip is not exact there.

As in
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md),
a single
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
is applied to every row regardless of its validity dates, while a
[FlodeRatingSet](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md)
matches each row on its `date` column and sets rows outside every window
to `NA` with a warning. No other warnings are issued. The `doubtful`
column of the flow object, if present, is dropped because stage has no
such flag, and `measure_notation` is replaced by the single label given.
The input is not modified.

## See also

[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
for the forward direction;
[`check_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/check_limb_continuity.md)
to inspect gaps before inverting.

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
level <- apply_inverse_rating(flow, rc)
} # }
```
