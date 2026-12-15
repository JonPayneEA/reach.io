# Check that rating limbs connect at their shared boundaries

At each junction between limb \\i\\ and limb \\i+1\\, evaluates the
rating equation from both limbs at the shared boundary stage and reports
the absolute and relative Q difference. A junction is considered
connected when the relative gap is within `tol_pct`.

## Usage

``` r
check_limb_continuity(x, ...)
```

## Arguments

- x:

  A
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md).

- ...:

  Arguments passed to the method. For a
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md):
  `tol_pct`, a numeric scalar giving the percentage tolerance for
  declaring a junction connected (default `1`, i.e. 1 per cent).

## Value

A `data.table` (returned invisibly) with one row per junction and
columns:

- `junction`:

  Label, e.g. `"1-2"`.

- `h_junction`:

  Stage at the boundary (m).

- `Q_lower_limb`:

  Q from the lower limb at the boundary (m³/s).

- `Q_upper_limb`:

  Q from the upper limb at the boundary (m³/s).

- `gap_m3s`:

  Signed difference `Q_upper - Q_lower` (m³/s).

- `gap_pct`:

  Relative gap as a percentage of `Q_lower_limb`.

- `connected`:

  Logical. `TRUE` when `abs(gap_pct)` \<= `tol_pct`.

## Details

Use
[`fix_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/fix_limb_continuity.md)
to correct any discontinuities by adjusting the `C` parameters.

Each junction is evaluated with the two limbs' own `C`, `a` and `b` at
the shared stage `upper[i]`, with `(h - a)` floored at zero. `gap_m3s`
keeps its sign (upper minus lower limb), but `gap_pct` is unsigned and
is taken relative to the lower limb's discharge. When that discharge is
zero (the junction is at or below the lower limb's `a`) the percentage
is undefined, so `gap_pct` is `NA` and the junction counts as **not**
connected, even if both limbs give zero.

A curve with one limb has no junctions: a message is printed and an
empty table returned. Otherwise a message says how many junctions exceed
`tol_pct`; when any do, the failing rows are also printed to the
console. The full table is returned invisibly in either case. The curve
is not modified; see
[`fix_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/fix_limb_continuity.md)
to correct it.

## Examples

``` r
if (FALSE) { # \dontrun{
check_limb_continuity(rc)
check_limb_continuity(rc, tol_pct = 0.5)
} # }
```
