# Adjust rating limb C parameters to enforce continuity at junctions

For each junction between limb \\i\\ and limb \\i+1\\, computes the
discharge produced by the lower limb at the boundary stage and sets
\\C\_{i+1}\\ of the upper limb so that it produces the same discharge at
that stage. The shape of each limb (parameters \\a\\ and \\b\\) is
preserved; only \\C\\ is rescaled.

## Usage

``` r
fix_limb_continuity(x, ...)
```

## Arguments

- x:

  A
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md).

- ...:

  Additional arguments for methods. The
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
  method takes none.

## Value

A new
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
with updated `C` values. A message is printed for each limb showing the
old and new `C` and the percentage change.

## Details

Adjustment propagates upward from limb 1 (the anchor), so a change to
\\C_2\\ feeds into the computation of \\C_3\\, and so on. The anchor
limb's \\C\\ is never modified.

Junctions are processed from the lowest upward and each is forced to
match exactly; there is no tolerance, so a junction that already agreed
within
[`check_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/check_limb_continuity.md)'s
tolerance still has its `C` nudged (usually by a tiny percentage). Each
new `C` is computed from the limb below as already corrected, so a
change at one junction carries through to all later limbs. Only `C` of
limbs 2 and up is rescaled, so every rated flow within such a limb moves
by the same factor as its `C`; flows in limb 1 are unchanged. `lower`,
`upper`, `a`, `b` and `doubtful` are untouched.

A junction is skipped with a warning (the limb keeps its `C`, and later
junctions continue from that unchanged value) when the junction stage is
at or below the upper limb's `a` (that limb gives zero flow whatever `C`
is, so `C` cannot be solved) or when the lower limb gives zero or
negative flow there (the new `C` would be zero, which a
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
forbids).

The original object is not changed; the result keeps the validity dates,
`station_id` and `source`, and is re-validated by the constructor. A
single-limb curve is returned as is, with a message. Nothing is written
to the store: use
[`save_rating()`](https://jonpaynea.github.io/reach.io/reference/save_rating.md)
to keep the corrected curve.

## Examples

``` r
if (FALSE) { # \dontrun{
check_limb_continuity(rc)      # inspect before
rc_fixed <- fix_limb_continuity(rc)
check_limb_continuity(rc_fixed) # verify after
} # }
```
