# S7 class for a time-varying collection of rating curves

Groups multiple
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
objects that each apply over a distinct calendar period — for instance
to account for channel changes, re-surveys, or shift corrections.
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
uses `valid_from` / `valid_to` on each curve to select the correct
rating for every observation.

## Usage

``` r
FlodeRatingSet(curves, station_id = NA_character_)
```

## Arguments

- curves:

  A `list` of
  [FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
  objects with non-overlapping validity periods.

- station_id:

  Character. Station identifier shared across all curves.

## Details

The constructor accepts a single
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
and wraps it in a list. Validation checks that the list is non-empty,
every element is a
[FlodeRatingCurve](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md),
and no two validity windows overlap. Windows are closed on both ends (a
curve ending on 2020-03-31 and one starting on the same day overlap) and
`valid_to = NA` is open-ended. Only pairs of curves that both have a
`valid_from` are compared, so a curve without one escapes the check;
such a curve is also never selected by
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md),
which matches rows on the window.

The order of curves in the list does not matter, and the set's
`station_id` is not compared with the `station_id` of its curves.
