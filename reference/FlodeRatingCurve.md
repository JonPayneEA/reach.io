# S7 class for a multi-limb stage-discharge rating curve

Holds the limb table for a single rating and an optional validity
window. The rating equation applied within each limb is:

## Usage

``` r
FlodeRatingCurve(
  limbs,
  valid_from = NA,
  valid_to = NA,
  station_id = NA_character_,
  source = NA_character_
)
```

## Arguments

- limbs:

  A `data.table` with one row per rating limb and columns:

  `lower`

  :   Lower stage boundary (m). The first limb's lower bound is
      typically 0 or the channel invert.

  `upper`

  :   Upper stage boundary (m). The final limb should have `upper = Inf`
      to handle all stages above the highest measured point.

  `C`

  :   Multiplier (positive numeric).

  `a`

  :   Stage offset / datum correction (numeric). Flow is zero when \\h
      \le a\\.

  `b`

  :   Exponent (positive numeric, typically 1.5–3).

  `doubtful`

  :   Logical flag. `TRUE` marks extrapolated (usually out-of-bank)
      limbs whose rated flows should not be plotted or used
      uncritically.

  Rows must be sorted by `lower` (ascending) and boundaries must be
  contiguous (`upper[i]` == `lower[i+1]`).

- valid_from:

  Date (or `NA`). Start of the period this curve applies.

- valid_to:

  Date (or `NA`). End of the period (`NA` = open-ended / still current).

- station_id:

  Character. Station identifier (free-text, for labelling).

- source:

  Character. Origin of the curve (e.g. `"WISKI"`, `"manual"`).

## Details

\$\$Q = C \cdot (h - a)^b\$\$

where \\h\\ is gauge stage (m), \\Q\\ is discharge (m³/s), and \\C\\,
\\a\\, \\b\\ are per-limb parameters.

The constructor accepts any `data.frame`. Common column spellings (for
example `Lower.level`, `multiplier`, `datum`, `exponent`, `flag`) are
renamed to `lower`, `upper`, `C`, `a`, `b` and `doubtful`, those columns
are coerced to numeric (`doubtful` to logical), and the result is
validated. The table you pass in is not modified.

Validation rejects a curve unless:

- all six columns are present and there is at least one limb;

- `C`, `a` and `b` are finite, with `C > 0` and `b > 0`;

- each limb has `lower < upper`, limbs are sorted by `lower`, and
  `upper[i]` equals `lower[i + 1]` to within 1e-9 m;

- `valid_from` and `valid_to` are each `NA` or a `Date`.

Contiguity is checked on **stage** only. Whether adjacent limbs give the
same *discharge* at their shared stage is a separate question: see
[`check_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/check_limb_continuity.md)
and
[`fix_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/fix_limb_continuity.md).
The order of `valid_from` and `valid_to`, and the content of
`station_id`, are not checked.

How a curve is applied by
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md):
limb `i` covers `[lower[i], upper[i])`, so a stage exactly on a junction
is rated by the upper limb; a stage below the first `lower` has no
rating (`NA`); a stage above the last `upper` is extrapolated with the
last limb; and a stage at or below `a` gives zero discharge.
