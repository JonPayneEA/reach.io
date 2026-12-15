# Detect rainfall isolated from neighbouring gauges (standalone utility)

Rain recorded at a site while all (or most) neighbouring gauges report
zero suggests a localised instrument artefact rather than a genuine
event. This check requires neighbour readings and is therefore not
applied automatically inside
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md).

## Usage

``` r
qc_p_temporal_consistency(
  value,
  neighbours,
  isolation_threshold = 0.2,
  isolation_fraction = 0.8
)
```

## Arguments

- value:

  Numeric vector of 15-min rainfall increments (mm).

- neighbours:

  Matrix or data.frame with one row per timestep and one column per
  neighbouring gauge. Values are 15-min increments (mm).

- isolation_threshold:

  Numeric. Values at or below this level are treated as "zero rain" when
  assessing neighbours. Default 0.2 mm.

- isolation_fraction:

  Numeric (0–1). Fraction of neighbours that must report zero for the
  isolation check to fire. Default 0.8.

## Value

Logical vector; `TRUE` where isolated rainfall is detected.

## Note

Quality control is outside the scope of `reach.io` (input/output only).
This function will move to the `reach.validate` package in a future
release and be deprecated here once that package is available.
