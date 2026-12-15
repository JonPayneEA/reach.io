# Detect stage–flow consistency failures (standalone utility)

Flags timesteps where stage and flow move in opposite directions
consistently over a rolling window — physically implausible for a single
cross-section under normal conditions. This check requires a paired flow
series and is therefore not called automatically inside
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md);
it is exposed as a standalone utility for use in multi-type workflows.

## Usage

``` r
qc_h_stage_flow_consistency(stage, flow, consistency_window = 4L)
```

## Arguments

- stage:

  Numeric vector of stage values, ordered by time.

- flow:

  Numeric vector of flow values the same length as `stage`.

- consistency_window:

  Integer. Rolling window size in timesteps. Default 4.

## Value

Logical vector; `TRUE` where sustained inconsistency is detected.

## Note

Quality control is outside the scope of `reach.io` (input/output only).
This function will move to the `reach.validate` package in a future
release and be deprecated here once that package is available.
