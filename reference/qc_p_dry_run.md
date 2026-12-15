# Detect extended dry runs during known wet periods (standalone utility)

Long sequences of zero rainfall during periods when neighbouring gauges
are recording rain suggest a blocked or frozen gauge. This check
requires an external `wet_period_mask` (a logical vector of the same
length as `value`, `TRUE` where the period is known to be wet) and is
therefore not applied automatically inside
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md).

## Usage

``` r
qc_p_dry_run(value, wet_period_mask, dry_run_min_steps = 12L)
```

## Arguments

- value:

  Numeric vector of 15-min rainfall increments (mm), ordered by time.

- wet_period_mask:

  Logical vector, same length as `value`. `TRUE` indicates the timestep
  falls within a known wet period.

- dry_run_min_steps:

  Integer. Minimum consecutive zero-rainfall steps during a wet period
  to trigger the flag. Default 12 (three hours).

## Value

Logical vector; `TRUE` throughout each flagged dry run.

## Note

Quality control is outside the scope of `reach.io` (input/output only).
This function will move to the `reach.validate` package in a future
release and be deprecated here once that package is available.
