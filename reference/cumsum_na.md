# Cumulative sum treating NA as zero contribution

Replacement for [`cumsum()`](https://rdrr.io/r/base/cumsum.html) that
treats `NA` values as contributing zero to the running total rather than
propagating `NA` through all subsequent values. Useful for accumulating
rainfall or volume series where missing timesteps should not reset the
cumulative total.

## Usage

``` r
cumsum_na(x)
```

## Arguments

- x:

  A numeric vector.

## Value

A numeric vector of the same length as `x`.

## Examples

``` r
cumsum_na(c(1, NA, 3))  # returns c(1, 1, 4)
#> [1] 1 1 4
cumsum_na(c(NA, NA))    # returns c(0, 0)
#> [1] 0 0
```
