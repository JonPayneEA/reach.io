# Map a parameter name to a framework data type code

Converts parameter names used internally (`"flow"`, `"level"`,
`"rainfall"`) to the framework data type codes (`"Q"`, `"H"`, `"P"`).

## Usage

``` r
param_to_data_type(parameter)
```

## Arguments

- parameter:

  Character vector. One or more parameter names.

## Value

Character vector of data type codes, NA for unrecognised values.

## Details

The lookup table also covers `"soil_moisture"` (`"SM"`), `"snow"`
(`"SWE"`) and `"pe"` (`"PE"`), although only flow, level and rainfall
can currently be downloaded or read back as S7 objects. Lookup is exact
and case-sensitive, and returns `NA` rather than an error for unknown
names; the download and ingest paths that need a code turn that `NA`
into an error.

## Examples

``` r
param_to_data_type("flow")     # "Q"
#> [1] "Q"
param_to_data_type("rainfall") # "P"
#> [1] "P"
```
