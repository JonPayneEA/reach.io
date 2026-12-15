# Read Bronze data for all gauges in a catchment

Looks up gauge identifiers for the specified catchment from the gauge
registry, then delegates to
[`read_bronze_multi()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_multi.md).

## Usage

``` r
read_bronze_catchment(
  root,
  catchment_id,
  data_type,
  registry,
  catchment_col = "catchment_id",
  ...
)
```

## Arguments

- root:

  Character. Root of the data store.

- catchment_id:

  Character. Catchment identifier to filter the registry on.

- data_type:

  Character. Framework data type code.

- registry:

  A `data.table` or `data.frame` with an id column (`site_id` or
  `gauge_id`) and a catchment column (`catchment_id`, or `catchment`).
  Typically the output of
  [`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md).

- catchment_col:

  Character. Column name in `registry` that holds catchment identifiers.
  Default `"catchment_id"`.

- ...:

  Additional arguments passed to
  [`read_bronze_multi()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_multi.md).

## Value

A named list of S7 `FlodeHydroData` objects, one per gauge in the
catchment that has Bronze data.

## Details

The registry needs an id column (`site_id`, or `gauge_id` as written by
[`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md))
and the catchment column named by `catchment_col`; with the default
`"catchment_id"`, a registry that has `catchment` instead (again as
[`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md)
writes it) is accepted. A gauge appears once per data type in the
registry, so ids are de-duplicated. Gauges are matched on exact equality
with `catchment_id`; the registry's own `data_type`, `category` and
`source_system` are not consulted, so the single `data_type` you pass is
requested for every gauge, with the default `supplier_code = "EA"`
unless supplied through `...`.

A catchment with no gauges in the registry is an error, whereas
individual gauges that have no Bronze data are skipped with a warning
(see
[`read_bronze_multi()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_multi.md)).

## Examples

``` r
if (FALSE) { # \dontrun{
reg  <- build_gauge_registry("gauges.csv")
objs <- read_bronze_catchment("data/hydro", "Thames_Upper", "P",
                              registry = reg)
} # }
```
