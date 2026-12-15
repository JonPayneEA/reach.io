# Build the Silver Parquet file path for a dataset

Constructs the Silver file path following the framework folder
structure: `silver/<category>/<data_type>/<YYYY>/<dataset_id>.parquet`

## Usage

``` r
silver_path(output_dir, category, data_type, dataset_id, year = NULL)
```

## Arguments

- output_dir:

  Character. Root store directory.

- category:

  Character. Data category, e.g. `"hydrometric"`.

- data_type:

  Character. Framework data type code, e.g. `"Q"`.

- dataset_id:

  Character. Bronze dataset ID. Unless `year` is given, the year is
  parsed from the trailing eight-digit date component.

- year:

  Character or integer or `NULL`. Year folder to use. `NULL` (default)
  takes it from `dataset_id` (the received year); pass the observation
  year to file by when the data was observed.

## Value

Character. Full file path including filename.

## Details

The Silver tier drops the supplier code level present in Bronze, as
promoted data is normalised to a common schema regardless of origin.

By default the `<YYYY>` folder is taken from the date at the end of
`dataset_id`, which is the date the data was *received*. Silver, like
Bronze (see
[`bronze_path()`](https://jonpaynea.github.io/reach.io/reference/bronze_path.md)),
is filed by *observation* year, so
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
always passes `year` explicitly and writes one file per dataset and
calendar year; date-range reads that narrow by year folder (such as
[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
with `start`/`end`) rely on that. The received-year default exists only
for backwards compatibility and for callers that file a whole dataset
under one folder. Silver files written by older versions used the
received year and should be re-promoted. The function only builds a
path; it creates no directories.

## Examples

``` r
silver_path("data/hydrometric", "hydrometric", "Q", "EA_39001_Q_20260115")
#> [1] "data/hydrometric/silver/hydrometric/Q/2026/EA_39001_Q_20260115.parquet"
silver_path("data/hydrometric", "hydrometric", "Q", "EA_39001_Q_20260115",
            year = 2020)
#> [1] "data/hydrometric/silver/hydrometric/Q/2020/EA_39001_Q_20260115.parquet"
```
