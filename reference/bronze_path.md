# Build the Bronze Parquet file path for a dataset

Constructs the file path following the framework folder structure:
`bronze/<Category>/<SupplierCode>/<DataType>/<YYYY>/<DatasetID>.parquet`

## Usage

``` r
bronze_path(
  output_dir,
  category,
  supplier_code,
  data_type,
  dataset_id,
  year = NULL
)
```

## Arguments

- output_dir:

  Character. Root store directory.

- category:

  Character. Data category from the gauge registry, e.g.
  `"hydrometric"`, `"radarH19"`, `"MOSES"`.

- supplier_code:

  Character. Supplier code, e.g. `"EA"`.

- data_type:

  Character. Framework data type code.

- dataset_id:

  Character. Full Bronze dataset ID.

- year:

  Character or integer or `NULL`. Year directory to use. When `NULL`
  (default) the year is extracted from the date portion of `dataset_id`.
  Supply an explicit value to partition by data year rather than ingest
  year (e.g. when writing one file per calendar year of observations).

## Value

Character. Full file path including filename.

## Details

Only builds a string: nothing is created on disk and no component is
checked. The two possible meanings of `<YYYY>` matter here. With
`year = NULL` it is the *received* year, taken from the last eight
characters of `dataset_id`; every Bronze writer instead passes the
*observation* year explicitly (via `.write_bronze_by_year()`), which is
what
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
expects when it narrows the search by `start` and `end`. Use the default
only if you really want a path keyed on ingest date.

## Examples

``` r
bronze_path("data/hydrometric", "hydrometric", "EA", "Q", "EA_39001_Q_20260115")
#> [1] "data/hydrometric/bronze/hydrometric/EA/Q/2026/EA_39001_Q_20260115.parquet"
bronze_path("data/hydrometric", "hydrometric", "EA", "Q", "EA_39001_Q_20260115", year = 2020)
#> [1] "data/hydrometric/bronze/hydrometric/EA/Q/2020/EA_39001_Q_20260115.parquet"
```
