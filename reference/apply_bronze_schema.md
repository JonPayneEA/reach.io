# Apply the framework Bronze Parquet schema to a data.table

Selects and coerces columns to match the mandatory Bronze schema defined
in Section 7.2 of the Hydrometric Data Framework. Input columns are
mapped from internal names to framework names. Any column not in the
schema is dropped.

## Usage

``` r
apply_bronze_schema(
  dt,
  dataset_id,
  site_id,
  data_type,
  timestamp_col = "dateTime",
  value_col = "value",
  supplier_flag_col = NULL,
  period = NA_character_
)
```

## Arguments

- dt:

  A `data.table` of raw readings.

- dataset_id:

  Character. The Bronze dataset ID for this dataset.

- site_id:

  Character. Supplier site identifier.

- data_type:

  Character. Framework data type code.

- timestamp_col:

  Character. Name of the datetime column in `dt`. Default `"dateTime"`.

- value_col:

  Character. Name of the value column in `dt`. Default `"value"`.

- supplier_flag_col:

  Character or NULL. Name of the supplier quality flag column in `dt`.
  NULL produces NA for all rows.

- period:

  Character or NA. Temporal resolution of the series, e.g. `"15min"`,
  `"hourly"`, `"daily"`. Stored verbatim in the `period` column. Default
  `NA_character_`.

## Value

A `data.table` conforming to the Bronze schema.

## Details

Mandatory output columns:

- `timestamp`:

  POSIXct UTC. Full observation datetime, including sub-daily time for
  instantaneous readings (15-min, hourly). For daily aggregates (mean,
  max, min) the time component is midnight UTC — the time-of-occurrence
  (e.g. time of peak flow) is not available from the EA Hydrology API
  readings endpoint and must be derived from the sub-daily series
  separately.

- `value`:

  float64. Observed value as received.

- `supplier_flag`:

  character. Quality code from supplier, or NA.

- `dataset_id`:

  character. Bronze dataset ID. Join key to register.

- `site_id`:

  character. Supplier site identifier.

- `data_type`:

  character. Framework code: Q, H, P, SM, SWE.

- `period`:

  character. Temporal resolution of the series, e.g. `"15min"`,
  `"hourly"`, `"daily"`. `NA` when unknown.

This is a pure reshaping step: it builds a new table, leaves `dt`
untouched and writes nothing. The API download path (`handle_output()`),
the fetchers behind
[`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
and
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
all call it, so every Bronze file shares one column set and order
whichever route produced it.

`dataset_id`, `site_id`, `data_type` and `period` are single values
recycled over all rows, so one call describes one series. A
`timestamp_col` that is not already `POSIXct` is converted as UTC; an
existing `POSIXct` is kept as is, and the writers partition by its UTC
calendar year. The value column is coerced with
[`as.double()`](https://rdrr.io/r/base/double.html), so non-numeric text
becomes `NA` with a warning.

Rows are not filtered here. Missing values pass through unchanged, and
rows with a missing timestamp are only dropped (with a warning) when the
table is written by `.write_bronze_by_year()`. A `supplier_flag_col`
that is `NULL` or absent from `dt` quietly gives an all-`NA` flag
column, so a misspelt column name is not reported.

## Examples

``` r
if (FALSE) { # \dontrun{
bronze_dt <- apply_bronze_schema(
  dt            = raw_dt,
  dataset_id    = "EA_39001_Q_20260115",
  site_id       = "39001",
  data_type     = "Q",
  timestamp_col = "dateTime",
  value_col     = "value",
  supplier_flag_col = "quality",
  period        = "15min"
)
} # }
```
