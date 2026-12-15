# Write a Bronze provenance record to the Hydrometric Data Register

Appends a provenance record row to the register CSV file for a Bronze
file. This satisfies the Section 4.2 requirement that every Bronze
dataset has a complete provenance record before storage.

## Usage

``` r
write_provenance_record(
  register_path,
  dataset_id,
  supplier,
  supplier_code,
  site_id,
  data_type,
  time_period_start,
  time_period_end,
  temporal_resolution,
  method_of_receipt,
  file_path,
  received_by = Sys.info()[["user"]],
  units = NA_character_,
  supplier_quality_flags = NA_character_,
  known_limitations = NA_character_,
  notes = NA_character_
)
```

## Arguments

- register_path:

  Character. Path to the register CSV file. Typically
  `hydrometric/register/hydrometric_data_register.csv`.

- dataset_id:

  Character. Bronze dataset ID.

- supplier:

  Character. Supplier name, e.g. `"Environment Agency"`.

- supplier_code:

  Character. Supplier code, e.g. `"EA"`.

- site_id:

  Character. Gauge or site identifier.

- data_type:

  Character. Framework data type code.

- time_period_start:

  Character. Start date of the dataset (YYYY-MM-DD).

- time_period_end:

  Character. End date of the dataset (YYYY-MM-DD).

- temporal_resolution:

  Character. Time step, e.g. `"15min"`, `"daily"`.

- method_of_receipt:

  Character. How the data was obtained, e.g. `"API pull"`, `"FTP"`,
  `"bulk file"`, `"WISKI .all export"`.

- file_path:

  Character. Storage path of the Bronze Parquet file.

- received_by:

  Character. Name of the Custodian who ingested the data. Defaults to
  `Sys.info()[["user"]]`.

- units:

  Character or NULL. Units as stated by the supplier.

- supplier_quality_flags:

  Character or NULL. Description of any quality codes provided by the
  supplier.

- known_limitations:

  Character or NULL. Limitations stated by supplier.

- notes:

  Character or NULL. Any unusual aspects of the delivery.

## Value

The provenance record as a one-row `data.table`, invisibly.

## Details

The register CSV is created if it does not exist. Each row follows the
field list in Section 10.1 of the framework and describes one Bronze
*file*: a dataset is written as one file per observation year, so
several rows can share a `dataset_id` (see Details).

Because Bronze is written one file per observation year, a single ingest
produces several records: they share `dataset_id` but each carries its
own `file_path` and the `time_period_start`/`time_period_end` of that
file. Use `file_path` (not `dataset_id`) to identify a physical file.

`tier` (`"Bronze"`), `status` (`"Active"`) and `file_format_received`
(`"Parquet"`) are fixed, and `date_received` is always the date of this
call ([`Sys.Date()`](https://rdrr.io/r/base/Sys.time.html)), not the
date embedded in `dataset_id`; the two differ if
[`make_dataset_id()`](https://jonpaynea.github.io/reach.io/reference/make_dataset_id.md)
was given an earlier `received_date`.

Rows are appended with
[`data.table::fwrite()`](https://rdrr.io/pkg/data.table/man/fwrite.html),
which does not check the existing header, so the column set and order
must not change between calls. The write is also not safe for concurrent
use, so call it only from the main R process; the orchestrators
([`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md),
[`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md))
have parallel workers return their records and append them afterwards.
The parent directory is created if needed, one message is printed per
record, and the record is returned invisibly. See
[`make_dataset_id()`](https://jonpaynea.github.io/reach.io/reference/make_dataset_id.md)
and
[`bronze_path()`](https://jonpaynea.github.io/reach.io/reference/bronze_path.md)
for how `dataset_id` and `file_path` are normally derived.

## Examples

``` r
if (FALSE) { # \dontrun{
write_provenance_record(
  register_path       = "data/hydrometric/register/register.csv",
  dataset_id          = "EA_39001_Q_20260115",
  supplier            = "Environment Agency",
  supplier_code       = "EA",
  site_id             = "39001",
  data_type           = "Q",
  time_period_start   = "2020-01-01",
  time_period_end     = "2024-12-31",
  temporal_resolution = "15min",
  method_of_receipt   = "API pull",
  file_path           = file.path("data/hydrometric/bronze/hydrometric/EA/Q/2024",
                                  "EA_39001_Q_20260115.parquet")
)
} # }
```
