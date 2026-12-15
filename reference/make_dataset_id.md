# Generate a Bronze dataset ID

Produces a dataset ID in the format specified by the Hydrometric Data
Framework (Appendix A): `[SupplierCode]_[SiteID]_[DataType]_[YYYYMMDD]`
e.g. `EA_39001_Q_20260115`.

## Usage

``` r
make_dataset_id(
  supplier_code,
  site_id,
  data_type,
  received_date = Sys.Date(),
  trace = NULL
)
```

## Arguments

- supplier_code:

  Character. Supplier code, e.g. `"EA"`, `"WISKI"`, `"MO"`. Use
  [`source_to_supplier()`](https://jonpaynea.github.io/reach.io/reference/source_to_supplier.md)
  to derive from `source_system`.

- site_id:

  Character. Gauge or site identifier.

- data_type:

  Character. Framework data type code: `"Q"`, `"H"`, `"P"`, `"SM"`,
  `"SWE"` or `"PE"`. Use
  [`param_to_data_type()`](https://jonpaynea.github.io/reach.io/reference/param_to_data_type.md)
  to derive from parameter name.

- received_date:

  Date or character. Date the data was received or ingested. Defaults to
  today.

- trace:

  Character or `NULL`. Optional parameter-level trace code to
  disambiguate multiple series with the same station and data type. For
  WISKI `.all` data this is derived from the third segment of the
  `Time series Name` field (e.g. `"sg_ds"` from
  `"THM/3401TH/SG_DS/15m.Cmd.RelAbs.P"`). `NULL` (default) omits the
  trace and produces the standard four-part ID.

## Value

A length-1 character string.

## Details

When `trace` is supplied, a parameter-level discriminator is inserted
before the date:
`[SupplierCode]_[SiteID]_[DataType]_[Trace]_[YYYYMMDD]`. This is used by
the WISKI `.all` ingestor to distinguish multiple time series for the
same station that share a data type — for example upstream stage (`sg`)
and downstream stage (`sg_ds`) at the same WISKI station number.

The trailing `YYYYMMDD` is the *received* date, not an observation date.
Because Bronze is append-only, the same series ingested on different
days gets different IDs (and so different files), whereas re-ingesting
on the same day produces the same ID, and the writer merges into that
day's files. Readers rely on this layout:
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
orders files by the trailing date to decide which copy of a duplicated
observation is the most recent, and strips it again to recognise rows of
the same series.

An empty-string `trace` is treated like `NULL`. Nothing is validated or
sanitised: the components are pasted as given, so a `_` or `/` inside
one would make the ID ambiguous to parse or alter the path built by
[`bronze_path()`](https://jonpaynea.github.io/reach.io/reference/bronze_path.md).

## Examples

``` r
make_dataset_id("EA", "39001", "Q")
#> [1] "EA_39001_Q_20261215"
make_dataset_id("WISKI", "2723TH", "H", received_date = "2026-01-15")
#> [1] "WISKI_2723TH_H_20260115"
make_dataset_id("WISKI", "3401TH", "H", trace = "sg_ds")
#> [1] "WISKI_3401TH_H_sg_ds_20261215"
```
