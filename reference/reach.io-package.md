# reach.io: Hydrometric Data Pipeline Tools for the Environment Agency API

A hydrometric data pipeline toolkit covering the full journey from raw
EA data sources through to partitioned Parquet Bronze storage.

## Details

### API download tools

- [`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
  – look up stations by identifier or location

- [`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md)
  – fetch available measure time series metadata

- [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
  – download readings for one or more parameters

### Setup

- [`setup_hydro_store()`](https://jonpaynea.github.io/reach.io/reference/setup_hydro_store.md)
  – create the hydrometric data store directory structure

### Pipeline tools

- [`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md)
  – build the master gauge registry Parquet table

### Schema and provenance tools (Hydrometric Data Framework v1.3)

- [`make_dataset_id()`](https://jonpaynea.github.io/reach.io/reference/make_dataset_id.md)
  – generate a Bronze dataset ID

- [`source_to_supplier()`](https://jonpaynea.github.io/reach.io/reference/source_to_supplier.md)
  – map source_system to supplier code

- [`param_to_data_type()`](https://jonpaynea.github.io/reach.io/reference/param_to_data_type.md)
  – map parameter name to framework data type code

- [`apply_bronze_schema()`](https://jonpaynea.github.io/reach.io/reference/apply_bronze_schema.md)
  – apply the mandatory Bronze Parquet schema

- [`bronze_path()`](https://jonpaynea.github.io/reach.io/reference/bronze_path.md)
  – construct the Bronze file path (Appendix C layout)

- [`write_provenance_record()`](https://jonpaynea.github.io/reach.io/reference/write_provenance_record.md)
  – append a provenance record to the register

- [`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
  – dispatch a gauge fetch to the correct source system

- [`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
  – ingest WISKI .all exports to partitioned Parquet

- [`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
  – parallelised backfill orchestrator with logging

- [`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
  – incremental sync from high watermark per gauge

## See also

Useful links:

- <https://jonpaynea.github.io/reach.io/>

- <https://github.com/JonPayneEA/reach.io>

- Report bugs at <https://github.com/JonPayneEA/reach.io/issues>

## Author

**Maintainer**: Jonathan Payne
<jonathan.payne@environment-agency.gov.uk>

Authors:

- Jonathan Payne <jonathan.payne@environment-agency.gov.uk>
