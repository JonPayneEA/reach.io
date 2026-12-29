# Package index

## Set up and discover

- [`setup_hydro_store()`](https://jonpaynea.github.io/reach.io/reference/setup_hydro_store.md)
  : Set up the hydrometric data store directory structure
- [`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
  : Find stations matching a set of identifiers
- [`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md)
  : Get measure metadata from the EA Hydrology API
- [`record_span()`](https://jonpaynea.github.io/reach.io/reference/record_span.md)
  : First and last reading of a measure

## Download

- [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
  : Download hydrology readings from the EA Hydrology API
- [`download_nrfa_peak_flows()`](https://jonpaynea.github.io/reach.io/reference/download_nrfa_peak_flows.md)
  : Download the NRFA Peak Flow Dataset
- [`fetch_readings()`](https://jonpaynea.github.io/reach.io/reference/fetch_readings.md)
  : Fetch readings for a single measure (synchronous API)
- [`make_date_chunks()`](https://jonpaynea.github.io/reach.io/reference/make_date_chunks.md)
  : Split a date range into annual chunks

## Read a file

- [`read_hyrad()`](https://jonpaynea.github.io/reach.io/reference/read_hyrad.md)
  : Read a catchment average exported from HYRAD

## Performance testing events

- [`read_performance_events()`](https://jonpaynea.github.io/reach.io/reference/read_performance_events.md)
  : Read the performance testing events
- [`download_event_data()`](https://jonpaynea.github.io/reach.io/reference/download_event_data.md)
  : Fetch the record around each event

## Read from the store

- [`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
  : Read raw data for a single gauge from the Bronze store
- [`read_bronze_multi()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_multi.md)
  : Read Bronze data for multiple gauges
- [`read_bronze_catchment()`](https://jonpaynea.github.io/reach.io/reference/read_bronze_catchment.md)
  : Read Bronze data for all gauges in a catchment
- [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  : Read QC-flagged data for a single gauge from the Silver store
- [`read_silver_multi()`](https://jonpaynea.github.io/reach.io/reference/read_silver_multi.md)
  : Read Silver data for multiple gauges
- [`read_silver_catchment()`](https://jonpaynea.github.io/reach.io/reference/read_silver_catchment.md)
  : Read Silver data for all gauges in a catchment

## Pipeline

- [`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md)
  : Build the master gauge registry Parquet table
- [`route_gauge()`](https://jonpaynea.github.io/reach.io/reference/route_gauge.md)
  : Route a single gauge fetch to the correct source system
- [`fetch_from_hde()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_hde.md)
  : Fetch data from the EA Hydrology Data Explorer (HDE)
- [`fetch_from_wiski()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_wiski.md)
  : Fetch data from WISKI / KiWIS
- [`fetch_from_wiski_all()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_wiski_all.md)
  : Fetch data from a WISKI .all export file
- [`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
  : Ingest a WISKI .all export file to partitioned Bronze Parquet
- [`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
  : Run a parallelised backfill across all active gauges
- [`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
  : Run an incremental sync across all active gauges

## Catalogue

- [`list_available_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_available_gauges.md)
  : List all gauges available in the Bronze store
- [`summarise_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_coverage.md)
  : Summarise date coverage for Bronze store gauges
- [`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md)
  : Identify missing timesteps for a Bronze gauge series
- [`list_silver_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_silver_gauges.md)
  : List all gauges available in the Silver store
- [`summarise_silver_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_silver_coverage.md)
  : Summarise QC coverage for Silver store gauges
- [`check_silver_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_silver_gaps.md)
  : Identify missing timesteps for a Silver gauge series

## Potential evaporation

- [`fit_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/fit_pe_sine.md)
  : Fit a sine curve to an observed PE series
- [`generate_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/generate_pe_sine.md)
  : Generate a synthetic daily PE series from sine curve parameters
- [`compare_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/compare_pe_sine.md)
  : Compare an observed PE series against a fitted sine curve
- [`regionalise_pe_sine()`](https://jonpaynea.github.io/reach.io/reference/regionalise_pe_sine.md)
  : Regionalise PE sine parameters by pooling fitted gauges

## Output formats

- [`format_for_pdm()`](https://jonpaynea.github.io/reach.io/reference/format_for_pdm.md)
  : Format a time series for PDM for PCs software
- [`format_for_fmp()`](https://jonpaynea.github.io/reach.io/reference/format_for_fmp.md)
  : Export flow time series to Flood Modeller Pro Bespoke Format 1

## Store paths, schema and provenance

- [`apply_bronze_schema()`](https://jonpaynea.github.io/reach.io/reference/apply_bronze_schema.md)
  : Apply the framework Bronze Parquet schema to a data.table
- [`bronze_path()`](https://jonpaynea.github.io/reach.io/reference/bronze_path.md)
  : Build the Bronze Parquet file path for a dataset
- [`silver_path()`](https://jonpaynea.github.io/reach.io/reference/silver_path.md)
  : Build the Silver Parquet file path for a dataset
- [`make_dataset_id()`](https://jonpaynea.github.io/reach.io/reference/make_dataset_id.md)
  : Generate a Bronze dataset ID
- [`param_to_data_type()`](https://jonpaynea.github.io/reach.io/reference/param_to_data_type.md)
  : Map a parameter name to a framework data type code
- [`source_to_supplier()`](https://jonpaynea.github.io/reach.io/reference/source_to_supplier.md)
  : Map a source_system value to a supplier code
- [`write_provenance_record()`](https://jonpaynea.github.io/reach.io/reference/write_provenance_record.md)
  : Write a Bronze provenance record to the Hydrometric Data Register

## Utilities

- [`cumsum_na()`](https://jonpaynea.github.io/reach.io/reference/cumsum_na.md)
  : Cumulative sum treating NA as zero contribution
- [`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md)
  : Snap or drop off-grid timestamps in a 15-min data.table
- [`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
  : Double-mass plot for hydrological volume or rainfall-depth
  comparison (trial)

## Silver quality control

- [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  : Promote a Bronze flow dataset to Silver tier with QC flags
- [`qc_h_stage_flow_consistency()`](https://jonpaynea.github.io/reach.io/reference/qc_h_stage_flow_consistency.md)
  : Detect stage–flow consistency failures (standalone utility)
- [`qc_p_dry_run()`](https://jonpaynea.github.io/reach.io/reference/qc_p_dry_run.md)
  : Detect extended dry runs during known wet periods (standalone
  utility)
- [`qc_p_temporal_consistency()`](https://jonpaynea.github.io/reach.io/reference/qc_p_temporal_consistency.md)
  : Detect rainfall isolated from neighbouring gauges (standalone
  utility)
