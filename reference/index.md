# Package index

## Set up and discover

- [`setup_hydro_store()`](https://jonpaynea.github.io/reach.io/reference/setup_hydro_store.md)
  : Set up the hydrometric data store directory structure
- [`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
  : Find stations matching a set of identifiers
- [`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md)
  : Get measure metadata from the EA Hydrology API

## Download

- [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
  : Download hydrology readings from the EA Hydrology API
- [`download_nrfa_peak_flows()`](https://jonpaynea.github.io/reach.io/reference/download_nrfa_peak_flows.md)
  : Download the NRFA Peak Flow Dataset
- [`fetch_readings()`](https://jonpaynea.github.io/reach.io/reference/fetch_readings.md)
  : Fetch readings for a single measure (synchronous API)
- [`make_date_chunks()`](https://jonpaynea.github.io/reach.io/reference/make_date_chunks.md)
  : Split a date range into annual chunks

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

## Data classes

- [`FlodeFlow_15min()`](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md)
  : S7 class for 15-minute river flow readings
- [`FlodeFlow_Daily()`](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md)
  : S7 class for daily river flow readings
- [`FlodeLevel_15min()`](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_15min.md)
  : S7 class for 15-minute water level readings
- [`FlodeLevel_Daily()`](https://jonpaynea.github.io/reach.io/reference/FlodeLevel_Daily.md)
  : S7 class for daily water level readings
- [`FlodePotEvap_15min()`](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_15min.md)
  : S7 class for 15-minute potential evaporation (calculated)
- [`FlodePotEvap_Daily()`](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Daily.md)
  : S7 class for daily potential evaporation readings
- [`FlodePotEvap_Hourly()`](https://jonpaynea.github.io/reach.io/reference/FlodePotEvap_Hourly.md)
  : S7 class for hourly potential evaporation readings
- [`FlodeRainfall_15min()`](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_15min.md)
  : S7 class for 15-minute rainfall readings
- [`FlodeRainfall_Daily()`](https://jonpaynea.github.io/reach.io/reference/FlodeRainfall_Daily.md)
  : S7 class for daily rainfall readings
- [`FlodeRatingCurve()`](https://jonpaynea.github.io/reach.io/reference/FlodeRatingCurve.md)
  : S7 class for a multi-limb stage-discharge rating curve
- [`FlodeRatingSet()`](https://jonpaynea.github.io/reach.io/reference/FlodeRatingSet.md)
  : S7 class for a time-varying collection of rating curves
- [`as_data_table()`](https://jonpaynea.github.io/reach.io/reference/as_data_table.md)
  : Extract the readings data.table from a FlodeHydroData object
- [`as_long()`](https://jonpaynea.github.io/reach.io/reference/as_long.md)
  : Reshape a FlodeHydroData object to long format
- [`disagg_to_15min()`](https://jonpaynea.github.io/reach.io/reference/disagg_to_15min.md)
  : Disaggregate potential evaporation to 15-minute intervals

## Rating curves

- [`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
  : Convert stage readings to rated discharge using a rating curve
- [`apply_inverse_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_inverse_rating.md)
  : Convert rated discharge back to stage using an inverse rating curve
- [`check_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/check_limb_continuity.md)
  : Check that rating limbs connect at their shared boundaries
- [`fix_limb_continuity()`](https://jonpaynea.github.io/reach.io/reference/fix_limb_continuity.md)
  : Adjust rating limb C parameters to enforce continuity at junctions
- [`save_rating()`](https://jonpaynea.github.io/reach.io/reference/save_rating.md)
  : Save a rating curve to the hydrometric ratings store
- [`load_rating()`](https://jonpaynea.github.io/reach.io/reference/load_rating.md)
  : Load rating curve(s) from the Gold calibration store
- [`list_ratings()`](https://jonpaynea.github.io/reach.io/reference/list_ratings.md)
  : List saved rating curve versions from the governance register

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

- [`add_hydro_year()`](https://jonpaynea.github.io/reach.io/reference/add_hydro_year.md)
  : Add hydrological year columns to a data.table
- [`cumsum_na()`](https://jonpaynea.github.io/reach.io/reference/cumsum_na.md)
  : Cumulative sum treating NA as zero contribution
- [`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md)
  : Snap or drop off-grid timestamps in a 15-min data.table
- [`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
  : Double-mass plot for hydrological volume or rainfall-depth
  comparison (trial)

## Silver QC (moving to reach.validate)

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
