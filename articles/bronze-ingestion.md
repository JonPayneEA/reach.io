# Ingesting hydrometric data to Bronze

## Overview

The Bronze tier is the immutable raw-data foundation of the reach.io
store. Every observation enters the pipeline here, stamped with
provenance metadata and written to a partitioned Parquet file. Nothing
in Bronze is ever overwritten — corrections and QC happen at Silver and
Gold.

This vignette covers the full sequence from an empty disk to a populated
Bronze store:

    1. setup_hydro_store()     — create the directory tree
    2. build_gauge_registry()  — build the gauge lookup table   (HDE / WISKI)
       ingest_all_file()       — ingest WISKI .all exports      (WISKI_ALL path)
    3. run_backfill()          — bulk ingest via the registry   (standard path)
       download_hydrology()    — exploratory API download       (optional)

------------------------------------------------------------------------

## 1. Create the directory structure

[`setup_hydro_store()`](https://jonpaynea.github.io/reach.io/reference/setup_hydro_store.md)
builds the full Bronze / Silver / Gold / Register tree in one call. It
is safe to re-run — existing directories are left untouched.

``` r

library(reach.io)

root <- "data/hydrometric"   # change to your chosen store root

setup_hydro_store(root)
```

      Created: data/hydrometric/bronze/hydrometric/EA/Q
      Created: data/hydrometric/bronze/hydrometric/EA/H
      Created: data/hydrometric/bronze/hydrometric/EA/P
      Created: data/hydrometric/bronze/hydrometric/WISKI/Q
      Created: data/hydrometric/bronze/hydrometric/WISKI/H
      Created: data/hydrometric/bronze/hydrometric/NRFA/Q
      Created: data/hydrometric/bronze/hydrometric/ratings
      Created: data/hydrometric/silver/hydrometric/Q
      ...
      Created: data/hydrometric/gold/hydrometric/ratings
      Created: data/hydrometric/register

    Store setup complete under 'data/hydrometric':
      22 directories created, 0 already existed.

If you only need a subset of the default suppliers or data types, pass a
custom `categories` list:

``` r

# Hydrometric-only store; EA and WISKI sources; flow and level only
setup_hydro_store(
  root,
  categories = list(
    hydrometric = list(
      suppliers  = c("EA", "WISKI"),
      data_types = c("Q", "H")
    )
  )
)
```

------------------------------------------------------------------------

## 2. Build the gauge registry

The registry (`gauge_registry.parquet`) is the single source of truth
for every gauge in the pipeline. It records the source system for each
gauge so that the router knows whether to call the EA Hydrology API
(HDE), WISKI, or read from a WISKI `.all` export.

Prepare a CSV with at minimum these columns:

| Column | Description | Example |
|----|----|----|
| `gauge_id` | Unique gauge identifier | `"39001"` |
| `source_system` | `"HDE"`, `"WISKI"`, or `"WISKI_ALL"` | `"HDE"` |
| `data_type` | `"flow"`, `"level"`, or `"rainfall"` | `"flow"` |
| `category` | `"hydrometric"`, `"radarH19"`, or `"MOSES"` | `"hydrometric"` |
| `catchment` | Catchment name (free text) | `"Thames at Kingston"` |
| `ea_site_ref` | EA station reference | `"39001"` |

``` r

build_gauge_registry(
  input_csv   = "gauge_list.csv",       # your prepared CSV
  output_path = file.path(root, "register")
)
```

    Registry written: 129 gauges -> data/hydrometric/register

[`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md)
adds pipeline metadata columns automatically: `active` (default `TRUE`),
`live` (default `TRUE`), `backfill_done` (default `FALSE`), and `notes`.
Set `active = FALSE` in your CSV to exclude tidal or decommissioned
gauges from all processing. Set `live = FALSE` for gauges that are
historical-only and should not be included in incremental syncs.

Re-running with a new CSV will replace the registry by default. Pass
`overwrite = FALSE` to add only new gauges and preserve existing
metadata (including `backfill_done` status):

``` r

build_gauge_registry(
  input_csv   = "gauge_list_v2.csv",
  output_path = file.path(root, "register"),
  overwrite   = FALSE
)
```

### WISKI .all files: auto-registration

WISKI `.all` exports contain station data for an arbitrary set of gauges
not known in advance. The normal CSV-driven registry workflow does not
apply here. Instead, pass `registry_path` to
[`ingest_all_file()`](https://jonpaynea.github.io/reach.io/reference/ingest_all_file.md)
and it will register every discovered station automatically after
ingestion:

``` r

ingest_all_file(
  path          = "data/wiski/2000_2010.all",
  output_dir    = root,
  registry_path = file.path(root, "register", "gauge_registry.parquet")
)
```

Discovered stations are added with `source_system = "WISKI_ALL"`,
`live = FALSE` (historical dump, not a live feed), and
`backfill_done = TRUE`. Stations already in the registry are left
untouched.

------------------------------------------------------------------------

## 3. Standard path: registry-driven backfill

[`run_backfill()`](https://jonpaynea.github.io/reach.io/reference/run_backfill.md)
reads the registry, dispatches each active gauge to the correct source
system, writes Parquet to Bronze, and logs every outcome. It runs gauges
in parallel — one worker per available core by default.

``` r

run_backfill(
  registry_path = file.path(root, "register", "gauge_registry.parquet"),
  output_dir    = root,
  start_date    = "2015-01-01",
  end_date      = "2024-12-31",
  register_path = file.path(root, "register", "hydrometric_data_register.csv"),
  log_path      = "logs/backfill_2015_2024.csv"
)
```

    Backfill started: 142 active gauges  |  8 workers  |  2015-01-01 to 2024-12-31
    [========================================] 142/142 complete

      SUCCESS : 138 gauges  (97.2%)
      EMPTY   :   2 gauges  (1.4%)   — no data returned for date range
      FAILED  :   2 gauges  (1.4%)   — see logs/backfill_2015_2024.csv

    Store populated: data/hydrometric/bronze/

Written files follow the partitioned layout
`bronze/<category>/<supplier>/<data_type>/<YYYY>/<dataset_id>.parquet`:

    bronze/
    └── hydrometric/
        ├── EA/
        │   ├── Q/
        │   │   ├── 2015/  EA_39001_Q_20250115.parquet
        │   │   ├── 2016/  EA_39001_Q_20250115.parquet
        │   │   └── ...
        │   └── H/
        │       └── ...
        └── WISKI/
            └── Q/
                └── ...

### Inspect the log

``` r

library(data.table)

log <- fread("logs/backfill_2015_2024.csv")

# Failed gauges with their error messages
log[status == "FAILED", .(gauge_id, error, elapsed_s)]

# Slow fetches (>60 s)
log[elapsed_s > 60, .(gauge_id, status, rows, elapsed_s)]
```

### Retry failed gauges

``` r

run_backfill(
  registry_path = file.path(root, "register", "gauge_registry.parquet"),
  output_dir    = root,
  start_date    = "2015-01-01",
  end_date      = "2024-12-31",
  register_path = file.path(root, "register", "hydrometric_data_register.csv"),
  log_path      = "logs/backfill_2015_2024.csv",
  failed_only   = TRUE       # only gauges logged as FAILED previously
)
```

### Limit parallelism

On shared servers or when the EA API is under load, reduce the worker
count:

``` r

run_backfill(
  registry_path = file.path(root, "register", "gauge_registry.parquet"),
  output_dir    = root,
  start_date    = "2024-01-01",
  end_date      = "2024-12-31",
  register_path = file.path(root, "register", "hydrometric_data_register.csv"),
  log_path      = "logs/backfill_2024.csv",
  n_workers     = 4L
)
```

------------------------------------------------------------------------

## 4. Optional: exploratory API download

Before committing to a full backfill, use
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
to pull a short window into memory and inspect what the API returns.

``` r

# Synchronous pull — data returned as a list of data.tables
result <- download_hydrology(
  parameters  = c("flow", "level"),
  from_date   = "2023-01-01",
  to_date     = "2023-03-31",
  method      = "sync",
  output      = "memory",
  period_name = "15min",
  wiski_ids   = "39001"
)

head(result$flow)
result$summary
```

Use `method = "batch"` for large requests — the API queues the job
asynchronously and
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
polls until it is ready:

``` r

# Batch — suitable for multi-year or multi-gauge pulls
download_hydrology(
  parameters  = c("flow", "rainfall"),
  from_date   = "2010-01-01",
  to_date     = "2023-12-31",
  method      = "batch",
  output      = "disk",
  out_dir     = "scratch/api_pull",
  max_wait_s  = 900
)
```

------------------------------------------------------------------------

## 6. Check the provenance register

Every ingested dataset — whether from a backfill, a WISKI .all import,
or a direct API pull written to disk — creates a row in the register
CSV:

``` r

register <- fread(
  file.path(root, "register", "hydrometric_data_register.csv")
)

# All flow datasets ingested this year
register[data_type == "Q" & date_received >= "2026-01-01",
         .(dataset_id, site_id, time_period_start, time_period_end,
           method_of_receipt, received_by)]
```

Key columns to know:

| Column | Description |
|----|----|
| `dataset_id` | Unique Bronze ID — join key to every Parquet row |
| `tier` | Always `"Bronze"` at this stage |
| `supplier` | Data provider |
| `site_id` | Gauge identifier |
| `data_type` | `Q`, `H`, or `P` |
| `time_period_start` / `_end` | Date range covered |
| `temporal_resolution` | `"15min"` or `"daily"` |
| `method_of_receipt` | `"API pull"`, `"bulk file"`, etc. |
| `received_by` | Custodian who ran the ingest |
| `file_path` | Full path to the Parquet on disk |

------------------------------------------------------------------------

## Bronze schema

All Parquet files written to Bronze share this schema:

| Column          | Type        | Description                              |
|-----------------|-------------|------------------------------------------|
| `timestamp`     | POSIXct UTC | Observation datetime                     |
| `value`         | float64     | Observed value (m³/s, mm, m) as received |
| `supplier_flag` | character   | Quality code from supplier, or `NA`      |
| `dataset_id`    | character   | Bronze dataset ID; join key to register  |
| `site_id`       | character   | Supplier site identifier                 |
| `data_type`     | character   | `Q`, `H`, `P`, `SM`, or `SWE`            |

No QC has been applied at this tier. `supplier_flag` carries whatever
quality code came from the source system. QC happens at Silver.
