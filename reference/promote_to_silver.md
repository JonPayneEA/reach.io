# Promote a Bronze flow dataset to Silver tier with QC flags

Reads a Bronze Parquet file (or accepts a `data.table` directly),
applies the traditional quality-control checks from the UK-Flow15
framework (Fileni et al., 2026), and writes a Silver Parquet file. The
output extends the Bronze schema with four QC columns: `qc_flag`,
`qc_value`, `qc_y_code`, and `qc_flagged_at`.

## Usage

``` r
promote_to_silver(
  bronze_data,
  output_dir,
  category = "hydrometric",
  allow_negative = FALSE,
  relative_spike_ratio = 10,
  min_baseline = 0.1,
  absolute_spike_k = 5,
  min_spike_flow = 1,
  min_spike_rise_ratio = 0.5,
  absolute_spike_return_window = 3L,
  drop_ratio = 0.9,
  min_flow_for_drop = 1,
  fluctuation_window = 8L,
  fluctuation_min_reversals = 4L,
  fluctuation_min_swing = 0.05,
  truncation_min_run = 96L,
  truncation_low_quantile = 0.1,
  truncation_high_quantile = 0.9,
  min_datum = -Inf,
  max_credible = Inf,
  spike_k = 5,
  spike_return_window = 3L,
  min_spike_rise_m = 0.2,
  max_rise_per_step = 0.5,
  max_fall_per_step = 0.5,
  flatline_min_run = 96L,
  shift_window = 24L,
  shift_threshold = 0.1,
  shift_max_range = 0.5,
  max_intensity_15min = 50,
  max_daily_mm = 300,
  steps_per_day = NULL,
  reset_spike_k = 10,
  reset_return_window = 2L,
  min_reset_mm = 25,
  use_supplier_flag = TRUE,
  write_output = TRUE,
  dedup = TRUE,
  annotate_gaps = TRUE
)
```

## Arguments

- bronze_data:

  Character path to a Bronze Parquet file, or a `data.table` conforming
  to the Bronze schema.

- output_dir:

  Character. Root store directory. Silver file is written to
  `silver/<category>/<data_type>/<year>/<dataset_id>.parquet`.

- category:

  Character. Data category for the output path, e.g. `"hydrometric"`.
  Default `"hydrometric"`.

- allow_negative:

  Logical. If `TRUE`, negative flow values are not flagged as Rejected.
  Appropriate for ultrasonic or tidal gauges. Default `FALSE`.

- relative_spike_ratio:

  Numeric. Ten-fold increase threshold for relative spike detection.
  Default 10.

- min_baseline:

  Numeric (m3/s). Minimum preceding value required for the relative
  spike check to fire. Default 0.1.

- absolute_spike_k:

  Numeric. MAD multiplier for absolute spike detection. Default 5.

- min_spike_flow:

  Numeric (m3/s). Minimum current value for absolute spike check to
  fire. Default 1.0.

- min_spike_rise_ratio:

  Numeric. Smallest rise the absolute spike check flags, as a fraction
  of the preceding flow. Default 0.5.

- absolute_spike_return_window:

  Integer. Steps within which at least half the rise must be lost again
  for an absolute spike. Default 3.

- drop_ratio:

  Numeric (0–1). Fractional single-step decrease required to flag a
  drop. Default 0.9.

- min_flow_for_drop:

  Numeric (m3/s). Minimum preceding value for drop check to fire.
  Default 1.0.

- fluctuation_window:

  Integer. Rolling window size (timesteps) for fluctuation detection.
  Default 8 (two hours).

- fluctuation_min_reversals:

  Integer. Minimum direction reversals in the window to flag
  fluctuation. Default 4.

- fluctuation_min_swing:

  Numeric. Smallest change that counts towards a fluctuation, as a
  fraction of the flow. Default 0.05.

- truncation_min_run:

  Integer. Minimum consecutive identical values to flag a truncation.
  Default 96 (24 hours). Zero is never flagged.

- truncation_low_quantile:

  Numeric (0–1). Quantile ceiling for low-flow truncation. Default 0.1.

- truncation_high_quantile:

  Numeric (0–1). Quantile floor for high-flow truncation. Default 0.9.

- min_datum, max_credible:

  Numeric. Credible stage range for the level range check. Defaults
  `-Inf` and `Inf` (no limit).

- spike_k:

  Numeric. MAD multiplier for the level spike threshold. Default 5.

- spike_return_window:

  Integer. Steps within which a level must return to be treated as a
  spike. Default 3.

- min_spike_rise_m:

  Numeric (m). Smallest rise the level spike check flags. Default 0.2.

- max_rise_per_step, max_fall_per_step:

  Numeric. Maximum credible rise and fall per timestep for the level
  rate-of-change check. Default 0.5.

- flatline_min_run:

  Integer. Minimum run length of identical level values to flag as a
  flatline. Default 96 (24 hours).

- shift_window:

  Integer. Readings the datum-shift check looks at on each side of a
  step. Default 24.

- shift_threshold:

  Numeric. Smallest single step (same units as the stage) to flag as a
  datum shift. Default 0.1.

- shift_max_range:

  Numeric. How far the level may range on each side of the step, as a
  fraction of it. Default 0.5.

- max_intensity_15min:

  Numeric. Credible maximum rainfall intensity (mm per 15 minutes).
  Default 50. Not applied to hourly or daily rain.

- max_daily_mm:

  Numeric. Credible maximum 24-hour rainfall total (mm). Default 300.

- steps_per_day:

  Integer or `NULL`. Timesteps per 24 hours, for the daily rainfall
  limit. `NULL` (default) works it out from the series: 96 for 15-minute
  rain, 1 for daily.

- reset_spike_k:

  Numeric. MAD multiplier for the gauge-reset spike threshold. Default
  10.

- reset_return_window:

  Integer. Steps within which a return to normal marks a gauge reset.
  Default 2.

- min_reset_mm:

  Numeric (mm per 15 minutes). Smallest rainfall the gauge-reset check
  flags. Default 25. Not applied to hourly or daily rain.

- use_supplier_flag:

  Logical. If `TRUE` (default), a reading whose `supplier_flag` is
  `"Suspect"` or `"Estimated"` gets at least that flag. Set `FALSE` to
  go by the checks alone.

- write_output:

  Logical. If `TRUE` (default), write Silver Parquet to disk. Set
  `FALSE` to return the result without writing.

- dedup:

  Logical. If `TRUE` (default), readings of one series that share a
  timestamp are reduced to one before QC: the one received last, or the
  last row where they were received together. A warning is issued if any
  duplicates are found. Set `FALSE` to skip this, for example when the
  caller has already done it.

- annotate_gaps:

  Logical. If `TRUE` (default), the number of missing timesteps per site
  is estimated from the median observed interval and attached as a named
  integer vector via `attr(result, "gap_counts")`. A warning is issued
  if any site has gaps. Set `FALSE` to skip annotation.

## Value

A `data.table` conforming to the Silver schema, invisibly when
`write_output = TRUE`. When `annotate_gaps = TRUE`, the result carries
an attribute `"gap_counts"`: a named integer vector of missing-timestep
counts keyed by `site_id`.

## Details

QC checks are applied independently per `site_id`. The series for each
gauge is sorted by `timestamp` before checks are run.

The steps run in a fixed order, and the order matters:

1.  Read the input (a Parquet path or a `data.table`; a table is copied
    so the caller's object is never modified).

2.  Validate that the Bronze columns are present and that there is one
    data type.

3.  De-duplicate each series on `timestamp`, keeping the row received
    last, so the QC checks never see two values for one instant. A
    series is the `dataset_id` without its received date, at one
    `period`, so two WISKI traces at a site, or its daily and 15-minute
    readings, are checked separately and both are kept.

4.  Resolve off-grid 15-minute timestamps with
    [`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md);
    snapped rows are later downgraded from Good to Estimated.

5.  Sort by site, series and time and run the QC checks for the data
    type on each series (see the sections below). Where steps are
    missing, readings either side of the gap are not compared.

6.  Lower the flag of a reading its supplier marked Estimated or Suspect
    (`use_supplier_flag`).

7.  Derive `qc_value` (the accepted value, `NA` where Rejected) and
    stamp `qc_flagged_at`.

8.  Optionally estimate missing timesteps per site, summed over its
    series (`annotate_gaps`).

9.  Optionally write Silver files with
    [`silver_path()`](https://jonpaynea.github.io/reach.io/reference/silver_path.md):
    one file per `dataset_id` and observation year (UTC), named after
    that dataset, so input covering several datasets or years is split
    accordingly. Existing files of the same name are replaced.

Only the **traditional QC checks** (Y-digit of the UK-Flow15 three-digit
code) are implemented here. The consistency checks against NRFA daily /
AMAX / POT data (X-digit) and the high-flow hydrological plausibility
checks (Z-digit) require external reference datasets and are not applied
automatically; they can be added to the output manually via the
`qc_x_code` and `qc_z_code` columns after this step.

## QC flag definitions

- 1 — Good:

  No anomaly detected.

- 2 — Estimated:

  Assigned to records whose timestamp was off the 15-min grid and
  snapped to the nearest slot. Also used for manually corrected or
  gap-filled values.

- 3 — Suspect:

  Anomaly detected but value may still be physically plausible. Y-digit
  codes 2–7.

- 4 — Rejected:

  Value is almost certainly erroneous. Y-digit codes 1 (negative), 8
  (rel + abs spike), or 9 (drop + neg/trunc_low).

A missing reading (`NA`) has no flag and no anomaly code: it was not
checked, so it is not Good.

A flag of Estimated or Suspect with an anomaly code of 0 comes from the
supplier, as `supplier_flag` shows, or from a snapped timestamp.

## Where the limits come from

The default limits for flat runs, datum shifts, fluctuations and daily
rain were set in December 2026 on 30 level, 30 flow and 8 rain gauges
picked at random from the EA Hydrology API, for the water years starting
2021 (a drought) and 2023 (a wet one). `DATA_CHECKS.md` in the
repository has the results. The other limits have not been tested that
widely.

The level and flow limits count readings, not hours, and suit 15-minute
data. Set `flatline_min_run`, `truncation_min_run` and the limits per
step yourself for hourly or daily series.

## What a flag does

The checks flag readings; they do not hold up work. An anomaly never
stops the promotion or raises a warning, however many there are. No
reading is removed for its flag, and `value` always keeps the reading as
received.

A flag has two later effects. A Rejected reading has `NA` in `qc_value`;
a Suspect one keeps its value there. And
[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
returns only Good readings by default: `min_quality = 3L` adds the
Estimated and Suspect ones, and `min_quality = NULL` returns every row,
with the readings as received in `raw_value`.

Of the spike checks, one alone marks a reading Suspect. Only a flow that
is both a relative and an absolute spike (code 8) is Rejected.

## Examples

``` r
if (FALSE) { # \dontrun{
# Promote a single Bronze file
promote_to_silver(
  bronze_data = "data/hydrometric/bronze/hydrometric/EA/Q/2024/EA_39001_Q_20240101.parquet",
  output_dir  = "data/hydrometric"
)

# From a data.table (e.g. after run_backfill())
silver_dt <- promote_to_silver(
  bronze_data  = bronze_dt,
  output_dir   = "data/hydrometric",
  write_output = FALSE
)

# Allow negative values for a tidal gauge
promote_to_silver(
  bronze_data    = "data/hydrometric/bronze/.../EA_TG001_Q_20240101.parquet",
  output_dir     = "data/hydrometric",
  allow_negative = TRUE
)
} # }
```
