# reach.io — Data Checks Summary

## 1. Schema Validation (Bronze → Silver promotion)

**Location:** `R/silver.R` —
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)

Before any QC checks run, the Bronze input is validated:

| Check | What it verifies |
|----|----|
| Required columns present | `timestamp`, `value`, `supplier_flag`, `dataset_id`, `site_id`, `data_type` |
| File exists | If a path is supplied, the Parquet file must exist on disk |
| Input type | Input must be a file path or a `data.table` |
| Rows and data type | At least one row, and one data type only |

------------------------------------------------------------------------

## 2. Structural / Integrity Checks (Bronze → Silver)

**Location:** `R/silver.R` —
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)

| Check | Detail | Action |
|----|----|----|
| Deduplication | Detects two readings of one series at one time | Keeps the one received last; warns with count removed |
| Missing readings | `value` is `NA` | No flag (`NA`): it was not checked, so it is not Good |
| Supplier’s own flag | `supplier_flag` is Estimated or Suspect | The reading gets at least that flag. Turn off with `use_supplier_flag = FALSE` |
| Gaps between readings | Steps missing from the series | The checks do not compare readings either side of a gap |
| Gap annotation | Infers expected interval from median timestep gap, counts missing steps per site | Attaches `attr(result, "gap_counts")`; warns if gaps found |

------------------------------------------------------------------------

## What a flag does

The checks in sections 3 to 5, spikes included, **flag readings and do
not block work**:

- An anomaly never stops
  [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  or raises a warning.
- No reading is removed for its flag. `value` always keeps the reading
  as received.
- A Suspect (3) reading keeps its value in `qc_value`. A Rejected (4)
  one has `NA` there.
- [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  returns only Good (1) readings by default. Use `min_quality = 3L` to
  add Estimated and Suspect, or `NULL` for every row, with the readings
  as received in `raw_value`.

Of the spike checks, one alone gives Suspect. Only a flow that is both a
relative and an absolute spike (Y=8) is Rejected.

------------------------------------------------------------------------

## 3. Flow QC Checks — Y-digit (UK-Flow15)

**Location:** `R/silver.R` — applied by `apply_y_digit()` via
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
when `data_type == "Q"`

| Y-code | Function | What it detects | Default threshold | QC flag |
|----|----|----|----|----|
| Y=1 | `qc_negative()` | Flow \< 0 | — | Rejected (4) |
| Y=2 | `qc_relative_spike()` | Single-step ten-fold increase | ratio=10, min_baseline=0.1 m³/s | Suspect (3) |
| Y=3 | `qc_absolute_spike()` | Rise \> 5 MADs above median step and \> 50% of the flow before, half lost again within 3 steps | k=5, min_flow=1.0 m³/s, min_rise=0.5, return_window=3 steps | Suspect (3) |
| Y=4 | `qc_drop()` | Single-step 90% decrease | ratio=0.9, min_flow=1.0 m³/s | Suspect (3) |
| Y=5 | `qc_fluctuation()` | ≥4 direction reversals in 8-step window, each swing at least 5% of the flow | window=8, reversals=4, min_swing=0.05 | Suspect (3) |
| Y=6 | `qc_truncation_low()` | ≥96 identical values (24 hours) at ≤10th percentile, zero excepted | run=96, quantile=0.1 | Suspect (3) |
| Y=7 | `qc_truncation_high()` | ≥96 identical values (24 hours) at ≥90th percentile, zero excepted | run=96, quantile=0.9 | Suspect (3) |
| Y=8 | Combined (Y=2 AND Y=3) | Relative + absolute spike simultaneously | — | Rejected (4) |
| Y=9 | Combined (Y=4 AND Y=1/6) | Drop + negative or truncated low | — | Rejected (4) |

**Priority order (highest overwrites lower):** Y=8 \> Y=9 \> Y=1 \> Y=2
\> Y=3 \> Y=4 \> Y=6=Y=7 \> Y=5

------------------------------------------------------------------------

## 4. Stage / Level QC Checks — H-digit

**Location:** `R/silver.R` — applied by `apply_h_code()` via
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
when `data_type == "H"`

| H-code | Function | What it detects | Default threshold | QC flag |
|----|----|----|----|----|
| H=1 | `qc_h_range()` | Value outside plausible datum bounds | min=-Inf, max=Inf | Suspect (3) |
| H=2 | `qc_h_spike()` | Spike-and-return within short window | k=5 MADs, min_rise=0.2 m, return_window=3 steps | Suspect (3) |
| H=3 | `qc_h_rate_of_change()` | Single-step change \> physical maximum | max_rise=0.5 m, max_fall=0.5 m per step | Suspect (3) |
| H=4 | `qc_h_flatline()` | ≥96 consecutive identical values (24 hours, any level) | run=96 steps | Suspect (3) |
| H=5 | `qc_h_datum_shift()` | One step of more than 0.1 m, with the 24 readings each side ranging over no more than half of it | window=24, threshold=0.1 m, max_range=0.5 | Suspect (3) |

**Standalone utility (requires external data):**

| Function | What it detects |
|----|----|
| [`qc_h_stage_flow_consistency()`](https://jonpaynea.github.io/reach.io/reference/qc_h_stage_flow_consistency.md) | Stage and flow moving in opposite directions for ≥4 consecutive steps |

**Note:** All H-codes map to Suspect (3). No automated Rejection for
stage data.

**Priority order:** H=1 \> H=2 \> H=3 \> H=4 \> H=5

------------------------------------------------------------------------

## 5. Rainfall QC Checks — P-digit

**Location:** `R/silver.R` — applied by `apply_p_code()` via
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
when `data_type == "P"`

| P-code | Function | What it detects | Default threshold | QC flag |
|----|----|----|----|----|
| P=1 | `qc_p_negative()` | Negative rainfall increment | — | Rejected (4) |
| P=2 | `qc_p_intensity()` | Single 15-min value \> 50 mm (15-minute rain only) | max=50 mm/15min | Suspect (3) |
| P=3 | `qc_p_daily_cap()` | Rolling 24-h total \> 300 mm | max=300 mm, window from the series’ step | Suspect (3) |
| P=5 | `qc_p_reset()` | Counter overflow spike with immediate return (15-minute rain only) | k=10 MADs, min=25 mm, return_window=2 steps | Suspect (3) |

**Standalone utilities (require external data):**

| Function | What it detects |
|----|----|
| [`qc_p_dry_run()`](https://jonpaynea.github.io/reach.io/reference/qc_p_dry_run.md) | ≥12 consecutive zeros during a known wet period (requires wet-period mask) |
| [`qc_p_temporal_consistency()`](https://jonpaynea.github.io/reach.io/reference/qc_p_temporal_consistency.md) | Rain recorded while ≥80% of neighbouring gauges report zero |

**Priority order:** P=1 = P=5 \> P=2 \> P=3

------------------------------------------------------------------------

## Where the limits come from

The limits for flat runs, datum shifts, fluctuations and daily rain were
set in December 2026 on EA Hydrology API data: 30 level, 30 flow and 8
rain gauges picked at random, for the water years starting 2021 (a
drought) and 2023 (a wet one). Level and flow gave 59 gauge-years each
with readings, and rain 16.

Share of a year’s readings that the checks mark, leaving out the EA’s
own flags:

|                               | Before (0.3.0) | Now (0.4.0) |
|-------------------------------|----------------|-------------|
| Level, mean                   | 37.7%          | 1.3%        |
| Level, median                 | 33.3%          | 0.04%       |
| Level, highest 1% of readings | 68%            | 0.8%        |
| Flow, mean                    | 42.1%          | 3.0%        |
| Flow, median                  | 26.4%          | 0.1%        |
| Flow, highest 1% of readings  | 44%            | 4.7%        |
| Daily rain, mean              | 33.2%          | 0%          |
| 15-minute rain, mean          | 0%             | 0%          |

The EA’s own flags come on top. With them, 6.7% of level, 7.2% of flow
and 11% of rain readings are Suspect, and about 4% of level and flow
Estimated.

**Still caught.** A level that stood on one value for 102 days. A flow
record capped at 15.838 m³/s, which it held for 16% of 2023/24.

**Tested with planted faults.** About 2,300 of each, at random times in
the same records. A level step was found 78% of the time at 0.15 m, 82%
at 0.2 m, 85% at 0.3 m and 91% at 0.5 m. A step of exactly 0.1 m, which
is the limit itself, was found 28% of the time. Steps are missed where
the level is already moving. Flows made to alternate 5% above and below
their true value had 99% of readings marked; at 2%, 4%.

**Known limits.**

- 11 of the 59 flow gauge-years still have over 5% marked. Some are
  noisy gauges. Others are small streams whose flow, held to three
  decimals, does stand still for days in dry weather.
- A datum shift during a flood is missed.
- The level and flow limits count readings, so they suit 15-minute data.
  Set your own for hourly or daily series.
- The other limits (spikes, drops, rates of change, rain depths) were
  not re-set here.

------------------------------------------------------------------------

## 6. S7 Object Validation (all reads)

**Location:** `reach.utils`, `R/series_classes.R` — `FlodeHydroData`
validator, triggered on construction

| Check | What it verifies |
|----|----|
| `readings` type | Must be a `data.table` |
| Required columns | `dateTime` (POSIXct), `date` (Date), `value` (numeric), `measure_notation` (character) |
| `parameter` length | Must be scalar |
| `period_name` length | Must be scalar |

------------------------------------------------------------------------

## 7. Bronze Store Integrity (Catalogue)

**Location:** `R/catalogue.R`

| Function | What it checks |
|----|----|
| [`list_available_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_available_gauges.md) | Reads governance register; returns all known gauge × data-type combinations |
| [`summarise_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_coverage.md) | Expected observation count vs. register-stated date range |
| [`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md) | Reads Bronze Parquet timestamps, deduplicates, identifies missing timesteps |

------------------------------------------------------------------------

## 8. Silver Store Integrity (Catalogue)

**Location:** `R/catalogue.R`

| Function | What it checks |
|----|----|
| [`list_silver_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_silver_gauges.md) | Scans Silver folder tree; reports year range and file count per gauge |
| [`summarise_silver_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_silver_coverage.md) | Reads `qc_flag` distribution per gauge (count of Good/Estimated/Suspect/Rejected, % Good) |
| [`check_silver_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_silver_gaps.md) | Reads Silver timestamps, infers interval, identifies missing timesteps |

------------------------------------------------------------------------

## 9. Not Yet Implemented

The following checks are deferred pending external reference data or
peer review of UK-Flow15:

| Check | Reason deferred |
|----|----|
| X-digit (NRFA consistency) | Requires NRFA daily / AMAX / POT reference data |
| Z-digit (high-flow plausibility) | Requires rating curve store integration |
| Non-cardinality detection | Planned — distinguishes exact vs. conflicting duplicates |
