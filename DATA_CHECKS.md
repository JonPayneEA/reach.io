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

The limits in sections 3 and 4 are for 15-minute data. Hourly and daily
series have their own, listed below under *Hourly and daily flow and
level*.

A spike alone gives Suspect. Only a flow that rises ten-fold and is also
a spike (Y=8) is Rejected.

------------------------------------------------------------------------

## 3. Flow QC Checks — Y-digit (UK-Flow15)

**Location:** `R/silver.R` — applied by `apply_y_digit()` via
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
when `data_type == "Q"`

| Y-code | Function | What it detects | Default threshold | QC flag |
|----|----|----|----|----|
| Y=1 | `qc_negative()` | Flow \< 0 | — | Rejected (4) |
| Y=2 | `qc_relative_spike()` | Single-step ten-fold increase | ratio=10, min_baseline=0.1 m³/s | Suspect (3) |
| Y=3 | `qc_spike()` | A jump, up or down, of more than half the flow that comes back within 4 readings, with steady readings either side | min_ratio=0.5, min_change=0.05 m³/s, return_window=4 | Suspect (3) |
| Y=4 | `qc_drop()` | A dropout: a fall of at least 80% in one step that comes back suddenly within 48 hours. Every low reading is marked | ratio=0.8, min_flow=0.1 m³/s, return_window=192 | Suspect (3) |
| Y=5 | `qc_fluctuation()` | ≥4 direction reversals in 8-step window, each swing at least 5% of the flow | window=8, reversals=4, min_swing=0.05 | Suspect (3) |
| Y=6 | `qc_truncation_low()` | ≥96 identical values (24 hours) at ≤10th percentile, zero excepted | run=96, quantile=0.1 | Suspect (3) |
| Y=7 | `qc_truncation_high()` | ≥96 identical values (24 hours) at ≥90th percentile, zero excepted | run=96, quantile=0.9 | Suspect (3) |
| Y=8 | Combined (Y=2 AND Y=3) | A ten-fold rise that is also a spike | — | Rejected (4) |
| Y=9 | Combined (Y=4 AND Y=6) | Dropout + truncated low | — | Suspect (3) |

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
| H=2 | `qc_spike()` | A jump, up or down, that comes back within 4 readings, with steady readings either side | min_change=0.1 m, return_window=4 | Suspect (3) |
| H=3 | `qc_h_rate_of_change()` | Single-step change \> physical maximum | max_rise=1 m, max_fall=1 m per step | Suspect (3) |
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
| P=2 | `qc_p_intensity()` | Single 15-min value \> 60 mm (15-minute rain only) | max=60 mm/15min | Suspect (3) |
| P=3 | `qc_p_daily_cap()` | Rolling 24-h total \> 350 mm | max=350 mm, window from the series’ step | Suspect (3) |
| P=5 | `qc_p_reset()` | A deep reading with almost no rain in the two readings either side (15-minute rain only) | min=25 mm, window=2, max_beside=0.1 | Suspect (3) |

**Standalone utilities (require external data):**

| Function | What it detects |
|----|----|
| [`qc_p_dry_run()`](https://jonpaynea.github.io/reach.io/reference/qc_p_dry_run.md) | ≥12 consecutive zeros during a known wet period (requires wet-period mask) |
| [`qc_p_temporal_consistency()`](https://jonpaynea.github.io/reach.io/reference/qc_p_temporal_consistency.md) | Rain recorded while ≥80% of neighbouring gauges report zero |

**Priority order:** P=1 = P=5 \> P=2 \> P=3

------------------------------------------------------------------------

## Where the limits come from

### Flat runs, datum shifts, fluctuations and daily rain (0.4.0)

These were set in December 2026 on EA Hydrology API data: 30 level, 30
flow and 8 rain gauges picked at random, for the water years starting
2021 (a drought) and 2023 (a wet one). Level and flow gave 59
gauge-years each with readings, and rain 16.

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

### Spikes and level steps (0.6.0)

`qc_spike()` calls a jump a spike when all of these hold:

1.  The jump is over the limit: 0.1 m for level; for flow, half the flow
    before it and 0.05 m³/s.
2.  A reading within the next four is back to within a quarter of the
    jump.
3.  The step back is at least half the jump. A flood or a pumped level
    comes back gradually.
4.  The 8 readings before the jump range over no more than half of it,
    and so do the 8 after the return.

It was set in December 2026 on 40 level and 40 flow gauges, picked at
random and not the ones above, for the water years starting 2019 and
2023. Each gave 72 gauge-years. The checks it replaces, on the same
records:

|  | Before (0.5.0) | Now (0.6.0) |
|----|----|----|
| Level spikes marked | 239 | 94 |
| of which at one gauge whose level cycles, probably with a pump | 185 | 52 |
| of which at one tidal outfall | 40 | 10 |
| Level steps too fast to believe | 67 over 0.5 m | 8 over 1 m |
| of which tides at that outfall | 53 | 0 |

The old level check looked only for rises, and counted any later fall as
the return. So it marked flood peaks and tides, and missed nearly all of
a run of dropouts from 0.39 m to 0.14 m at Saltaire. Of the 8 steps over
1 m, six are plain faults. The other two are a flood at Wimbledon Common
and a sudden fall at Cononley.

The new check marks 131 of 2.5 million level readings and 51 of 2.5
million flow readings. Among the highest 1% of each record it marks 4
level readings and no flows.

**Tested with planted spikes.** About 1,000 of each kind and size, one
or three readings long, at random times in 36 of the records for each
quantity:

| Planted spike            | Found by 0.5.0 | Found now |
|--------------------------|----------------|-----------|
| Level, 0.12 m up or down | 0%             | 89 to 90% |
| Level, 0.25 m up         | 100%           | 93 to 94% |
| Level, 0.25 m down       | 0%             | 93 to 94% |
| Level, 1 m up            | 100%           | 99%       |
| Flow, up to 1.7 times    | 66 to 67%      | 97%       |
| Flow, up to 5 times      | 90%            | 100%      |
| Flow, down to 0.3 times  | 0%             | 96 to 97% |

The spikes missed fell where the level or flow was already moving.

**Known limits.**

- A spike on a fast rise or fall is missed, because the readings either
  side are not steady.
- A pump, sluice or gate that moves the water for under an hour can look
  like a spike.
- A spike longer than four readings is not marked. Nor is one that falls
  next to a gap with fewer than two readings on its other side.
- A gauge where the level or flow really does move by a metre or by half
  in one step needs its own limits.

### Negative flow at tidal gauges

A tide turns the flow round, so a negative flow there is real. Westy, on
the tidal Mersey, has 263 of them in the records above, and the EA marks
them Good. By default each is Rejected. Use `allow_negative = TRUE` for
tidal and ultrasonic gauges.

### Flow dropouts (0.9.0)

`qc_drop()` marks every low reading of a dropout. All of these must
hold:

1.  The flow falls by at least 80% in one step, from over 0.1 m³/s. The
    fall is also measured from the median of the 8 readings before, so
    that the return from a bad spike is not a dropout.
2.  It is back to half the flow before within 48 hours.
3.  It comes back suddenly: no more than one reading lies between the
    last low one and that return.
4.  No flow within a day either side is negative, which leaves out most
    tides.

It was set in December 2026 on both sets of flow gauges above: 67
gauges, 131 gauge-years and 4.5 million readings.

|                                    | Before (0.8.0) | Now (0.9.0) |
|------------------------------------|----------------|-------------|
| Readings marked                    | 117            | 519         |
| of which at the tidal gauge, Westy | 100            | 4           |
| Among the highest 1% of flows      | 0              | 0           |

The old check marked a fall of over 90% from over 1 m³/s, and only its
first reading. More than half the gauge-years have a median flow under 1
m³/s. The new one marks 26 dropouts at 8 gauges. Beckingham Bridge has
457 of the readings, at or near zero for up to two days at a time. The
EA has 502 of the 519 as Unchecked, 11 as Suspect and 6 as Good. About
six, at Coolham, are ordinary readings between bad spikes.

**Tested with planted dropouts.** 600 of each, at random times in the
same records without the tidal gauge. Share of the low readings that the
drop or spike check marks:

| Length     | To zero, before | To zero, now | To 15%, before | To 15%, now |
|------------|-----------------|--------------|----------------|-------------|
| 45 minutes | 98%             | 100%         | 97%            | 99%         |
| 1.5 hours  | 9%              | 100%         | 0%             | 98%         |
| 6 hours    | 2%              | 99%          | 0%             | 93%         |
| 18 hours   | 1%              | 96%          | 0%             | 79%         |
| 36 hours   | 0%              | 96%          | 0%             | 75%         |
| 60 hours   | 0%              | 0%           | 0%             | 0%          |

**Known limits.**

- A dropout longer than 48 hours is missed, unless it is a flat run.
- So is a fall of less than 80% that lasts over an hour.
- So is one that comes back gradually. At Rectory the flow falls to
  almost nothing for hours and then climbs back, probably because of a
  sluice or mill upstream.

A dropout that is also a flat run (Y=9) is Suspect. It was Rejected
before, when only its first reading was marked. A negative flow is still
Rejected.

### Hourly and daily flow and level (0.10.0)

The limits above are for 15-minute data. Hourly and daily series have
their own, chosen from the step:

| Check | 15-minute | Hourly | Daily |
|----|----|----|----|
| Spike (Y=3, H=2) | back within 4 readings | back at the next reading | downward only, back the next day |
| Ten-fold rise (Y=2) | on | on | off |
| Dropout (Y=4) | up to 48 hours | up to 48 hours | up to 2 days |
| Fluctuation (Y=5) | 5% swings | 20% swings | off |
| Flat or truncated run (Y=6, Y=7, H=4) | 96 readings | 48 readings | 10 readings; see below for level read to the centimetre |
| Rate of change (H=3) | 1 m a step | 2 m a step | 5 m a step |
| Datum shift (H=5) | 24 readings each side | 24 readings each side | 10 readings each side |

A step under 45 minutes takes the 15-minute limits, one under 12 hours
the hourly ones, and any longer the daily ones. A limit given to
[`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
is used at every step.

They were set in December 2026 on both sets of gauges above, 131
gauge-years each of flow and level. **The hourly and daily series were
made from the 15-minute records**: the reading on the hour, the hourly
mean, and the mean from 09:00 to 09:00. The daily limits were then tried
on the EA’s own daily series, below. WISKI’s exports are not tested yet.

Share of a gauge-year’s readings marked, on average, leaving out the
EA’s own flags:

|  | All, before | All, now | Highest 1%, before | Highest 1%, now |
|----|----|----|----|----|
| Daily flow | 20.9% | 0.7% | 43% | 1.3% |
| Daily level | 0.9% | 0.7% | 13% | 0.2% |
| Hourly flow, on the hour | 2.6% | 1.3% | 3.1% | 3.5% |
| Hourly level, on the hour | 0.5% | 0.5% | 0.9% | 0.2% |
| Hourly mean flow | 1.5% | 1.2% | 2.5% | 3.3% |
| Hourly mean level | 0.5% | 0.5% | 0.9% | 0% |

The two sets of gauges agree. The highest hourly flows still marked are
mostly records stuck at a maximum.

**Why so different for daily.** A daily flow often changes by 5% and
turns round, so the fluctuation check marked normal days. A flood that
lasts a day looks like a spike, and a ten-fold rise in a day is a flood.

**Tested with planted faults.** 400 of each:

| Planted fault | Hourly, on the hour | Daily |
|----|----|----|
| Level spike, one reading, 0.25 m down | 82% | 49% |
| Level spike, one reading, 0.5 m down | 88% | 71% |
| Level spike, one reading, 0.5 m up | 91% | 0% |
| Flow, one reading, down to 0.4 times | 78% | 32% |
| Flow dropout to zero, within the time allowed | 96 to 100% | 90 to 95% |
| Flow dropout to 15%, within the time allowed | 75 to 94% | 73 to 78% |
| Flow dropout, longer | 0 to 1% | 0 to 1% |
| Level step of 0.3 m | 72% | 44% |
| Level step of 1 m | 91% | 76% |
| Flow alternating 20% either way | 100% | not looked for |

**Tried on the EA’s own daily series (0.10.1).** 30 gauges picked at
random for each, October 2014 to September 2024. Share of days marked:

|                     | 15-minute limits | Daily limits, 0.10.0 | Daily limits, now |
|---------------------|------------------|----------------------|-------------------|
| Daily mean flow     | 22.01%           | 0.06%                | 0.06%             |
| Daily highest level | 0.96%            | 1.50%                | 0.37%             |
| Daily lowest level  | 0.38%            | 1.56%                | 0.36%             |

It changed two limits for daily level:

- **Rate of change, from 3 m to 5 m.** One quick river rose over 3 m in
  a day in real floods, at least five times in ten years. A few true
  jumps of 3 to 5 m are missed now. Most were the day after a drop that
  is still marked as a spike.
- **Flat runs in a steady record read to the centimetre, from 10 days to
  100.** One such gauge gave over three quarters of all the marks on
  level. It holds only where every level within 100 days either side is
  a whole number of centimetres, and the next different one before or
  after the run is at most 2 cm away. A sensor stuck far from the
  river’s level is still marked at 10 days.

The marks that remain are mostly plain faults: months on one value,
single-day drops, a level of exactly 100 m. A level near zero that holds
for two weeks could be low water or a stuck sensor. The files are in
`data-raw/qc_limits_by_step/`.

**Known limits.**

- In a steady daily record read to the centimetre, a sensor stuck within
  2 cm of the river’s level is not found until 100 days.
- Daily data hide most faults that last under a day. Where there are
  15-minute data, check those first and average the good ones.
- An upward spike in daily data is never marked.
- An hourly spike of two readings or more is missed. Short floods on
  small streams are still marked now and then.
- The dropout check is off within 96 readings of a negative flow, which
  is four days of hourly data and over three months of daily.

Every limit tried, and the script, are in `data-raw/qc_limits_by_step/`.

### Rain depths and gauge resets (0.9.0)

Both depth limits sit just over the UK record: about 56 mm in 15 minutes
(Bolton, 1964) and 341.4 mm in 24 hours (Honister Pass, December 2015).
The old limits of 50 and 300 mm would have marked those storms.

They were tested in December 2026 on every EA 15-minute gauge that
reported 20 mm or more in 15 minutes on any of 37 dates from 2004 on,
about 20 of them known for cloudbursts, and on 75 gauge-years of
ordinary rain.

- The most at a sound gauge was 41.8 mm in 15 minutes, and 292 mm in 24
  hours on 5 December 2015.
- One gauge was broken, with 3,327 mm in a day. All 480 of its readings
  fetched are marked, before and now.
- Nothing in the 75 gauge-years passed a limit, before or now. The
  largest there was 33.9 mm in 15 minutes and 112 mm in 24 hours.

**Gauge resets.** `qc_p_reset()` marks 25 mm or more in 15 minutes when
neither of the two readings either side holds over a tenth of it. It
used to ask only for a dry reading within half an hour afterwards. On
the 11 readings of 25 mm or more at sound gauges, the old check marked
six. Five of those have heavy rain just before and look real. The new
one marks the sixth alone: 38 mm, with 0.2 mm before and 0.4 mm after.

Of planted resets of 26, 35 and 48 mm, 200 of each, the new check found
99 to 100% at any time and 97 to 100% while it was raining. The old one
found 94 to 96% and 54 to 58%.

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
