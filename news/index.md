# Changelog

## reach.io 0.10.1

Two daily level limits changed after a trial on the Environment Agency’s
own daily series, 30 gauges and ten years each. `DATA_CHECKS.md` has the
results.

- A daily level can change by 5 m before it is marked, not 3. The old
  limit marked real floods.
- A steady daily record read to the nearest centimetre needs 100 days on
  one level to be called stuck, not
  10. A sensor stuck over 2 cm from the levels beside it is still marked
      at 10 days.
- `flatline_min_run` still sets one run length for every record where
  you give it.

## reach.io 0.10.0

Hourly and daily flow and level have quality limits of their own.
`DATA_CHECKS.md` has the results.

- [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  picks the limits from the step of each series. The limits for
  15-minute data have not changed. On daily flow they marked 21% of
  readings and 43% of the highest 1%; the daily ones mark 0.7% and 1.3%.
- The arguments that depend on the step are now `NULL` by default. A
  value of your own is used at every step, as before.
- `upward_spikes` is new. It is `FALSE` for daily data, where a short
  flood looks like a spike.
- Hourly and daily Silver files made earlier keep their old flags.
  Promote the Bronze data again to change them.

## reach.io 0.9.0

Flow and rain checks set on real Environment Agency records.
`DATA_CHECKS.md` has the results and what the checks miss.

- The flow drop check finds dropouts: a fall of 80% or more that jumps
  back within 48 hours. It marks every low reading, not just the first,
  on flows over 0.1 m³/s, not 1. It leaves tides alone where the flow
  turns negative within a day. `drop_ratio` is now 0.8 and
  `min_flow_for_drop` 0.1, and `drop_return_window` is new.
- A dropout that is also a flat run (code 9) is Suspect, not Rejected.
  Negative flows are still Rejected.
- The rain limits are 60 mm in 15 minutes and 350 mm in 24 hours, just
  over the UK records. They were 50 and 300.
- A gauge reset is 25 mm or more with almost no rain in the half hour
  either side. The old check marked real cloudbursts that stopped
  quickly.
  [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  takes `reset_window` and `reset_max_beside`; `reset_spike_k` and
  `reset_return_window` are gone.
- Silver files made earlier keep their old flags. Promote the Bronze
  data again to change them.

## reach.io 0.8.0

- [`read_hyrad()`](https://jonpaynea.github.io/reach.io/reference/read_hyrad.md)
  reads the catchment average rain or evaporation HYRAD exports, in
  either of its layouts, as a series object. Evaporation, in mm a day in
  the file, comes back in mm per step.

## reach.io 0.7.0

- [`record_span()`](https://jonpaynea.github.io/reach.io/reference/record_span.md)
  asks the EA Hydrology API when a measure’s record starts and ends,
  without downloading it.

## reach.io 0.6.0

Spike checks that find dropouts and leave most floods alone. Tested on
40 level and 40 flow gauges picked at random; `DATA_CHECKS.md` has the
results and what the checks miss.

- One spike check for level and flow. A spike is a jump, up or down,
  that comes back within four readings, with steady readings either
  side: over 0.1 m for level, and over half the flow and 0.05 m³/s for
  flow. The old checks looked only for rises, so they marked flood peaks
  and tides and missed dropouts.
- A level step is too fast to believe over 1 m, not 0.5 m.
- [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  takes `min_spike_change_m`, `min_spike_change_flow` and
  `min_spike_ratio`. They replace `spike_k`, `min_spike_rise_m`,
  `absolute_spike_k`, `min_spike_flow`, `min_spike_rise_ratio` and
  `absolute_spike_return_window`, which are gone. `spike_return_window`
  now covers flow too, and is 4.
- Silver files made earlier keep their old flags. Promote the Bronze
  data again to change them.

## reach.io 0.5.0

- [`read_performance_events()`](https://jonpaynea.github.io/reach.io/reference/read_performance_events.md)
  reads the ranked flow and level events from the performance testing
  table, `PT_raw_data.csv`, each once.
- [`download_event_data()`](https://jonpaynea.github.io/reach.io/reference/download_event_data.md)
  fetches the 15-minute record around each event from the EA Hydrology
  API, and can write a file for each in the layout PDM for PCs reads.

## reach.io 0.4.0

Quality control that leaves floods alone. The old limits marked 38% of a
year’s level readings and 42% of flow, and 44% of the highest 1% of
flows, which
[`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
then left out. Tested on 68 gauges picked at random; `DATA_CHECKS.md`
has the results and what the new limits miss.

### New limits in `promote_to_silver()`

- A flat level or a truncated flow is one that stands still for 24 hours
  (96 readings), not one hour. A flow of zero is never marked.
- A datum shift is one step of more than 0.1 m with the level steady
  either side. It was any change of 0.1 m between one six hours and the
  next, which is most floods. New `shift_max_range`.
- A fluctuation counts only swings of at least 5% of the flow. New
  `fluctuation_min_swing`.
- Daily and hourly rain are held to 300 mm in 24 hours at their own
  step. The limits set for 15 minutes no longer apply to them.
  `steps_per_day` is worked out from the series unless given.

### Flags

- A reading the EA marks Suspect or Estimated gets at least that flag.
  `use_supplier_flag = FALSE` goes by the checks alone.
- A missing reading has no flag. It was marked Good.
- Readings either side of a gap are not compared.

### Fixes

- [`list_silver_gauges()`](https://jonpaynea.github.io/reach.io/reference/list_silver_gauges.md)
  keeps underscores in a site number.
  [`check_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_gaps.md)
  and
  [`check_silver_gaps()`](https://jonpaynea.github.io/reach.io/reference/check_silver_gaps.md)
  no longer take in a site whose number ends in the one asked for, such
  as `1903_w1TH` for `w1TH`.
- Hourly readings come back as a `FlodeSeries`. They were a plain table
  with a warning.
- [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  goes by the stored period, so a series with many readings left out
  keeps its class.
- Requests are tried up to three times when the connection drops or the
  service is busy.
- An empty table given to
  [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  is refused in plain words.

### What changes for you

- **Promote your Silver data again.** Files already written keep their
  old flags.
- [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  returns Good readings only by default, so it now leaves out what the
  EA marks Suspect or Estimated. Use `min_quality = 3L` to keep them.

## reach.io 0.3.0

Six faults in which readings were lost, doubled, hidden or mixed.

### Fixes

- [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  returns each time once. A series received and promoted again came back
  with both copies. The latest receipt now wins, chosen before the
  quality filter.
  [`summarise_silver_coverage()`](https://jonpaynea.github.io/reach.io/reference/summarise_silver_coverage.md)
  counts the same way.
- Site numbers made only of digits keep a leading zero. `031555` became
  `31555` in
  [`build_gauge_registry()`](https://jonpaynea.github.io/reach.io/reference/build_gauge_registry.md)
  and in the catalogue functions.
- A download that fails part way says so in a warning, and the summary
  has a `missing` column with the dates. On disk, the download of that
  measure stops at the failure, so
  [`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md)
  carries on from there. It used to store the later years, and the gap
  was never filled.
- [`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
  finds stations whose EA identifier carries a reference, such as
  `<uuid>_589359`. That is 202 of the EA’s 4,739 15-minute series.
- Daily and 15-minute readings of one gauge are never filed as one
  series, even when downloaded in separate runs. A daily series no
  longer moves the start date of
  [`run_incremental()`](https://jonpaynea.github.io/reach.io/reference/run_incremental.md).
- [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  works on one series at a time, so two WISKI traces at a site are both
  kept and checked separately.
  [`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md)
  does the same.

### What changes for you

- **Rebuild any registry whose site numbers lost a zero.** The stored
  file holds the short number.
- On disk, any measure but the default one (15-minute, and instantaneous
  for flow and level) now always has a trace, such as `"daily_mean"`.
  The default never does. Where a gauge holds both, use
  `read_bronze(trace = "")` for the default.
- A store that already holds both resolutions as one series stops with
  an error. Choose with the new `period` argument of
  [`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
  and
  [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md).
  Where both were downloaded on the same day the daily value replaced
  the 09:00 reading, so download that gauge again.
- [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  stops when a gauge holds several series, as
  [`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
  does. Choose with the new `trace` or `supplier_code`.
- [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  refuses a table with two data types.

## reach.io 0.2.1

- [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  says how many readings its quality filter left out, by flag. It
  returns the same readings as before. The multi-gauge and catchment
  readers say so for each gauge.
- When nothing is left, the error says whether the dates or the quality
  filter emptied the result, and gives the flags.

## reach.io 0.2.0

### Breaking changes

- **The series classes now live in reach.utils.**
  [`FlodeFlow_15min()`](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html),
  [`FlodeRainfall_Daily()`](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html)
  and the rest, with
  [`as_data_table()`](https://rdrr.io/pkg/reach.utils/man/as_data_table.html),
  [`as_long()`](https://rdrr.io/pkg/reach.utils/man/as_long.html) and
  [`disagg_to_15min()`](https://rdrr.io/pkg/reach.utils/man/disagg_to_15min.html),
  are gone from here, with no wrappers. Load `reach.utils`, or write
  [`reach.utils::FlodeFlow_15min()`](https://rdrr.io/pkg/reach.utils/man/hydro_classes.html).
  Downloads and
  [`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
  and
  [`read_silver()`](https://jonpaynea.github.io/reach.io/reference/read_silver.md)
  return the same objects as before. Stored data are unchanged.
- An object saved to an `.rds` file by an older version keeps its old
  class name, so nothing recognises it. Read the data from the store
  again.

### Changes

- Printing a series also gives the number of missing values.
- `reach.utils` 0.10.0 or later is needed.

## reach.io 0.1.3.9001

- [`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
  and `compare_pe_sine(plot = TRUE)` are drawn in the `reach.viz` style,
  and need that package. No number changes. Records are black, fitted
  lines blue and markers orange. Both charts stay in this package: the
  notes that said they would move to `reach.viz` are gone.

## reach.io 0.1.3.9000

### Breaking changes

- **Rating curves now live only in reach.rate.** `apply_rating()`,
  `apply_inverse_rating()`, `check_limb_continuity()`,
  `fix_limb_continuity()`, `save_rating()`, `load_rating()`,
  `list_ratings()`, `FlodeRatingCurve` and `FlodeRatingSet` are gone
  from here, with no wrappers. Ratings already saved still read:
  `reach.rate::load_rating()` reads the same files. To rate a level
  object, use `reach.rate::rate_level(level, rating)`. The reach.rate
  0.4.0 notes say what replaces each function. **One result differs:** a
  stage below the lowest limb gave no flow here, and there it gives a
  flow marked `extrapolated`.

- **Water years come from reach.utils.** `add_hydro_year()` is gone,
  with no wrapper. Use
  [`reach.utils::water_year()`](https://rdrr.io/pkg/reach.utils/man/water_year.html).
  **The number changes:** October 2023 to September 2024 was 2024 here
  and is 2023 there, the year it starts in, as in the rest of the
  family.
  [`reach.utils::water_year_label()`](https://rdrr.io/pkg/reach.utils/man/water_year_label.html)
  writes it as `2023/24`. The day of the year, `hydro_year_day`, has no
  replacement: nothing used it.

### Behaviour changes

- [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  spike checks now need a minimum size. They compared a change only with
  the usual variation of the series, so they never fired where the
  series was mostly constant (nearly all 15-minute rainfall) and flagged
  ordinary rises on responsive rivers. **Flags change for flow, level
  and rain:**

  - Flow: a spike must rise by more than 50% of the flow before it and
    lose half of that rise within three steps (`min_spike_rise_ratio`,
    `absolute_spike_return_window`). A rise that stays high is no longer
    code 3, and so no longer code 8 (Rejected). This departs from
    UK-Flow15.
  - Level: a spike must rise by more than 0.2 m (`min_spike_rise_m`).
  - Rain: a gauge reset must be at least 25 mm (`min_reset_mm`) and is
    now Suspect, not Rejected, because a cloudburst can look the same.

- [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md)
  counts a rise of exactly `relative_spike_ratio` times the flow before
  it as a relative spike. It used to need more than that.

- `promote_to_silver(allow_negative = TRUE)` no longer rejects a
  negative flow that follows a sharp drop. The drop itself is still
  marked Suspect.

- The help for
  [`promote_to_silver()`](https://jonpaynea.github.io/reach.io/reference/promote_to_silver.md),
  `DATA_CHECKS.md` and the Silver article now say what a flag does: it
  never stops a promotion or removes a reading.

- [`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
  no longer treats missing readings as zero. Previously a missing value
  or missing timestamp contributed 0 to the combined series, and a
  timestamp where every source was missing became 0, which distorted the
  gradient. The new `missing` argument sets the rule: `"complete"` (the
  new default; only timestamps where every source is present are used),
  `"propagate"`, `"renormalise"` (weighted mean of the sources present;
  needs `weights_mode = "normalised"`) or `"legacy"` (the old zero-fill,
  with a warning, to reproduce older results). **Results change only
  where data were incomplete**; complete data give identical numbers.

- [`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
  now stops, instead of silently mis-matching, when the sources do not
  share one temporal resolution (for example daily flow against
  15-minute rainfall) or when a source has duplicated timestamps.
  Nothing is aggregated or resampled.

- The `FlodeRainfall_*`, `FlodeFlow_*`, `FlodeLevel_*` and
  `FlodePotEvap_*` constructors, and
  [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md),
  validate `from_date` / `to_date`: they must be a `"YYYY-MM-DD"`
  string, a `Date` or a `POSIXct` (or `NA`). Other strings
  (`"01/02/2020"`, `"2020-02-30"`, `"2020-01-01 10:00"`) are an error
  rather than being stored as free text.

- [`snap_offgrid_timestamps()`](https://jonpaynea.github.io/reach.io/reference/snap_offgrid_timestamps.md)
  now treats a reading as on the 15-minute grid only if it is an exact
  multiple of 15 minutes (a reading at 00:15:30 is off-grid), and leaves
  rows with a missing timestamp untouched instead of “snapping” them to
  an `NA` slot.

### New features

- [`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
  accepts `output_units = "mm"` for rainfall (and potential evaporation)
  depth, with no catchment area needed. It refuses to mix depth and flow
  volume.
- `weights_mode = "normalised"` turns the supplied weights into a
  weighted mean (default `"absolute"` keeps the previous behaviour).
  Weights are validated: one per source, finite, and non-negative with a
  non-zero sum when normalised.
- Optional diagnostics: `fit` (fitted gradient line), `rolling_window`
  (local gradient), `markers` (gradient of each segment between break
  dates you supply) and `completeness` (treat readings with unaccepted
  completeness labels as missing). `attr(p, "diagnostics")` reports
  sources, weights used, what was excluded and why, off-grid timestamps
  (counted, never snapped), and the overall gradient. No change points
  are detected automatically.
- Constructors and
  [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
  accept `Date` and `POSIXct` dates.
- New vignette
  [`vignette("rainfall-double-mass")`](https://jonpaynea.github.io/reach.io/articles/rainfall-double-mass.md).
