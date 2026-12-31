# ============================================================
# Tool:        Silver Tier QC Promotion — Flow Data
# Description: Traditional quality-control checks for 15-min
#              river flow data, implementing the Y-digit anomaly
#              coding scheme from the UK-Flow15 QC framework
#              (Fileni et al., 2026). Promotes Bronze Parquet
#              records to Silver tier with QC flags attached.
#
# !! TRIAL / SKELETON CODE — DO NOT USE OPERATIONALLY !!
# This file is a structural prototype intended to demonstrate
# the intended approach and way of working for Silver tier QC.
# Thresholds, check logic, and schema decisions have NOT been
# validated against EA operational data and WILL change.
# Do not apply promote_to_silver() to production datasets until
# this notice is removed following formal review and sign-off.
#
# Reference:   Fileni, F. et al. (2026). UK-Flow15 Part 1:
#              Development of a coherent national-scale 15-min
#              flow dataset. Earth Syst. Sci. Data (preprint).
#              https://doi.org/10.5194/essd-2026-152
#
# Flode Module: flode.io
# Author:      [Hydrometric Data Lead]
# Created:     2026-03-19
# Modified:    2026-03-19 - JP: initial skeleton version
# Tier:        2 (Silver)
# Inputs:      Bronze Parquet (data_type = "Q")
# Outputs:     Silver Parquet with qc_flag, qc_value, qc_y_code
# Dependencies: data.table, arrow
# ============================================================

# -- Silver schema overview ---------------------------------------------------
#
# The Silver schema extends the six Bronze columns with four QC columns:
#
# Inherited from Bronze:
#   timestamp      POSIXct UTC   Observation datetime
#   value          float64       Raw observed value (m3/s), as received
#   supplier_flag  character     Supplier quality code, or NA
#   dataset_id     character     Bronze dataset ID; join key to register
#   site_id        character     Supplier site identifier
#   data_type      character     Framework code: Q, H, P, SM, SWE
#
# Added by Silver promotion:
#   qc_flag        integer       1 = Good, 2 = Estimated,
#                                3 = Suspect, 4 = Rejected
#   qc_value       float64       Accepted value; NA where Rejected
#   qc_y_code      integer       UK-Flow15 Y-digit anomaly code (0-9):
#                                0  No issues
#                                1  Negative value
#                                2  Relative spike
#                                3  Absolute spike
#                                4  Dropout
#                                5  Fluctuation
#                                6  Truncated low flows
#                                7  Truncated high flows
#                                8  Combination of 2 and 3 (rel + abs spike)
#                                9  Combination of 4 with 6
#                                   (dropout + truncated low)
#   qc_flagged_at  POSIXct UTC   Timestamp of QC promotion run
#
# Y-digit → qc_flag mapping:
#   Y = 0            → 1 (Good)
#   Y = 2,3,4,5,6,7  → 3 (Suspect)
#   Y = 1,8,9        → 4 (Rejected)
#
# Priority rules (highest priority overwrites lower, per the paper):
#   Code 8 > Code 9 > Code 1 > Code 2 > Code 3 > Code 4 >
#   Code 6 = Code 7 > Code 5 > Code 0


# -- Individual QC check functions --------------------------------------------
#
# Each returns a logical vector the same length as `value`.
# TRUE means the check fired for that observation.
# NA values in `value` are always returned as FALSE (no flag).

#' Detect negative flow values (Y = 1)
#'
#' Flags observations where recorded flow is strictly below zero. Negative
#' values are physically unrealistic for standard fluvial gauges. They may
#' occur due to sensor drift, datum errors, or tidal backwater effects.
#'
#' Set `allow_negative = TRUE` in `apply_y_digit()` to suppress this check
#' for ultrasonic gauges or tidal reaches where bidirectional flow is expected.
#'
#' @param value Numeric vector of flow values (m3/s).
#' @return Logical vector; `TRUE` where `value < 0`.
#' @noRd
qc_negative <- function(value) {
  !is.na(value) & value < 0
}


#' Detect relative spikes between consecutive timesteps (Y = 2)
#'
#' A relative spike is a large positive jump in flow relative to the
#' immediately preceding value. Only fired where the preceding value exceeds
#' `min_baseline`, to avoid false positives during near-zero base flows where
#' any absolute change appears large in relative terms.
#'
#' @param value Numeric vector of flow values, ordered by time.
#' @param relative_spike_ratio Numeric. Minimum ratio of increase to previous
#'   value to be flagged. Default 10 (i.e. flow must increase ten-fold in a
#'   single 15-min step).
#' @param min_baseline Numeric. Minimum preceding flow (m3/s) below which
#'   the relative check is not applied. Default 0.1.
#' @return Logical vector; `TRUE` where a relative spike is detected.
#' @noRd
qc_relative_spike <- function(value,
                              relative_spike_ratio = 10,
                              min_baseline         = 0.1) {
  n       <- length(value)
  flag    <- logical(n)
  if (n < 2L) return(flag)

  lag_val <- c(NA_real_, value[-n])
  dv      <- value - lag_val

  tested  <- !is.na(lag_val) & !is.na(value) & lag_val > min_baseline
  # A rise of exactly the ratio counts; the tolerance absorbs decimal rounding
  # (3.3 - 0.3 is stored as slightly under 3)
  flag[tested] <- (dv / lag_val)[tested] >= relative_spike_ratio - 1e-8
  flag
}


#' Detect spikes: a jump that soon goes back (Y = 3 and H = 2)
#'
#' A spike is a jump, up or down, from steady readings, that returns to where it
#' started within `spike_return_window` readings. Used for flow and level alike.
#' Four things must hold:
#'
#' * the jump is over `min_change`, and over `min_ratio` of the reading before it;
#' * a reading within the window is back within `return_tolerance` of the jump from
#'   the reading before it;
#' * the step back is itself at least half the jump, so a spike ends as abruptly as
#'   it starts. A flood or a pumped level comes back gradually;
#' * the `steady_window` readings before the jump, and again those after the return,
#'   range over no more than half the jump.
#'
#' It replaces the UK-Flow15 absolute spike, which looks for rises against the usual
#' step of the series. That one flagged flood peaks and missed dropouts.
#' `DATA_CHECKS.md` has the results of both on real gauges.
#'
#' @param value Numeric vector, ordered by time.
#' @param min_change Numeric. The jump must be more than this, in the units of
#'   `value`.
#' @param min_ratio Numeric. The jump must also be more than this fraction of the
#'   reading before it. Default 0 (no such limit).
#' @param spike_return_window Integer. Readings within which the value must be back,
#'   so also the most readings a spike can hold. Default 4 (one hour).
#' @param return_tolerance,min_step_back,steady_range Numeric. Fractions of the jump:
#'   how near the return must come, the smallest step back, and the largest range on
#'   either side. Defaults 0.25, 0.5 and 0.5.
#' @param steady_window Integer. Readings compared on each side. Default 8. At least
#'   two must be present on each.
#' @param upward_spikes Logical. `FALSE` looks for downward spikes only. A flood that
#'   lasts a day looks like an upward one in daily data. Default `TRUE`.
#' @return Logical vector; `TRUE` from the jump until the value is back.
#' @noRd
qc_spike <- function(value,
                     min_change,
                     min_ratio           = 0,
                     spike_return_window = 4L,
                     return_tolerance    = 0.25,
                     min_step_back       = 0.5,
                     steady_range        = 0.5,
                     steady_window       = 8L,
                     upward_spikes       = TRUE) {
  n    <- length(value)
  flag <- logical(n)
  if (n < 3L) return(flag)

  jump   <- c(NA_real_, diff(value))
  before <- c(NA_real_, value[-n])
  # The tolerance absorbs decimal rounding: 1.1 - 1 is stored as slightly over 0.1
  limit  <- pmax(min_change, min_ratio * abs(before)) + 1e-8

  steady <- function(from, to, size) {
    x <- value[max(1L, from):min(n, to)]
    x <- x[!is.na(x)]
    length(x) >= 2L && diff(range(x)) <= steady_range * size
  }

  for (i in which(!is.na(jump) & abs(jump) > limit & (upward_spikes | jump < 0))) {
    size  <- abs(jump[i])
    ahead <- i + seq_len(min(as.integer(spike_return_window), n - i))
    back  <- ahead[which(abs(value[ahead] - before[i]) <= return_tolerance * size)]
    if (i == n || length(back) == 0L) next
    back  <- back[1L]
    # With a missing reading just before the return, the step back is not known
    if (is.na(jump[back]) || abs(jump[back]) < min_step_back * size) next
    if (steady(i - steady_window, i - 1L, size) &&
          steady(back, back + steady_window - 1L, size)) {
      flag[i:(back - 1L)] <- TRUE
    }
  }
  flag & !is.na(value)
}


#' Detect dropouts in flow (Y = 4)
#'
#' A dropout is a sudden fall to a small part of the flow, and a sudden return.
#' Every low reading is marked. All of these must hold:
#'
#' 1. The flow falls by at least `drop_ratio` in one step, from more than
#'    `min_flow_for_drop`. The fall is also measured from the median of the eight
#'    readings before, so that the return from a bad spike is not one.
#' 2. It is back to half the flow before within `drop_return_window` readings.
#' 3. No more than one reading lies between the last low one and that return. Water
#'    let through a sluice or mill comes back gradually.
#' 4. No flow within 96 readings either side (a day of 15-minute ones) is negative,
#'    which leaves out most tides.
#'
#' `DATA_CHECKS.md` has the results on real gauges.
#'
#' @param value Numeric vector of flow values, ordered by time.
#' @param drop_ratio Numeric. Smallest fall to mark, as a fraction of the flow
#'   before it. Default 0.8.
#' @param min_flow_for_drop Numeric. The flow before must be more than this
#'   (m3/s). Default 0.1.
#' @param drop_return_window Integer. Readings within which the flow must be back.
#'   Default 192 (48 hours).
#' @return Logical vector; `TRUE` for each reading of a dropout.
#' @noRd
qc_drop <- function(value,
                    drop_ratio         = 0.8,
                    min_flow_for_drop  = 0.1,
                    drop_return_window = 192L) {
  n    <- length(value)
  flag <- logical(n)
  if (n < 3L) return(flag)

  before   <- c(NA_real_, value[-n])
  negative <- which(value < 0)
  # The tolerance absorbs decimal rounding, as in qc_spike()
  falls <- which(value >= 0 & before > min_flow_for_drop &
                   before - value >= drop_ratio * before - 1e-8)

  for (i in falls) {
    if (flag[i] || i == n) next
    usual <- stats::median(value[max(1L, i - 8L):(i - 1L)], na.rm = TRUE)
    low   <- (1 - drop_ratio) * usual + 1e-8
    if (usual <= min_flow_for_drop || value[i] > low) next

    ahead <- i + seq_len(min(as.integer(drop_return_window), n - i))
    back  <- ahead[which(value[ahead] >= 0.5 * before[i])]
    if (length(back) == 0L) next
    run  <- i:(back[1L] - 1L)
    last <- max(run[which(value[run] <= low)])
    if (back[1L] - last > 2L) next
    if (any(value[i:last] > low, na.rm = TRUE)) next
    if (any(negative >= i - 96L & negative <= last + 96L)) next
    flag[i:last] <- TRUE
  }
  flag & !is.na(value)
}


#' Detect recurrent short-period fluctuations (Y = 5)
#'
#' Flags observations embedded in a sequence of rapid alternating
#' increases and decreases. These oscillating patterns are physically
#' implausible at 15-min resolution and typically indicate sensor
#' interference, pump cycling, or data transmission artefacts.
#'
#' Detection: within a rolling window of `fluctuation_window` consecutive
#' step-changes, count direction reversals (a rise followed at once by a fall, or
#' the other way round) where both changes are at least `fluctuation_min_swing`
#' of the flow. If the count meets or exceeds `fluctuation_min_reversals`, all
#' observations in that window are flagged. The minimum swing is an addition to
#' the UK-Flow15 method: most gauges wobble by a per cent or so all the time.
#'
#' @param value Numeric vector of flow values, ordered by time.
#' @param fluctuation_window Integer. Window size in timesteps. Default 8
#'   (two hours at 15-min resolution).
#' @param fluctuation_min_reversals Integer. Minimum direction reversals in
#'   the window to trigger the flag. Default 4.
#' @param fluctuation_min_swing Numeric. Smallest change that counts, as a
#'   fraction of the larger of the two flows. Default 0.05.
#' @return Logical vector; `TRUE` where fluctuation is detected.
#' @noRd
qc_fluctuation <- function(value,
                           fluctuation_window        = 8L,
                           fluctuation_min_reversals = 4L,
                           fluctuation_min_swing     = 0.05) {
  n    <- length(value)
  flag <- logical(n)
  w    <- as.integer(fluctuation_window)
  if (n < w + 1L) return(flag)

  before <- value[-n]
  after  <- value[-1L]
  dv     <- after - before
  # 0 for a change too small to count, so it can be no part of a reversal
  sgn    <- sign(dv) * (abs(dv) >= fluctuation_min_swing * pmax(abs(before), abs(after)))
  sgn[is.na(sgn)] <- 0
  reversal <- c(FALSE, sgn[-1L] * sgn[-length(sgn)] < 0)  # length n - 1

  # Reversals in each window of w changes; flag every observation in a hit
  total <- c(0L, cumsum(reversal))
  last  <- seq(w, n - 1L)
  hits  <- last[total[last + 1L] - total[last - w + 1L] >= fluctuation_min_reversals]
  for (i in hits) flag[(i - w + 2L):(i + 1L)] <- TRUE
  flag & !is.na(value)
}


#' Detect truncated low flows (Y = 6)
#'
#' A low-flow truncation occurs when a recording instrument reaches its
#' minimum sensitivity floor, producing long runs of identical values at the
#' low end of the flow distribution. Detected via run-length encoding: runs
#' of at least `truncation_min_run` consecutive identical values are flagged
#' where the run value falls at or below the `truncation_low_quantile`
#' percentile of the full record. A flow of zero is left alone: streams dry up.
#'
#' @param value Numeric vector of flow values, ordered by time.
#' @param truncation_min_run Integer. Minimum run length to flag. Default 96
#'   (24 hours of identical 15-min values).
#' @param truncation_low_quantile Numeric (0–1). Percentile ceiling for a
#'   run to be considered a low-flow truncation. Default 0.1.
#' @return Logical vector; `TRUE` where low-flow truncation is detected.
#' @noRd
qc_truncation_low <- function(value,
                              truncation_min_run      = 96L,
                              truncation_low_quantile = 0.1) {
  n    <- length(value)
  flag <- logical(n)
  if (n < truncation_min_run) return(flag)

  threshold <- quantile(value, truncation_low_quantile, na.rm = TRUE)
  r         <- rle(round(value, digits = 4L))
  ends      <- cumsum(r$lengths)
  starts    <- ends - r$lengths + 1L

  for (i in seq_along(r$lengths)) {
    if (!is.na(r$values[i]) && r$values[i] != 0 &&
          r$lengths[i] >= truncation_min_run &&
          r$values[i] <= threshold) {
      flag[starts[i]:ends[i]] <- TRUE
    }
  }
  flag
}


#' Detect truncated high flows (Y = 7)
#'
#' A high-flow truncation occurs when the recording instrument reaches its
#' maximum capacity, producing long runs of identical values at the high end
#' of the flow distribution. Detection mirrors `qc_truncation_low()`: runs
#' of at least `truncation_min_run` consecutive identical values at or above
#' the `truncation_high_quantile` percentile are flagged. Zero is left alone here
#' too, for a stream that is dry most of the year.
#'
#' @param value Numeric vector of flow values, ordered by time.
#' @param truncation_min_run Integer. Minimum run length to flag. Default 96.
#' @param truncation_high_quantile Numeric (0–1). Percentile floor for a
#'   run to be considered a high-flow truncation. Default 0.9.
#' @return Logical vector; `TRUE` where high-flow truncation is detected.
#' @noRd
qc_truncation_high <- function(value,
                               truncation_min_run       = 96L,
                               truncation_high_quantile = 0.9) {
  n    <- length(value)
  flag <- logical(n)
  if (n < truncation_min_run) return(flag)

  threshold <- quantile(value, truncation_high_quantile, na.rm = TRUE)
  r         <- rle(round(value, digits = 4L))
  ends      <- cumsum(r$lengths)
  starts    <- ends - r$lengths + 1L

  for (i in seq_along(r$lengths)) {
    if (!is.na(r$values[i]) && r$values[i] != 0 &&
          r$lengths[i] >= truncation_min_run &&
          r$values[i] >= threshold) {
      flag[starts[i]:ends[i]] <- TRUE
    }
  }
  flag
}


# -- Stage / Level (H) QC check functions -------------------------------------
#
# H-digit codes mirror the Y-digit approach but are tuned for stage/level
# series. Stage data has different physical bounds and failure modes to flow:
# spikes tend to be localised (debris, ice, sensor contact), flat-lining
# indicates a frozen or stuck sensor, and datum shifts reflect recalibration
# or sensor movement rather than the physical event dynamics seen in flow.
#
# H-digit code table:
#   0  No issues
#   1  Outside plausible datum range
#   2  Spike (large step up with return within short window)
#   3  Rate of change exceeded physical bound (single step)
#   4  Flat-line (identical value over extended period)
#   5  Datum shift (one sudden step that then holds)
#
# Stage-flow consistency (H-code 6 in the original plan) requires a paired
# flow series and is exposed as a standalone function rather than being
# applied automatically inside promote_to_silver().
#
# Priority: code 1 > code 2 > code 3 > code 4 > code 5 > code 0
# All H codes map to qc_flag 3 (Suspect); none auto-Reject.


#' Detect stage values outside plausible datum bounds (H = 1)
#'
#' Flags readings that fall outside the physically credible operating range
#' for the instrument installation. Bounds are station-specific and must be
#' supplied by the caller; defaults are \code{-Inf} / \code{Inf} (no check).
#'
#' @param value Numeric vector of stage/level values (mAOD or mASD).
#' @param min_datum Numeric. Minimum credible stage. Default \code{-Inf}.
#' @param max_credible Numeric. Maximum credible stage. Default \code{Inf}.
#' @return Logical vector; \code{TRUE} where value is outside bounds.
#' @noRd
qc_h_range <- function(value, min_datum = -Inf, max_credible = Inf) {
  !is.na(value) & (value < min_datum | value > max_credible)
}


#' Detect physically implausible rates of change in stage (H = 3)
#'
#' Rivers and reservoirs can only rise or fall at physically bounded rates.
#' Single-step changes larger than \code{max_rise_per_step} or
#' \code{max_fall_per_step} are probably instrument artefacts, though a flash flood
#' or a sluice can move a level by over a metre in 15 minutes.
#' Thresholds should be set in the same units as \code{value} per timestep.
#'
#' @param value Numeric vector of stage values, ordered by time.
#' @param max_rise_per_step Numeric. Maximum credible rise per timestep.
#'   Default 1 (suitable for 15-min data in metres).
#' @param max_fall_per_step Numeric. Maximum credible fall per timestep.
#'   Default 1.
#' @return Logical vector; \code{TRUE} at the timestep where the rate was
#'   exceeded (the destination of the step, not the origin).
#' @noRd
qc_h_rate_of_change <- function(value,
                                max_rise_per_step = 1,
                                max_fall_per_step = 1) {
  n    <- length(value)
  flag <- logical(n)
  if (n < 2L) return(flag)

  dv          <- diff(value)
  flag[-1L]   <- !is.na(dv) & (dv > max_rise_per_step | dv < -max_fall_per_step)
  flag
}


#' Detect flat-lined stage (H = 4)
#'
#' A frozen or stuck sensor produces long runs of identical values across its
#' full operating range — not restricted to low or high quantiles as in the
#' flow truncation checks. Any run of \code{flatline_min_run} or more
#' identical values is flagged.
#'
#' A steady gauge read to the nearest centimetre repeats itself without being
#' stuck. A run there needs \code{coarse_min_run} readings, if it is at most 2 cm
#' from the level before it or after it. See \code{.coarse_run()}.
#'
#' @param value Numeric vector of stage values, ordered by time.
#' @param flatline_min_run Integer. Minimum run length to flag. Default 96
#'   (24 hours of identical 15-min values).
#' @param coarse_min_run Integer. Minimum run length to flag in a steady record
#'   read to the centimetre. Default \code{flatline_min_run}, which treats it like
#'   any other.
#' @return Logical vector; \code{TRUE} throughout each flagged run.
#' @noRd
qc_h_flatline <- function(value, flatline_min_run = 96L,
                          coarse_min_run = flatline_min_run) {
  n    <- length(value)
  flag <- logical(n)
  if (n < flatline_min_run) return(flag)

  r      <- rle(round(value, digits = 4L))
  ends   <- cumsum(r$lengths)
  starts <- ends - r$lengths + 1L

  for (i in seq_along(r$lengths)) {
    if (!is.na(r$values[i]) && r$lengths[i] >= flatline_min_run) {
      flag[starts[i]:ends[i]] <- r$lengths[i] >= coarse_min_run ||
        !.coarse_run(value, starts[i], ends[i])
    }
  }
  flag
}


#' Is a flat run what a steady gauge read to the centimetre would give?
#'
#' It is where every level within 100 readings either side is a whole number of
#' centimetres, with three different ones or more, and the next different level
#' before or after the run is at most 2 cm away. A record kept to the millimetre
#' fails the first test, and a sensor stuck away from the river's level the second.
#'
#' @param value Numeric vector of stage values in metres, ordered by time.
#' @param from,to Integer. The run's first and last positions.
#' @return `TRUE` or `FALSE`.
#' @noRd
.coarse_run <- function(value, from, to) {
  cm     <- value * 100
  held   <- cm[from]
  before <- cm[seq_len(from - 1L)]
  after  <- cm[-seq_len(to)]
  near   <- c(held, utils::tail(before, 100L), utils::head(after, 100L))
  near   <- near[!is.na(near)]
  whole  <- all(abs(near - round(near)) < 1e-6)
  if (!whole || length(unique(round(near))) < 3L) return(FALSE)
  other <- function(x) x[!is.na(x) & abs(x - held) > 0.5]
  beside <- c(utils::tail(other(before), 1L), utils::head(other(after), 1L))
  any(abs(beside - held) < 2.5)
}


#' Detect stage–flow consistency failures (standalone utility)
#'
#' Flags timesteps where stage and flow move in opposite directions
#' consistently over a rolling window — physically implausible for a single
#' cross-section under normal conditions. This check requires a paired flow
#' series and is therefore not called automatically inside
#' \code{promote_to_silver()}; it is exposed as a standalone utility for use
#' in multi-type workflows.
#'
#' @param stage Numeric vector of stage values, ordered by time.
#' @param flow Numeric vector of flow values the same length as \code{stage}.
#' @param consistency_window Integer. Rolling window size in timesteps.
#'   Default 4.
#' @return Logical vector; \code{TRUE} where sustained inconsistency is
#'   detected.
#'
#' @export
qc_h_stage_flow_consistency <- function(stage, flow,
                                        consistency_window = 4L) {
  n <- length(stage)
  flag <- logical(n)
  if (length(flow) != n)
    stop("`stage` and `flow` must be the same length.")
  if (n < consistency_window + 1L) return(flag)

  d_stage <- diff(stage)
  d_flow  <- diff(flow)

  nonzero <- !is.na(d_stage) & !is.na(d_flow)
  incon   <- nonzero &
    sign(d_stage) != 0L & sign(d_flow) != 0L &
    sign(d_stage) != sign(d_flow)

  w <- as.integer(consistency_window)
  for (i in seq(w, n - 1L)) {
    if (sum(incon[(i - w + 1L):i], na.rm = TRUE) >= w) {
      flag[(i - w + 2L):(i + 1L)] <- TRUE
    }
  }
  flag
}


#' Detect persistent datum shifts in stage (H = 5)
#'
#' A recalibration, datum reset or knock to the gauge moves the level in one
#' step, and it then stays there. This looks for a single step of more than
#' `shift_threshold` with little movement either side: over the `shift_window`
#' readings before it, and again over those after it, the level may range over no
#' more than `shift_max_range` of the step. The readings after it are flagged.
#'
#' A flood also raises the level by more than the threshold, but over many steps,
#' so it is not flagged. The cost is that a shift during a flood is missed.
#'
#' @param value Numeric vector of stage values, ordered by time.
#' @param shift_window Integer. Readings compared on each side of the step.
#'   Default 24 (six hours at 15-min resolution).
#' @param shift_threshold Numeric. Smallest step to flag (same units as
#'   \code{value}). Default 0.1.
#' @param shift_max_range Numeric. Largest range allowed on each side, as a
#'   fraction of the step. Default 0.5.
#' @return Logical vector; \code{TRUE} in the post-shift window where a
#'   datum shift is detected.
#' @noRd
qc_h_datum_shift <- function(value,
                             shift_window    = 24L,
                             shift_threshold = 0.1,
                             shift_max_range = 0.5) {
  n    <- length(value)
  flag <- logical(n)
  w    <- as.integer(shift_window)
  if (n < 2L * w) return(flag)

  step  <- abs(diff(value))
  steps <- which(!is.na(step) & step > shift_threshold)
  for (i in steps[steps >= w & steps <= n - w]) {
    before <- value[(i - w + 1L):i]
    after  <- value[(i + 1L):(i + w)]
    if (anyNA(before) || anyNA(after)) next
    if (max(diff(range(before)), diff(range(after))) <= shift_max_range * step[i]) {
      flag[(i + 1L):(i + w)] <- TRUE
    }
  }
  flag
}


# -- H-digit assembly ---------------------------------------------------------

#' Apply all Stage/Level QC checks and return H-digit codes
#'
#' Runs all five automated H checks against an ordered stage series and
#' combines results into a single integer code per observation. Stage-flow
#' consistency is not applied here as it requires a paired flow series; use
#' \code{\link{qc_h_stage_flow_consistency}()} directly for that check.
#'
#' Priority order (highest overwrites lower):
#' code 1 (range) > code 2 (spike) > code 3 (rate of change) >
#' code 4 (flatline) > code 5 (datum shift) > code 0 (clean)
#'
#' @param value Numeric vector of stage values, ordered by time.
#' @param min_datum,max_credible Forwarded to \code{qc_h_range()}.
#' @param min_spike_change_m,spike_return_window Forwarded to \code{qc_spike()}.
#' @param max_rise_per_step,max_fall_per_step Forwarded to
#'   \code{qc_h_rate_of_change()}.
#' @param flatline_min_run,coarse_min_run Forwarded to \code{qc_h_flatline()}.
#' @param shift_window,shift_threshold,shift_max_range Forwarded to
#'   \code{qc_h_datum_shift()}.
#' @return Integer vector of H-digit codes (0–5), one per observation.
#' @noRd
apply_h_code <- function(value,
                         min_datum           = -Inf,
                         max_credible        =  Inf,
                         min_spike_change_m  = 0.1,
                         spike_return_window = 4L,
                         spike_steady_window = 8L,
                         upward_spikes       = TRUE,
                         max_rise_per_step   = 1,
                         max_fall_per_step   = 1,
                         flatline_min_run    = 96L,
                         coarse_min_run      = 96L,
                         shift_window        = 24L,
                         shift_threshold     = 0.1,
                         shift_max_range     = 0.5) {
  rng <- qc_h_range(value, min_datum, max_credible)
  spk <- qc_spike(value, min_spike_change_m, spike_return_window = spike_return_window,
                  steady_window = spike_steady_window, upward_spikes = upward_spikes)
  roc <- qc_h_rate_of_change(value, max_rise_per_step, max_fall_per_step)
  flt <- qc_h_flatline(value, flatline_min_run, coarse_min_run)
  dst <- qc_h_datum_shift(value, shift_window, shift_threshold, shift_max_range)

  h        <- integer(length(value))
  h[dst]   <- 5L
  h[flt]   <- 4L
  h[roc]   <- 3L
  h[spk]   <- 2L
  h[rng]   <- 1L
  h
}


#' Map H-digit codes to framework qc_flag values
#'
#' All non-zero H codes map to 3 (Suspect). Automatic Rejection is not
#' applied to stage data — decisions about Rejected status require manual
#' review or downstream rule application.
#'
#' @param h Integer vector of H-digit codes (0–5).
#' @return Integer vector of qc_flag values (1 or 3).
#' @noRd
h_to_qc_flag <- function(h) {
  flag           <- integer(length(h))
  flag[h == 0L]  <- 1L   # Good
  flag[h  > 0L]  <- 3L   # Suspect
  flag
}


# -- Rainfall (P) QC check functions ------------------------------------------
#
# P-digit codes cover the common failure modes of tipping-bucket and
# catchment-average rainfall gauges at 15-min resolution. Unlike flow and
# stage, rainfall is non-negative and physically bounded by climatological
# maxima. Two checks (dry run during wet periods, temporal isolation) require
# external reference data and are exposed as standalone functions rather than
# being called automatically inside promote_to_silver().
#
# P-digit code table:
#   0  No issues
#   1  Negative value            → Rejected
#   2  Intensity cap exceeded    → Suspect
#   3  24-h accumulation cap     → Suspect
#   4  Flat-line / dry run       → Suspect  (standalone; needs wet-period mask)
#   5  Counter reset / overflow  → Suspect
#   6  Temporal isolation        → Suspect  (standalone; needs neighbours)
#
# Code 1 maps to Rejected; codes 2 to 6 map to Suspect.


#' Detect negative rainfall values (P = 1)
#'
#' Negative increments in 15-min rainfall data are physically impossible and
#' indicate a sensor reset, overflow artefact, or data transmission error.
#'
#' @param value Numeric vector of 15-min rainfall increments (mm).
#' @return Logical vector; \code{TRUE} where \code{value < 0}.
#' @noRd
qc_p_negative <- function(value) {
  !is.na(value) & value < 0
}


#' Detect 15-min intensities exceeding a credible maximum (P = 2)
#'
#' Flags individual 15-min values that exceed the physically credible
#' maximum rainfall intensity for the UK climate. The default of 60 mm per
#' 15 minutes is just over the UK record of about 56 mm (Bolton, 1964); adjust for
#' specific regional contexts.
#'
#' @param value Numeric vector of 15-min rainfall increments (mm).
#' @param max_intensity_15min Numeric. Credible maximum (mm/15 min).
#'   Default 60.
#' @return Logical vector; \code{TRUE} where intensity exceeds the cap.
#' @noRd
qc_p_intensity <- function(value, max_intensity_15min = 60) {
  !is.na(value) & value > max_intensity_15min
}


#' Detect 24-hour accumulations exceeding a credible maximum (P = 3)
#'
#' Computes a rolling sum over \code{steps_per_day} consecutive timesteps
#' and flags all observations in windows whose total exceeds
#' \code{max_daily_mm}. The default of 350 mm is just over the UK record of
#' 341.4 mm (Honister Pass, 2015).
#'
#' @param value Numeric vector of 15-min rainfall increments (mm),
#'   ordered by time.
#' @param max_daily_mm Numeric. Maximum credible 24-hour total (mm).
#'   Default 350.
#' @param steps_per_day Integer. Number of timesteps per 24 hours.
#'   Default 96 (15-min data).
#' @return Logical vector; \code{TRUE} for all observations in windows
#'   that exceed the daily cap.
#' @noRd
qc_p_daily_cap <- function(value,
                           max_daily_mm  = 350,
                           steps_per_day = 96L) {
  n    <- length(value)
  flag <- logical(n)
  s    <- as.integer(steps_per_day)
  if (n < s) return(flag)

  for (i in seq(s, n)) {
    idx <- (i - s + 1L):i
    if (sum(value[idx], na.rm = TRUE) > max_daily_mm) {
      flag[idx] <- TRUE
    }
  }
  flag
}


#' Detect extended dry runs during known wet periods (standalone utility)
#'
#' Long sequences of zero rainfall during periods when neighbouring gauges
#' are recording rain suggest a blocked or frozen gauge. This check requires
#' an external \code{wet_period_mask} (a logical vector of the same length
#' as \code{value}, \code{TRUE} where the period is known to be wet) and is
#' therefore not applied automatically inside \code{promote_to_silver()}.
#'
#' @param value Numeric vector of 15-min rainfall increments (mm),
#'   ordered by time.
#' @param wet_period_mask Logical vector, same length as \code{value}.
#'   \code{TRUE} indicates the timestep falls within a known wet period.
#' @param dry_run_min_steps Integer. Minimum consecutive zero-rainfall steps
#'   during a wet period to trigger the flag. Default 12 (three hours).
#' @return Logical vector; \code{TRUE} throughout each flagged dry run.
#'
#' @export
qc_p_dry_run <- function(value, wet_period_mask, dry_run_min_steps = 12L) {
  n <- length(value)
  flag <- logical(n)
  if (length(wet_period_mask) != n)
    stop("`value` and `wet_period_mask` must be the same length.")
  if (n < dry_run_min_steps) return(flag)

  is_dry_in_wet <- !is.na(value) & value == 0 & wet_period_mask
  r      <- rle(is_dry_in_wet)
  ends   <- cumsum(r$lengths)
  starts <- ends - r$lengths + 1L

  for (i in seq_along(r$lengths)) {
    if (isTRUE(r$values[i]) && r$lengths[i] >= dry_run_min_steps) {
      flag[starts[i]:ends[i]] <- TRUE
    }
  }
  flag
}


#' Detect tipping-bucket counter resets and overflows (P = 5)
#'
#' A counter reset or overflow gives one deep reading with almost no rain either
#' side. A cloudburst of the same depth builds up and tails off, so the readings
#' beside it hold rain. A reading is marked where it is at least `min_reset_mm` and
#' none of the `reset_window` readings either side is more than `reset_max_beside`
#' of it. A very short cloudburst can still look the same, so the flag is Suspect
#' and the value is kept.
#'
#' @param value Numeric vector of 15-min rainfall increments (mm),
#'   ordered by time.
#' @param min_reset_mm Numeric (mm). Smallest increment to flag. Default 25.
#' @param reset_window Integer. Readings looked at on each side. Default 2 (half an
#'   hour). At least one after it must be present.
#' @param reset_max_beside Numeric. The most rain a reading beside it may hold, as a
#'   fraction of it. Default 0.1.
#' @return Logical vector; \code{TRUE} at the overflow timestep.
#' @noRd
qc_p_reset <- function(value,
                       min_reset_mm     = 25,
                       reset_window     = 2L,
                       reset_max_beside = 0.1) {
  n    <- length(value)
  flag <- logical(n)
  side <- seq_len(as.integer(reset_window))

  for (i in which(value >= min_reset_mm)) {
    after  <- value[(i + side)[i + side <= n]]
    beside <- c(value[(i - side)[i - side >= 1L]], after)
    flag[i] <- !all(is.na(after)) &&
      all(beside <= reset_max_beside * value[i], na.rm = TRUE)
  }
  flag
}


#' Detect rainfall isolated from neighbouring gauges (standalone utility)
#'
#' Rain recorded at a site while all (or most) neighbouring gauges report
#' zero suggests a localised instrument artefact rather than a genuine event.
#' This check requires neighbour readings and is therefore not applied
#' automatically inside \code{promote_to_silver()}.
#'
#' @param value Numeric vector of 15-min rainfall increments (mm).
#' @param neighbours Matrix or data.frame with one row per timestep and one
#'   column per neighbouring gauge. Values are 15-min increments (mm).
#' @param isolation_threshold Numeric. Values at or below this level are
#'   treated as "zero rain" when assessing neighbours. Default 0.2 mm.
#' @param isolation_fraction Numeric (0–1). Fraction of neighbours that must
#'   report zero for the isolation check to fire. Default 0.8.
#' @return Logical vector; \code{TRUE} where isolated rainfall is detected.
#'
#' @export
qc_p_temporal_consistency <- function(value, neighbours,
                                      isolation_threshold = 0.2,
                                      isolation_fraction  = 0.8) {
  n <- length(value)
  flag <- logical(n)

  if (!is.matrix(neighbours) && !is.data.frame(neighbours))
    stop("`neighbours` must be a matrix or data.frame of neighbour readings.")
  if (nrow(neighbours) != n)
    stop("`neighbours` must have the same number of rows as `value`.")

  nbr_mat <- as.matrix(neighbours)
  n_nbrs  <- ncol(nbr_mat)
  if (n_nbrs == 0L) return(flag)

  nbr_zero_frac <- apply(nbr_mat, 1, function(row) {
    sum(!is.na(row) & row <= isolation_threshold) / n_nbrs
  })

  flag <- !is.na(value) & value > isolation_threshold &
    !is.na(nbr_zero_frac) & nbr_zero_frac >= isolation_fraction
  flag
}


# -- P-digit assembly ---------------------------------------------------------

#' Apply automated Rainfall QC checks and return P-digit codes
#'
#' Runs the four self-contained P checks (negative, intensity cap, daily cap,
#' counter reset) against an ordered 15-min rainfall series. The dry-run and
#' temporal-isolation checks require external reference data and must be
#' applied separately via \code{\link{qc_p_dry_run}()} and
#' \code{\link{qc_p_temporal_consistency}()}.
#'
#' Priority order:
#' code 1 (negative) = code 5 (reset) > code 2 (intensity) >
#' code 3 (daily cap) > code 0 (clean)
#'
#' The intensity and counter-reset limits are depths per 15 minutes, so they are
#' applied only where `step_secs` is 15 minutes or less.
#'
#' @param value Numeric vector of rainfall increments (mm).
#' @param step_secs Numeric. Seconds between readings. Default 900.
#' @param max_intensity_15min Forwarded to \code{qc_p_intensity()}.
#' @param max_daily_mm Forwarded to \code{qc_p_daily_cap()}.
#' @param steps_per_day Forwarded to \code{qc_p_daily_cap()}. \code{NULL} (default)
#'   works it out from \code{step_secs}.
#' @param min_reset_mm,reset_window,reset_max_beside Forwarded to
#'   \code{qc_p_reset()}.
#' @return Integer vector of P-digit codes (0–5), one per observation.
#' @noRd
apply_p_code <- function(value,
                         step_secs           = 900,
                         max_intensity_15min = 60,
                         max_daily_mm        = 350,
                         steps_per_day       = NULL,
                         min_reset_mm        = 25,
                         reset_window        = 2L,
                         reset_max_beside    = 0.1) {
  if (is.null(steps_per_day)) steps_per_day <- max(1L, as.integer(round(86400 / step_secs)))

  none <- logical(length(value))
  fine <- step_secs <= 900
  neg  <- qc_p_negative(value)
  int  <- if (fine) qc_p_intensity(value, max_intensity_15min) else none
  cap  <- qc_p_daily_cap(value, max_daily_mm, steps_per_day)
  rst  <- if (fine) qc_p_reset(value, min_reset_mm, reset_window, reset_max_beside) else none

  p        <- integer(length(value))
  p[cap]   <- 3L
  p[int]   <- 2L
  p[rst]   <- 5L
  p[neg]   <- 1L   # highest priority
  p
}


#' Map P-digit codes to framework qc_flag values
#'
#' @param p Integer vector of P-digit codes (0–5).
#' @return Integer vector of qc_flag values (1, 3, or 4).
#' @noRd
p_to_qc_flag <- function(p) {
  flag                    <- integer(length(p))
  flag[p == 0L]      <- 1L   # Good
  flag[p %in% 2L:6L] <- 3L   # Suspect
  flag[p == 1L]      <- 4L   # Rejected
  flag
}


# -- Y-digit assembly ---------------------------------------------------------

#' Apply all traditional QC checks and return the UK-Flow15 Y-digit code
#'
#' Runs all seven individual QC checks against an ordered flow series and
#' combines their results into a single integer code per observation,
#' following the UK-Flow15 Y-digit scheme (Table 2, Fileni et al., 2026).
#'
#' Priority rules applied (highest priority overwrites lower):
#' \enumerate{
#'   \item Code 8 — relative spike + spike (combined, highest priority)
#'   \item Code 9 — dropout + truncated low (combined)
#'   \item Code 1 — negative value
#'   \item Code 2 — relative spike
#'   \item Code 3 — spike
#'   \item Code 4 — dropout
#'   \item Code 6/7 — truncated low / high
#'   \item Code 5 — fluctuation (lowest priority; recurrent and lower severity)
#' }
#'
#' All parameters prefixed with a check name are forwarded to the
#' corresponding check function. See individual `qc_*()` function
#' documentation for details.
#'
#' @param value Numeric vector of flow values, ordered by time.
#' @param allow_negative Logical. If `TRUE`, negative values are not flagged
#'   (appropriate for ultrasonic gauges or tidal reaches). Default `FALSE`.
#' @param relative_spike_ratio Numeric. Forwarded to `qc_relative_spike()`.
#' @param min_baseline Numeric. Forwarded to `qc_relative_spike()`.
#' @param min_spike_change_flow,min_spike_ratio,spike_return_window,upward_spikes
#'   Forwarded to `qc_spike()`.
#' @param spike_steady_window Integer. The `steady_window` of `qc_spike()`.
#' @param drop_ratio,min_flow_for_drop,drop_return_window Forwarded to `qc_drop()`.
#' @param fluctuation_window Integer. Forwarded to `qc_fluctuation()`.
#' @param fluctuation_min_reversals Integer. Forwarded to `qc_fluctuation()`.
#' @param fluctuation_min_swing Numeric. Forwarded to `qc_fluctuation()`.
#' @param truncation_min_run Integer. Forwarded to truncation checks.
#' @param truncation_low_quantile Numeric. Forwarded to `qc_truncation_low()`.
#' @param truncation_high_quantile Numeric. Forwarded to `qc_truncation_high()`.
#'
#' @return Integer vector of Y-digit codes (0–9), one per observation.
#' @noRd
apply_y_digit <- function(value,
                          allow_negative            = FALSE,
                          relative_spike_ratio      = 10,
                          min_baseline              = 0.1,
                          min_spike_change_flow     = 0.05,
                          min_spike_ratio           = 0.5,
                          spike_return_window       = 4L,
                          spike_steady_window       = 8L,
                          upward_spikes             = TRUE,
                          drop_ratio                = 0.8,
                          min_flow_for_drop         = 0.1,
                          drop_return_window        = 192L,
                          fluctuation_window        = 8L,
                          fluctuation_min_reversals = 4L,
                          fluctuation_min_swing     = 0.05,
                          truncation_min_run        = 96L,
                          truncation_low_quantile   = 0.1,
                          truncation_high_quantile  = 0.9) {

  neg <- !allow_negative & qc_negative(value)
  rsp <- qc_relative_spike(value, relative_spike_ratio, min_baseline)
  spk <- qc_spike(value, min_spike_change_flow, min_spike_ratio, spike_return_window,
                  steady_window = spike_steady_window, upward_spikes = upward_spikes)
  drp <- qc_drop(value, drop_ratio, min_flow_for_drop, drop_return_window)
  flu <- qc_fluctuation(value, fluctuation_window, fluctuation_min_reversals,
                        fluctuation_min_swing)
  trl <- qc_truncation_low(value, truncation_min_run, truncation_low_quantile)
  trh <- qc_truncation_high(value, truncation_min_run, truncation_high_quantile)

  # Combined codes
  code8 <- rsp & spk           # a ten-fold rise AND a return
  code9 <- drp & trl          # dropout AND truncated low

  # Assign in ascending priority order; later assignments overwrite earlier
  y           <- integer(length(value))
  y[flu]      <- 5L
  y[trh]      <- 7L
  y[trl]      <- 6L
  y[drp]      <- 4L
  y[spk]      <- 3L
  y[rsp]      <- 2L
  y[neg]      <- 1L
  y[code9]    <- 9L
  y[code8]    <- 8L
  y
}


#' Map UK-Flow15 Y-digit codes to framework qc_flag values
#'
#' Converts the Y-digit anomaly codes produced by `apply_y_digit()` into
#' the integer QC flag used in the Silver schema:
#'
#' \describe{
#'   \item{1 — Good}{Y = 0 (no anomaly detected)}
#'   \item{3 — Suspect}{Y = 2, 3, 4, 5, 6, 7, 9}
#'   \item{4 — Rejected}{Y = 1, 8}
#' }
#'
#' Estimated (flag 2) is not assigned by the automated checks; it is
#' reserved for manually corrected or gap-filled values added downstream.
#'
#' @param y Integer vector of Y-digit codes (0–9).
#' @return Integer vector of qc_flag values (1, 3, or 4).
#' @noRd
y_to_qc_flag <- function(y) {
  flag <- integer(length(y))
  flag[y == 0L]              <- 1L  # Good
  flag[y %in% c(2L:7L, 9L)] <- 3L  # Suspect
  flag[y %in% c(1L, 8L)]    <- 4L  # Rejected
  flag
}


# -- Off-grid timestamp resolution --------------------------------------------

#' Which series each row belongs to
#'
#' Rows are checked one series at a time. A series is a site and `dataset_id`
#' without its received date. Where the table holds more than one known `period`,
#' each is a series of its own; a missing or `"unknown"` period is not one.
#'
#' @param dt A `data.table` with `site_id`, and optionally `dataset_id` and
#'   `period`.
#' @return Character vector, one key per row.
#' @noRd
.qc_series <- function(dt) {
  key <- as.character(dt[["site_id"]])
  if ("dataset_id" %in% names(dt))
    key <- paste(key, .series_key(dt[["dataset_id"]]), sep = "|")
  if ("period" %in% names(dt)) {
    known <- setdiff(unique(dt[["period"]]), c(NA_character_, "unknown"))
    if (length(known) > 1L) key <- paste(key, dt[["period"]], sep = "|")
  }
  key
}


#' Seconds between the readings of one series
#'
#' From the `period` label where there is one, else the median spacing. 900 where
#' neither says.
#'
#' @param timestamp POSIXct, in time order.
#' @param period Character or `NULL`: the series' `period` column.
#' @return One number.
#' @noRd
.step_secs <- function(timestamp, period = NULL) {
  known <- setdiff(unique(period), c(NA_character_, "unknown"))
  if (length(known) == 1L) {
    if (known == "daily")  return(86400)
    if (known == "hourly") return(3600)
    if (grepl("^[0-9.]+min$", known)) return(60 * as.numeric(sub("min$", "", known)))
  }
  secs <- stats::median(as.numeric(diff(timestamp), units = "secs"), na.rm = TRUE)
  if (is.na(secs) || secs <= 0) 900 else secs
}


# The limits that go with a series' step: 15 minutes, an hour or a day. They were set on
# real records, and DATA_CHECKS.md has the results. `Inf` turns a check off.
.QC_LIMITS <- list(
  `15min` = list(spike_return_window = 4L, spike_steady_window = 8L, upward_spikes = TRUE,
                 relative_spike_ratio = 10, drop_return_window = 192L, fluctuation_min_swing = 0.05,
                 truncation_min_run = 96L, max_rise_per_step = 1, max_fall_per_step = 1,
                 flatline_min_run = 96L, coarse_min_run = 96L, shift_window = 24L),
  hourly = list(spike_return_window = 1L, spike_steady_window = 8L, upward_spikes = TRUE,
                relative_spike_ratio = 10, drop_return_window = 48L, fluctuation_min_swing = 0.2,
                truncation_min_run = 48L, max_rise_per_step = 2, max_fall_per_step = 2,
                flatline_min_run = 48L, coarse_min_run = 48L, shift_window = 24L),
  daily = list(spike_return_window = 1L, spike_steady_window = 5L, upward_spikes = FALSE,
               relative_spike_ratio = Inf, drop_return_window = 2L, fluctuation_min_swing = Inf,
               truncation_min_run = 10L, max_rise_per_step = 5, max_fall_per_step = 5,
               flatline_min_run = 10L, coarse_min_run = 100L, shift_window = 10L)
)


#' The limits for a series' step
#'
#' A step under 45 minutes takes the 15-minute limits, one under 12 hours the hourly
#' ones, and any longer the daily ones.
#'
#' @param step_secs Seconds between readings, from `.step_secs()`.
#' @param given Named list of limits the caller set, which win; `NULL` where not set.
#' @return Named list of limits.
#' @noRd
.qc_limits <- function(step_secs, given = list()) {
  limits <- .QC_LIMITS[[if (step_secs < 2700) 1L else if (step_secs < 43200) 2L else 3L]]
  given  <- Filter(Negate(is.null), given)
  # A run length of the caller's own is used for every record.
  given$coarse_min_run <- given$flatline_min_run
  limits[names(given)] <- given
  limits
}


#' Run a check with the missing steps put in
#'
#' The checks compare neighbouring readings, so a series with steps missing would
#' have readings months apart compared as if 15 minutes apart. Each gap is filled
#' with `NA` first, up to 96 of them, which is longer than any window the checks
#' use by default. The codes come back for the readings given.
#'
#' @param timestamp POSIXct, in time order.
#' @param value Numeric, the readings.
#' @param step_secs Seconds between readings, from `.step_secs()`.
#' @param check Function of the readings that returns one code for each.
#' @return Integer codes, one for each reading; `NA` where the reading is missing.
#' @noRd
.check_across_gaps <- function(timestamp, value, step_secs, check) {
  secs  <- as.numeric(diff(timestamp), units = "secs")
  extra <- pmin(pmax(round(secs / step_secs) - 1, 0), 96)
  extra[is.na(extra)] <- 0
  at    <- cumsum(c(1, 1 + extra))
  full  <- rep(NA_real_, at[length(at)])
  full[at] <- value
  code  <- check(full)[at]
  code[is.na(value)] <- NA_integer_
  code
}


#' Carry over the supplier's own doubts
#'
#' The EA Hydrology API marks readings Good, Estimated, Suspect, Unchecked or
#' Missing. Estimated and Suspect lower the flag; they never raise it. No other
#' word changes anything.
#'
#' @param qc_flag Integer flags from the checks.
#' @param supplier_flag Character, as received.
#' @return Integer flags.
#' @noRd
.with_supplier_flag <- function(qc_flag, supplier_flag) {
  theirs <- match(tolower(trimws(as.character(supplier_flag))), c("estimated", "suspect")) + 1L
  lower  <- which(theirs > qc_flag)
  qc_flag[lower] <- theirs[lower]
  qc_flag
}


#' Snap or drop off-grid timestamps in a 15-min data.table
#'
#' Resolves timestamps that fall outside the expected 15-min grid
#' (\code{:00 / :15 / :30 / :45}) by comparing each off-grid row against the
#' on-grid readings already present for the same site:
#'
#' \itemize{
#'   \item If the nearest 15-min slot is already occupied by an on-grid reading
#'     for the same site, the off-grid row is \strong{dropped} (redundant copy).
#'   \item Otherwise the timestamp is \strong{snapped} to the nearest slot and
#'     the row is retained with \code{.snapped = TRUE}. If several off-grid rows
#'     compete for the same empty slot, only the nearest is retained and the
#'     others are dropped.
#' }
#'
#' A \code{warning()} is emitted for each class of action taken (drops and
#' snaps reported separately). The function is called automatically inside
#' [promote_to_silver()], but can also be used standalone when cleaning data
#' before ad-hoc analysis.
#'
#' @details
#' The algorithm works on \emph{slots}: the slot index of a timestamp is its
#' Unix time divided by 900 seconds, so every 15-minute boundary has a unique
#' integer index and the comparison does not depend on time zone or on string
#' formatting. For each off-grid row the nearest slot is found by rounding to
#' the closest multiple of 900 seconds, and the slot is looked up (per
#' \code{site_id}, and per series where there is a \code{dataset_id})
#' in the set of slots already held by on-grid rows.
#'
#' Dropping rather than snapping when the slot is taken is deliberate: an
#' off-grid reading next to a genuine on-grid reading is almost always a
#' duplicate transmission or clock-drift copy, and keeping both would create
#' two values for one timestamp. When the slot is empty there is no better
#' record, so the reading is moved onto the grid and \code{.snapped} is set so
#' that [promote_to_silver()] can downgrade it to \emph{Estimated}.
#'
#' A timestamp is on the grid only if it is an exact multiple of 15 minutes, so a
#' reading at \code{00:15:30} is off-grid even though its minute is 15. A row
#' with a missing (\code{NA}) timestamp is left as it is: it is never snapped.
#' The input is not modified and Bronze files are never touched; the original
#' timestamp of a snapped row exists only in the data passed in. Use the
#' warnings (which give the number dropped and snapped) to see how much was
#' adjusted.
#'
#' Rows that are already on the grid, and rows exempted by the \code{period}
#' rule below, are returned unchanged. If two \emph{different} off-grid rows of
#' a site round to the same empty slot, only the one nearest the slot (the
#' earlier, on a tie) is snapped and the other is dropped as redundant, so
#' snapping never creates two rows for one site and timestamp.
#'
#' Only 15-minute data is touched. If \code{dt} has a \code{period} column
#' (as Bronze data does), rows whose \code{period} is non-missing and not
#' \code{"15min"} are left exactly as they are, so hourly, daily, or
#' irregular (e.g. tipping-bucket) series are never snapped or dropped. Without
#' a \code{period} column every row is treated as 15-minute data.
#'
#' @param dt A \code{data.table} with at least columns \code{site_id}
#'   (character) and \code{timestamp} (POSIXct, UTC), and optionally
#'   \code{period}. The input is not modified.
#' @return A new \code{data.table} with a \code{.snapped} logical column
#'   appended (\code{TRUE} for rows whose timestamp was adjusted).
#'
#' @export
#'
#' @examples
#' dt <- data.table::data.table(
#'   site_id   = "A",
#'   timestamp = as.POSIXct(c("2022-01-01 00:01", "2022-01-01 00:15"), tz = "UTC"),
#'   value     = c(1.5, 2.0)
#' )
#' snap_offgrid_timestamps(dt)
snap_offgrid_timestamps <- function(dt) {
  # Work on a copy: the `:=` calls below would otherwise modify the caller's
  # table by reference, which is surprising for a standalone helper
  dt            <- data.table::copy(dt)
  step_secs     <- 15L * 60L

  # -- Find off-grid rows ---------------------------------------------------
  # The grid is judged on the stored instant (seconds since the epoch, which is
  # UTC), not on whatever time zone the POSIXct happens to display in. A row is
  # on the grid only if it is an exact multiple of 15 minutes: seconds count,
  # so 00:15:30 is off-grid. A missing timestamp is neither on nor off the grid
  # and is left exactly as it is (it is not snapped to an NA slot).
  secs          <- as.numeric(dt[["timestamp"]])
  phase         <- secs %% step_secs
  off_grid_mask <- !is.na(secs) & pmin(phase, step_secs - phase) > 1e-6

  # Only 15-min data is resolved; other (or unknown-irregular) periods are exempt
  if ("period" %in% names(dt)) {
    off_grid_mask <- off_grid_mask & (is.na(dt[["period"]]) | dt[["period"]] == "15min")
  }

  # Nothing to resolve: still add the flag column so the output schema is the
  # same whether or not any row needed adjusting
  if (!any(off_grid_mask)) {
    dt[, .snapped := FALSE]
    return(dt[])
  }

  # Two series at one site (say two WISKI traces) each keep their own slots
  dt[, .snap_group := .qc_series(dt)]

  on_grid  <- dt[!off_grid_mask]
  off_grid <- dt[off_grid_mask]

  # -- Nearest 15-min boundary for each off-grid row --------------------------
  off_grid[, snap_ts := as.POSIXct(
    round(as.numeric(timestamp) / step_secs) * step_secs,
    origin = "1970-01-01", tz = "UTC"
  )]

  # -- Is the target slot already taken? --------------------------------------
  # Key: site and series + slot index (Unix seconds / 900).
  # Dividing seconds by 900 before as.integer() keeps the value inside 32-bit
  # integer range well past 2038 (raw epoch seconds would overflow).
  occupied      <- on_grid[, paste(.snap_group,
                                   as.integer(as.numeric(timestamp) / 900),
                                   sep = "|")]
  off_grid[, .snap_key := paste(.snap_group,
                                as.integer(as.numeric(snap_ts) / 900),
                                sep = "|")]
  off_grid[, .covered  := .snap_key %in% occupied]

  # Two different off-grid rows can round onto the same EMPTY slot (for example
  # 00:13 and 00:14 both go to 00:15). Keeping both would put two values at one
  # timestamp, so keep only the one nearest the slot (the earlier on a tie) and
  # treat the others as redundant, exactly like rows whose slot is occupied.
  off_grid[, .dist := abs(as.numeric(timestamp) - as.numeric(snap_ts))]
  data.table::setorder(off_grid, .snap_key, .dist, timestamp)
  off_grid[, .rank    := seq_len(.N), by = .snap_key]
  off_grid[, .covered := .covered | .rank > 1L]

  n_dropped <- sum(off_grid$.covered)
  n_snapped <- sum(!off_grid$.covered)

  # -- Drop redundant rows, move the rest onto the grid -----------------------
  # Covered rows are simply not carried forward (that is the "drop"); only the
  # uncovered rows are kept, with their timestamp replaced by the snapped one
  to_snap <- off_grid[!(.covered)]
  to_snap[, timestamp  := snap_ts]
  to_snap[, c("snap_ts", ".snap_key", ".covered", ".dist", ".rank") := NULL]
  to_snap[, .snapped   := TRUE]

  # `.snapped` lets promote_to_silver() downgrade adjusted rows to Estimated
  on_grid[, .snapped := FALSE]
  on_grid[, .snap_group := NULL]
  to_snap[, .snap_group := NULL]

  # Report each action separately so a user can see how much data was touched
  if (n_dropped > 0L)
    warning(
      sprintf(
        "%d off-grid timestamp(s) dropped (target slot already occupied, or a nearer row kept).",
        n_dropped
      ),
      call. = FALSE
    )
  if (n_snapped > 0L)
    warning(
      sprintf(
        "%d off-grid timestamp(s) snapped to nearest 15-min slot; flagged Estimated.",
        n_snapped
      ),
      call. = FALSE
    )

  # Order is not restored here; callers sort by site and timestamp as needed
  data.table::rbindlist(list(on_grid, to_snap))
}


# -- Silver file path ---------------------------------------------------------

#' Build the Silver Parquet file path for a dataset
#'
#' Constructs the Silver file path following the framework folder structure:
#' `silver/<category>/<data_type>/<YYYY>/<dataset_id>.parquet`
#'
#' The Silver tier drops the supplier code level present in Bronze, as
#' promoted data is normalised to a common schema regardless of origin.
#'
#' @details
#' By default the `<YYYY>` folder is taken from the date at the end of
#' `dataset_id`, which is the date the data was \emph{received}. Silver, like
#' Bronze (see [bronze_path()]), is filed by \emph{observation} year, so
#' [promote_to_silver()] always passes `year` explicitly and writes one file per
#' dataset and calendar year; date-range reads that narrow by year folder (such
#' as [read_silver()] with `start`/`end`) rely on that. The received-year
#' default exists only for backwards compatibility and for callers that file a
#' whole dataset under one folder. Silver files written by older versions used
#' the received year and should be re-promoted. The function only builds a
#' path; it creates no directories.
#'
#' @param output_dir Character. Root store directory.
#' @param category Character. Data category, e.g. `"hydrometric"`.
#' @param data_type Character. Framework data type code, e.g. `"Q"`.
#' @param dataset_id Character. Bronze dataset ID. Unless `year` is given, the
#'   year is parsed from the trailing eight-digit date component.
#' @param year Character or integer or `NULL`. Year folder to use. `NULL`
#'   (default) takes it from `dataset_id` (the received year); pass the
#'   observation year to file by when the data was observed.
#'
#' @return Character. Full file path including filename.
#'
#' @export
#'
#' @examples
#' silver_path("data/hydrometric", "hydrometric", "Q", "EA_39001_Q_20260115")
#' silver_path("data/hydrometric", "hydrometric", "Q", "EA_39001_Q_20260115",
#'             year = 2020)
silver_path <- function(output_dir, category, data_type, dataset_id,
                        year = NULL) {
  # Default: dataset_id ends in "_YYYYMMDD"; characters 8 to 5 from the end are
  # the (received) year. An explicit `year` overrides it.
  if (is.null(year)) {
    year <- substr(dataset_id, nchar(dataset_id) - 7L, nchar(dataset_id) - 4L)
  }
  file.path(output_dir, "silver", category, data_type, as.character(year),
            paste0(dataset_id, ".parquet"))
}


# -- Main promotion function --------------------------------------------------

#' Promote a Bronze flow dataset to Silver tier with QC flags
#'
#' Reads a Bronze Parquet file (or accepts a `data.table` directly), applies
#' the traditional quality-control checks from the UK-Flow15 framework
#' (Fileni et al., 2026), and writes a Silver Parquet file. The output
#' extends the Bronze schema with four QC columns: `qc_flag`, `qc_value`,
#' `qc_y_code`, and `qc_flagged_at`.
#'
#' QC checks are applied independently per `site_id`. The series for each
#' gauge is sorted by `timestamp` before checks are run.
#'
#' @details
#' The steps run in a fixed order, and the order matters:
#' 1. Read the input (a Parquet path or a `data.table`; a table is copied so
#'    the caller's object is never modified).
#' 2. Validate that the Bronze columns are present and that there is one data
#'    type.
#' 3. De-duplicate each series on `timestamp`, keeping the row received last, so
#'    the QC checks never see two values for one instant. A series is the
#'    `dataset_id` without its received date, at one `period`, so two WISKI traces
#'    at a site, or its daily and 15-minute readings, are checked separately and
#'    both are kept.
#' 4. Resolve off-grid 15-minute timestamps with [snap_offgrid_timestamps()];
#'    snapped rows are later downgraded from Good to Estimated.
#' 5. Sort by site, series and time and run the QC checks for the data type on
#'    each series (see the sections below).
#'    Where steps are missing, readings either side of the gap are not compared.
#' 6. Lower the flag of a reading its supplier marked Estimated or Suspect
#'    (`use_supplier_flag`).
#' 7. Derive `qc_value` (the accepted value, `NA` where Rejected) and stamp
#'    `qc_flagged_at`.
#' 8. Optionally estimate missing timesteps per site, summed over its series
#'    (`annotate_gaps`).
#' 9. Optionally write Silver files with [silver_path()]: one file per
#'    `dataset_id` and observation year (UTC), named after that dataset, so
#'    input covering several datasets or years is split accordingly. Existing
#'    files of the same name are replaced.
#'
#' Only the **traditional QC checks** (Y-digit of the UK-Flow15 three-digit
#' code) are implemented here. The consistency checks against NRFA daily /
#' AMAX / POT data (X-digit) and the high-flow hydrological plausibility
#' checks (Z-digit) require external reference datasets and are not applied
#' automatically; they can be added to the output manually via the
#' `qc_x_code` and `qc_z_code` columns after this step.
#'
#' @section QC flag definitions:
#' \describe{
#'   \item{1 — Good}{No anomaly detected.}
#'   \item{2 — Estimated}{Assigned to records whose timestamp was off the
#'     15-min grid and snapped to the nearest slot. Also used for manually
#'     corrected or gap-filled values.}
#'   \item{3 — Suspect}{Anomaly detected but value may still be physically
#'     plausible. Y-digit codes 2–7 and 9.}
#'   \item{4 — Rejected}{Value is almost certainly erroneous. Y-digit codes
#'     1 (negative) or 8 (ten-fold rise + spike).}
#' }
#'
#' A missing reading (`NA`) has no flag and no anomaly code: it was not checked, so
#' it is not Good.
#'
#' A flag of Estimated or Suspect with an anomaly code of 0 comes from the
#' supplier, as `supplier_flag` shows, or from a snapped timestamp.
#'
#' @section Where the limits come from:
#' The default limits for flat runs, datum shifts, fluctuations and daily rain were
#' set in December 2026 on 30 level, 30 flow and 8 rain gauges picked at random from
#' the EA Hydrology API, for the water years starting 2021 (a drought) and 2023 (a
#' wet one). Those for spikes and for the level's rate of change were set the same
#' month on 40 more level and 40 more flow gauges, for the water years starting 2019
#' and 2023. Those for flow dropouts were set on both samples, and those for rain
#' depths and gauge resets on known cloudburst days. `DATA_CHECKS.md` in the
#' repository has the results, and what the checks miss.
#'
#' @section Limits for each step:
#' Some flow and level limits go with the step of the series, 15 minutes, an hour or a
#' day. Their arguments are `NULL` by default, which takes the limit below; a value of
#' your own is used at every step.
#'
#' | Argument | 15-minute | Hourly | Daily |
#' |---|---|---|---|
#' | `spike_return_window` | 4 | 1 | 1 |
#' | `upward_spikes` | `TRUE` | `TRUE` | `FALSE` |
#' | `relative_spike_ratio` | 10 | 10 | off |
#' | `drop_return_window` | 192 | 48 | 2 |
#' | `fluctuation_min_swing` | 0.05 | 0.2 | off |
#' | `truncation_min_run`, `flatline_min_run` | 96 | 48 | 10 |
#' | `max_rise_per_step`, `max_fall_per_step` | 1 | 2 | 5 |
#' | `shift_window` | 24 | 24 | 10 |
#'
#' A step under 45 minutes takes the 15-minute limits, one under 12 hours the hourly
#' ones, and any longer the daily ones. The hourly and daily limits were set in December
#' 2026 on the same gauges' 15-minute records, sampled or averaged, and the daily ones
#' tried on the EA's own daily series. Daily data hide most faults that last under a day,
#' so check 15-minute data where there are any.
#'
#' @section What a flag does:
#' The checks flag readings; they do not hold up work. An anomaly never stops
#' the promotion or raises a warning, however many there are. No reading is
#' removed for its flag, and `value` always keeps the reading as received.
#'
#' A flag has two later effects. A Rejected reading has `NA` in `qc_value`; a
#' Suspect one keeps its value there. And [read_silver()] returns only Good
#' readings by default: `min_quality = 3L` adds the Estimated and Suspect ones,
#' and `min_quality = NULL` returns every row, with the readings as received in
#' `raw_value`.
#'
#' A spike alone marks a reading Suspect. Only a flow that rises ten-fold and is
#' also a spike (code 8) is Rejected.
#'
#' @param bronze_data Character path to a Bronze Parquet file, or a
#'   `data.table` conforming to the Bronze schema.
#' @param output_dir Character. Root store directory. Silver file is written
#'   to `silver/<category>/<data_type>/<year>/<dataset_id>.parquet`.
#' @param category Character. Data category for the output path, e.g.
#'   `"hydrometric"`. Default `"hydrometric"`.
#' @param spike_return_window Integer. Readings within which a flow or level must be
#'   back where it started to be a spike. `NULL` (default) goes by the step: 4 for
#'   15-minute data, 1 for hourly and daily.
#' @param upward_spikes Logical. `FALSE` marks downward spikes only. `NULL` (default)
#'   goes by the step: `FALSE` for daily data, where a short flood looks like a spike.
#' @param allow_negative Logical. If `TRUE`, negative flow values are not
#'   flagged as Rejected. Set it for ultrasonic and tidal gauges: a tide turns the
#'   flow round, and without this every such reading is Rejected. Default `FALSE`.
#' @param relative_spike_ratio Numeric. A flow that rises to this many times the one
#'   before is a relative spike. `NULL` (default) goes by the step: 10, and off for daily.
#' @param min_baseline Numeric (m3/s). Minimum preceding value required for
#'   the relative spike check to fire. Default 0.1.
#' @param min_spike_change_flow Numeric (m3/s). A flow must jump by more than this,
#'   up or down, to be a spike. Default 0.05.
#' @param min_spike_ratio Numeric. A flow must also jump by more than this fraction
#'   of the flow before it. Default 0.5.
#' @param drop_ratio Numeric (0–1). A flow must fall by at least this fraction in
#'   one step to be a dropout. Default 0.8.
#' @param min_flow_for_drop Numeric (m3/s). The flow before a dropout must be more
#'   than this. Default 0.1.
#' @param drop_return_window Integer. Readings within which the flow must come back,
#'   suddenly, to be a dropout. All the low readings are flagged. `NULL` (default) is 48
#'   hours of readings: 192, 48 or 2.
#' @param fluctuation_window Integer. Rolling window size (timesteps) for
#'   fluctuation detection. Default 8 (two hours).
#' @param fluctuation_min_reversals Integer. Minimum direction reversals in
#'   the window to flag fluctuation. Default 4.
#' @param fluctuation_min_swing Numeric. Smallest change that counts towards a
#'   fluctuation, as a fraction of the flow. `NULL` (default) goes by the step: 0.05 for
#'   15-minute data, 0.2 for hourly, and off for daily.
#' @param truncation_min_run Integer. Minimum consecutive identical values
#'   to flag a truncation. Zero is never flagged. `NULL` (default) goes by the step: 96
#'   (24 hours) for 15-minute data, 48 (two days) for hourly, 10 for daily.
#' @param truncation_low_quantile Numeric (0–1). Quantile ceiling for
#'   low-flow truncation. Default 0.1.
#' @param truncation_high_quantile Numeric (0–1). Quantile floor for
#'   high-flow truncation. Default 0.9.
#' @param min_datum,max_credible Numeric. Credible stage range for the level
#'   range check. Defaults `-Inf` and `Inf` (no limit).
#' @param min_spike_change_m Numeric (m). A level must jump by more than this, up or
#'   down, to be a spike. Default 0.1.
#' @param max_rise_per_step,max_fall_per_step Numeric. Maximum credible rise
#'   and fall per timestep for the level rate-of-change check. `NULL` (default) goes by
#'   the step: 1, 2 or 3.
#' @param flatline_min_run Integer. Minimum run length of identical level
#'   values to flag as a flatline. `NULL` (default) goes by the step, as for
#'   `truncation_min_run`, but takes 100 days in a steady daily record read to the
#'   nearest centimetre.
#' @param shift_window Integer. Readings the datum-shift check looks at on each side
#'   of a step. `NULL` (default) goes by the step: 24, 24 or 10.
#' @param shift_threshold Numeric. Smallest single step (same units as the stage) to
#'   flag as a datum shift. Default 0.1.
#' @param shift_max_range Numeric. How far the level may range on each side of the
#'   step, as a fraction of it. Default 0.5.
#' @param max_intensity_15min Numeric. Credible maximum rainfall intensity
#'   (mm per 15 minutes). Default 60, just over the UK record. Not applied to hourly or daily rain.
#' @param max_daily_mm Numeric. Credible maximum 24-hour rainfall total (mm).
#'   Default 350, just over the UK record.
#' @param steps_per_day Integer or `NULL`. Timesteps per 24 hours, for the daily
#'   rainfall limit. `NULL` (default) works it out from the series: 96 for 15-minute
#'   rain, 1 for daily.
#' @param min_reset_mm Numeric (mm per 15 minutes). Smallest rainfall the
#'   gauge-reset check flags. Default 25. Not applied to hourly or daily rain.
#' @param reset_window Integer. Readings on each side that must hold almost no rain
#'   for a deep one to be a gauge reset. Default 2 (half an hour).
#' @param reset_max_beside Numeric (0–1). The most rain each of those may hold, as a
#'   fraction of the deep one. Default 0.1.
#' @param use_supplier_flag Logical. If `TRUE` (default), a reading whose
#'   `supplier_flag` is `"Suspect"` or `"Estimated"` gets at least that flag. Set
#'   `FALSE` to go by the checks alone.
#' @param write_output Logical. If `TRUE` (default), write Silver Parquet to
#'   disk. Set `FALSE` to return the result without writing.
#' @param dedup Logical. If `TRUE` (default), readings of one series that share a
#'   timestamp are reduced to one before QC: the one received last, or the last
#'   row where they were received together. A warning is issued if any
#'   duplicates are found. Set `FALSE` to skip this, for example when the caller
#'   has already done it.
#' @param annotate_gaps Logical. If `TRUE` (default), the number of missing
#'   timesteps per site is estimated from the median observed interval and
#'   attached as a named integer vector via `attr(result, "gap_counts")`. A
#'   warning is issued if any site has gaps. Set `FALSE` to skip annotation.
#'
#' @return A `data.table` conforming to the Silver schema, invisibly when
#'   `write_output = TRUE`. When `annotate_gaps = TRUE`, the result carries an
#'   attribute `"gap_counts"`: a named integer vector of missing-timestep
#'   counts keyed by `site_id`.
#'
#'
#' @export
#'
#' @examples
#' \dontrun{
#' # Promote a single Bronze file
#' promote_to_silver(
#'   bronze_data = "data/hydrometric/bronze/hydrometric/EA/Q/2024/EA_39001_Q_20240101.parquet",
#'   output_dir  = "data/hydrometric"
#' )
#'
#' # From a data.table (e.g. after run_backfill())
#' silver_dt <- promote_to_silver(
#'   bronze_data  = bronze_dt,
#'   output_dir   = "data/hydrometric",
#'   write_output = FALSE
#' )
#'
#' # Allow negative values for a tidal gauge
#' promote_to_silver(
#'   bronze_data    = "data/hydrometric/bronze/.../EA_TG001_Q_20240101.parquet",
#'   output_dir     = "data/hydrometric",
#'   allow_negative = TRUE
#' )
#' }
promote_to_silver <- function(bronze_data,
                              output_dir,
                              category                  = "hydrometric",
                              # --- Flow and level parameters ---
                              spike_return_window       = NULL,
                              upward_spikes             = NULL,
                              # --- Flow (Q) parameters ---
                              allow_negative            = FALSE,
                              relative_spike_ratio      = NULL,
                              min_baseline              = 0.1,
                              min_spike_change_flow     = 0.05,
                              min_spike_ratio           = 0.5,
                              drop_ratio                = 0.8,
                              min_flow_for_drop         = 0.1,
                              drop_return_window        = NULL,
                              fluctuation_window        = 8L,
                              fluctuation_min_reversals = 4L,
                              fluctuation_min_swing     = NULL,
                              truncation_min_run        = NULL,
                              truncation_low_quantile   = 0.1,
                              truncation_high_quantile  = 0.9,
                              # --- Stage / Level (H) parameters ---
                              min_datum                 = -Inf,
                              max_credible              =  Inf,
                              min_spike_change_m        = 0.1,
                              max_rise_per_step         = NULL,
                              max_fall_per_step         = NULL,
                              flatline_min_run          = NULL,
                              shift_window              = NULL,
                              shift_threshold           = 0.1,
                              shift_max_range           = 0.5,
                              # --- Rainfall (P) parameters ---
                              max_intensity_15min       = 60,
                              max_daily_mm              = 350,
                              steps_per_day             = NULL,
                              min_reset_mm              = 25,
                              reset_window              = 2L,
                              reset_max_beside          = 0.1,
                              # --- Pipeline options ---
                              use_supplier_flag         = TRUE,
                              write_output              = TRUE,
                              dedup                     = TRUE,
                              annotate_gaps             = TRUE) {

  # -- Trial warning -----------------------------------------------------------
  warning(
    "promote_to_silver() is a skeleton implementation for development purposes ",
    "only. Thresholds and check logic have not been validated against ",
    "operational data and will change. Do not apply to production datasets.",
    call. = FALSE
  )

  # -- Read input --------------------------------------------------------------
  # A path is read from disk; a data.table is copied so the by-reference `:=`
  # calls below never modify the caller's object
  if (is.character(bronze_data)) {
    if (!file.exists(bronze_data)) {
      stop(sprintf("Bronze file not found: %s", bronze_data))
    }
    dt <- data.table::as.data.table(.read_parquet(bronze_data))
  } else if (data.table::is.data.table(bronze_data)) {
    dt <- data.table::copy(bronze_data)
  } else {
    stop("`bronze_data` must be a file path (character) or a data.table.")
  }

  # -- Validate Bronze schema --------------------------------------------------
  required <- c("timestamp", "value", "supplier_flag",
                "dataset_id", "site_id", "data_type")
  missing  <- setdiff(required, names(dt))
  if (length(missing) > 0L) {
    stop(sprintf("Bronze data is missing column(s): %s.",
                 paste(missing, collapse = ", ")))
  }

  if (nrow(dt) == 0L) stop("`bronze_data` has no rows to promote.", call. = FALSE)

  # One data type decides which checks run, so two cannot share a call
  types <- unique(dt$data_type)
  if (length(types) > 1L) {
    stop(sprintf("`bronze_data` holds several data types (%s). Promote them one at a time.",
                 paste(types, collapse = ", ")), call. = FALSE)
  }

  # -- Deduplication -----------------------------------------------------------
  # Done before QC (spike/flat-line checks assume one value per timestamp), and
  # within a series only: two series at one site share timestamps by design.
  # order() is stable, so after sorting on the received date fromLast = TRUE
  # keeps the latest receipt, or the last row of one receipt.
  dt[, .series := .qc_series(dt)]
  if (dedup) {
    n_before <- nrow(dt)
    dt       <- dt[order(.received_date(dt$dataset_id), na.last = FALSE)]
    dt       <- unique(dt, by = c(".series", "timestamp"), fromLast = TRUE)
    n_dup    <- n_before - nrow(dt)
    if (n_dup > 0L) {
      warning(
        sprintf("%d duplicate row(s) (same series and timestamp) removed before QC.",
                n_dup),
        call. = FALSE
      )
    }
  }

  # -- Resolve off-grid timestamps ---------------------------------------------
  dt <- snap_offgrid_timestamps(dt)

  # -- Apply QC per series (dispatch by data_type) ------------------------------
  # Limits the caller set; the rest come from each series' step
  given <- list(spike_return_window = spike_return_window,
                upward_spikes = upward_spikes,
                relative_spike_ratio = relative_spike_ratio,
                drop_return_window = drop_return_window,
                fluctuation_min_swing = fluctuation_min_swing,
                truncation_min_run = truncation_min_run,
                max_rise_per_step = max_rise_per_step,
                max_fall_per_step = max_fall_per_step,
                flatline_min_run = flatline_min_run,
                shift_window = shift_window)
  data.table::setorder(dt, site_id, .series, timestamp)

  # One timestamp for the whole run, so every row of a promotion shares the
  # same qc_flagged_at.
  flagged_at     <- as.POSIXct(Sys.time(), tz = "UTC")
  data_type_used <- dt$data_type[[1L]]
  if (!"period" %in% names(dt)) dt[, .period := NA_character_] else dt[, .period := period]

  if (data_type_used == "Q") {
    dt[, qc_y_code := {
      step   <- .step_secs(timestamp, .period)
      limits <- .qc_limits(step, given)
      .check_across_gaps(timestamp, value, step, function(v) {
        apply_y_digit(
          v,
          allow_negative            = allow_negative,
          relative_spike_ratio      = limits$relative_spike_ratio,
          min_baseline              = min_baseline,
          min_spike_change_flow     = min_spike_change_flow,
          min_spike_ratio           = min_spike_ratio,
          spike_return_window       = limits$spike_return_window,
          spike_steady_window       = limits$spike_steady_window,
          upward_spikes             = limits$upward_spikes,
          drop_ratio                = drop_ratio,
          min_flow_for_drop         = min_flow_for_drop,
          drop_return_window        = limits$drop_return_window,
          fluctuation_window        = fluctuation_window,
          fluctuation_min_reversals = fluctuation_min_reversals,
          fluctuation_min_swing     = limits$fluctuation_min_swing,
          truncation_min_run        = limits$truncation_min_run,
          truncation_low_quantile   = truncation_low_quantile,
          truncation_high_quantile  = truncation_high_quantile
        )
      })
    }, by = .series]
    dt[, qc_flag := y_to_qc_flag(qc_y_code)]
    code_col <- "qc_y_code"

  } else if (data_type_used == "H") {
    dt[, qc_h_code := {
      step   <- .step_secs(timestamp, .period)
      limits <- .qc_limits(step, given)
      .check_across_gaps(timestamp, value, step, function(v) {
        apply_h_code(
          v,
          min_datum           = min_datum,
          max_credible        = max_credible,
          min_spike_change_m  = min_spike_change_m,
          spike_return_window = limits$spike_return_window,
          spike_steady_window = limits$spike_steady_window,
          upward_spikes       = limits$upward_spikes,
          max_rise_per_step   = limits$max_rise_per_step,
          max_fall_per_step   = limits$max_fall_per_step,
          flatline_min_run    = limits$flatline_min_run,
          coarse_min_run      = limits$coarse_min_run,
          shift_window        = limits$shift_window,
          shift_threshold     = shift_threshold,
          shift_max_range     = shift_max_range
        )
      })
    }, by = .series]
    dt[, qc_flag := h_to_qc_flag(qc_h_code)]
    code_col <- "qc_h_code"

  } else if (data_type_used == "P") {
    dt[, qc_p_code := {
      step <- .step_secs(timestamp, .period)
      .check_across_gaps(timestamp, value, step, function(v) {
        apply_p_code(
          v,
          step_secs           = step,
          max_intensity_15min = max_intensity_15min,
          max_daily_mm        = max_daily_mm,
          steps_per_day       = steps_per_day,
          min_reset_mm        = min_reset_mm,
          reset_window        = reset_window,
          reset_max_beside    = reset_max_beside
        )
      })
    }, by = .series]
    dt[, qc_flag := p_to_qc_flag(qc_p_code)]
    code_col <- "qc_p_code"

  } else {
    warning(
      sprintf(
        "No QC checks defined for data_type '%s'; all values assigned Good (flag 1).",
        data_type_used
      ),
      call. = FALSE
    )
    dt[, qc_flag := 1L]
    code_col <- NULL
  }

  # A missing reading was never checked, so it has no flag: it is not Good
  dt[is.na(value), qc_flag := NA_integer_]
  if (use_supplier_flag) dt[, qc_flag := .with_supplier_flag(qc_flag, supplier_flag)]
  dt[, .period := NULL]

  # Snapped rows inherit at least Estimated quality unless QC found a worse problem
  # (only flag 1 is raised to 2; Suspect/Rejected rows keep their worse flag).
  # The helper column is removed so it never reaches the Silver schema.
  dt[.snapped == TRUE & qc_flag == 1L, qc_flag := 2L]
  dt[, .snapped := NULL]

  # qc_value is the accepted reading: the observed value unless Rejected (4)
  dt[, qc_value      := data.table::fifelse(qc_flag < 4L, value, NA_real_)]
  dt[, qc_flagged_at := flagged_at]

  # Reorder to Silver schema column order (code column is data_type-specific).
  # setcolorder() with a partial vector moves those columns to the front and
  # leaves any extra input columns (e.g. period) after them
  base_cols  <- c("timestamp", "value", "supplier_flag", "dataset_id",
                  "site_id", "data_type", "qc_flag", "qc_value", "qc_flagged_at")
  col_order  <- if (!is.null(code_col))
    append(base_cols, code_col, after = match("qc_value", base_cols))
  else
    base_cols
  data.table::setcolorder(dt, intersect(col_order, names(dt)))

  # -- Gap annotation ----------------------------------------------------------
  # Estimate, per site (summed over its series), how many timesteps are missing between the
  # first and last observation, using the median observed interval as the expected step.
  # This is an estimate (a series with a changing step will mislead it); the
  # counts are attached as an attribute rather than written to the file.
  if (annotate_gaps) {
    series_gaps <- function(ts) {
      ts <- sort(ts)
      if (length(ts) < 2L) return(0L)
      diffs   <- as.numeric(diff(ts), units = "secs")
      int_sec <- as.integer(stats::median(diffs, na.rm = TRUE))
      if (is.na(int_sec) || int_sec <= 0L) return(0L)
      expected_n <- as.integer(round(
        as.numeric(difftime(max(ts), min(ts), units = "secs")) / int_sec
      )) + 1L
      max(0L, expected_n - length(ts))
    }
    per_series <- dt[, .(gaps = series_gaps(timestamp)), by = .(site_id, .series)]
    per_site   <- per_series[, .(gaps = sum(gaps)), by = site_id]
    gap_vec    <- stats::setNames(per_site$gaps, per_site$site_id)

    if (any(gap_vec > 0L)) {
      warning(
        sprintf("Gaps detected in %d site(s); see attr(result, \"gap_counts\").",
                sum(gap_vec > 0L)),
        call. = FALSE
      )
    }
  }
  dt[, .series := NULL]
  if (annotate_gaps) data.table::setattr(dt, "gap_counts", gap_vec)

  # -- Write Silver Parquet ----------------------------------------------------
  # Returned invisibly when written so a script does not print the full table
  if (write_output) {
    # One file per dataset and observation year, mirroring Bronze, so a
    # date-range read can pick folders by year. Each dataset_id is written under
    # its own name (input covering several datasets is no longer folded into the
    # first one). Silver is derived data, so re-promoting replaces the file.
    # Rows without a timestamp have no year and cannot be filed.
    yrs   <- format(dt$timestamp, "%Y", tz = "UTC")
    n_na  <- sum(is.na(yrs))
    if (n_na > 0L) {
      warning(sprintf("%d row(s) with missing timestamp not written to Silver.", n_na),
              call. = FALSE)
    }
    keys <- paste(dt$dataset_id, yrs, sep = "|")
    for (k in unique(keys[!is.na(yrs)])) {
      idx      <- which(keys == k)
      out_path <- silver_path(output_dir, category, dt$data_type[[idx[1L]]],
                              dt$dataset_id[[idx[1L]]], year = yrs[idx[1L]])
      .write_parquet_atomic(dt[idx], out_path)
      message(sprintf("  Silver file written: %s", out_path))
    }
    invisible(dt)
  } else {
    dt
  }
}
