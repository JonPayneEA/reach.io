# ============================================================
# Tests: Silver Tier QC Promotion
# ============================================================

library(data.table)

# ---- qc_negative ------------------------------------------------------------

test_that("qc_negative flags values below zero", {
  expect_equal(qc_negative(c(-1, 0, 1)), c(TRUE, FALSE, FALSE))
})

test_that("qc_negative does not flag zero", {
  expect_false(qc_negative(0))
})

test_that("qc_negative returns FALSE for NA", {
  expect_false(qc_negative(NA_real_))
})

# ---- Limits for each step ---------------------------------------------------

promoted <- function(value, step, type, ...) {
  start <- as.POSIXct("2020-01-01 09:00", tz = "UTC")
  dt <- data.table(timestamp = start + step * (seq_along(value) - 1), value = value,
                   supplier_flag = "Good", dataset_id = "EA_T_X_20260101", site_id = "T",
                   data_type = type)
  out <- suppressWarnings(promote_to_silver(dt, tempdir(), write_output = FALSE, ...))
  out[[if (type == "Q") "qc_y_code" else "qc_h_code"]]
}
at_code <- function(code, k) which(code == k)

test_that("daily floods and ordinary daily changes are not marked", {
  # A flood of one day, 25 times the flow before
  flow <- replace(rep(c(1, 1.01), 30), 30, 25)
  expect_true(all(promoted(flow, 86400, "Q") == 0L))
  # At 15 minutes that is a ten-fold rise and a spike
  expect_identical(promoted(flow, 900, "Q")[30], 8L)
  # Swings of 10% from day to day. The first reading has no change before it to judge
  expect_true(all(promoted(rep(c(1, 1.1), 30), 86400, "Q") == 0L))
  expect_true(all(promoted(rep(c(1, 1.1), 30), 900, "Q")[-1] == 5L))
  # A level up by half a metre for a day
  expect_true(all(promoted(replace(rep(c(1, 1.01), 30), 30, 1.5), 86400, "H") == 0L))
})

test_that("daily faults are still marked", {
  level <- replace(rep(c(1, 1.01), 30), 30, 0.5)
  expect_identical(at_code(promoted(level, 86400, "H"), 2L), 30L)
  # Dropouts of two days are found, and of three are not
  flow <- rep(c(5, 5.1), 30)
  expect_identical(at_code(promoted(replace(flow, 30:31, 0), 86400, "Q"), 4L), 30:31)
  expect_length(at_code(promoted(replace(flow, 30:32, 0), 86400, "Q"), 4L), 0)
  # Ten days on one value, and nine
  level <- 1 + seq_len(60) / 1000
  expect_identical(at_code(promoted(replace(level, 21:30, 1.02), 86400, "H"), 4L), 20:30)
  expect_length(at_code(promoted(replace(level, 22:29, 1.021), 86400, "H"), 4L), 0)
  # The level moves by 0.2 m and stays there: marked for ten days
  expect_identical(at_code(promoted(level + 0.2 * (seq_len(60) > 30), 86400, "H"), 5L), 31:40)
})

test_that("a flood that rises 4 m in a day is not marked, and a jump of 6 m is", {
  level <- 1 + seq_len(60) / 1000
  expect_true(all(promoted(replace(level, 30, 5), 86400, "H") == 0L))
  # There and back
  expect_identical(at_code(promoted(replace(level, 30, 7), 86400, "H"), 3L), 30:31)
})

test_that("a steady daily record read to the centimetre is not called stuck", {
  # Twenty days on each of 57.08, 57.09, 57.10 and 57.11 m
  steady <- rep(57.08 + 0:3 / 100, each = 20)
  expect_true(all(promoted(steady, 86400, "H") == 0L))
  # The same with a millimetre reading in it is not a centimetre record
  expect_length(at_code(promoted(c(steady, 57.113), 86400, "H"), 4L), 80)
  # Nor does it excuse a hundred days, or a sensor stuck over 2 cm from the levels beside it
  long <- c(steady, rep(57.12, 100), steady)
  expect_identical(at_code(promoted(long, 86400, "H"), 4L), 81:180)
  away <- c(steady, rep(57.2, 20), rev(steady))
  expect_identical(at_code(promoted(away, 86400, "H"), 4L), 81:100)
  # A run length of the caller's own is used for every record
  expect_length(at_code(promoted(steady, 86400, "H", flatline_min_run = 20), 4L), 80)
  # Hourly records keep the one limit
  expect_length(at_code(promoted(rep(57.08 + 0:3 / 100, each = 48), 3600, "H"), 4L), 192)
})

test_that("hourly data take the hourly limits", {
  flow <- rep(c(5, 5.1), 100)
  # Back at the next reading is a spike, and two readings later is not
  expect_identical(at_code(promoted(replace(flow, 50, 10), 3600, "Q"), 3L), 50L)
  expect_length(at_code(promoted(replace(flow, 50:51, 10), 3600, "Q"), 3L), 0)
  # 48 hours of no flow, and 49
  expect_identical(at_code(promoted(replace(flow, 50:97, 0), 3600, "Q"), 4L), 50:97)
  expect_length(at_code(promoted(replace(flow, 50:98, 0), 3600, "Q"), 4L), 0)
  # A rise of 1.5 m in an hour that stays
  level <- c(rep(c(1, 1.01), 5), rep(c(2.5, 2.51), 5))
  expect_length(at_code(promoted(level, 3600, "H"), 3L), 0)
  expect_identical(at_code(promoted(level, 900, "H"), 3L), 11L)
})

test_that("a limit the caller gives is used at any step", {
  flood <- replace(rep(c(1, 1.01), 30), 30, 25)
  expect_identical(promoted(flood, 86400, "Q", relative_spike_ratio = 10)[30], 2L)
  expect_identical(promoted(flood, 86400, "Q", upward_spikes = TRUE)[30], 3L)
  level <- c(rep(c(1, 1.01), 5), rep(c(2.5, 2.51), 5))
  expect_identical(at_code(promoted(level, 3600, "H", max_rise_per_step = 1), 3L), 11L)
})

test_that("each series takes the limits for its own step", {
  # Daily and 15-minute readings of one gauge in one call, with the same values
  flood <- replace(rep(c(1, 1.01), 30), 30, 25)
  start <- as.POSIXct("2020-01-01 09:00", tz = "UTC")
  one <- function(step, period) {
    data.table(timestamp = start + step * (0:59), value = flood, supplier_flag = "Good",
               dataset_id = "EA_T_Q_20260101", site_id = "T", data_type = "Q", period = period)
  }
  both <- rbind(one(900, "15min"), one(86400, "daily"))
  out <- suppressWarnings(promote_to_silver(both, tempdir(), write_output = FALSE))
  expect_identical(out[period == "15min" & value == 25]$qc_y_code, 8L)
  expect_true(all(out[period == "daily"]$qc_y_code == 0L))
})

test_that("the step chooses the limits, and 15-minute ones are the checks' own", {
  expect_identical(.qc_limits(900), .QC_LIMITS$`15min`)
  expect_identical(.qc_limits(1800), .QC_LIMITS$`15min`)
  expect_identical(.qc_limits(3600), .QC_LIMITS$hourly)
  expect_identical(.qc_limits(86400), .QC_LIMITS$daily)
  for (f in list(apply_y_digit, apply_h_code)) {
    same <- intersect(names(formals(f)), names(.QC_LIMITS$`15min`))
    expect_identical(lapply(as.list(formals(f))[same], eval), .QC_LIMITS$`15min`[same])
  }
})

# ---- qc_relative_spike ------------------------------------------------------

test_that("qc_relative_spike flags a ten-fold increase", {
  v    <- c(1, 11)
  flag <- qc_relative_spike(v, relative_spike_ratio = 10, min_baseline = 0.1)
  expect_equal(flag, c(FALSE, TRUE))
})

test_that("qc_relative_spike treats a ten-fold rise alike at any size", {
  # Each rise is exactly 10 times the flow before; 3.3 - 0.3 rounds to under 3
  expect_true(qc_relative_spike(c(0.3, 3.3))[2L])
  expect_true(qc_relative_spike(c(0.7, 7.7))[2L])
  # 9.9 times is not enough
  expect_false(qc_relative_spike(c(1, 10.9))[2L])
})

test_that("qc_relative_spike does not flag a moderate increase", {
  v    <- c(1, 5)
  flag <- qc_relative_spike(v, relative_spike_ratio = 10, min_baseline = 0.1)
  expect_equal(flag, c(FALSE, FALSE))
})

test_that("qc_relative_spike suppresses check below min_baseline", {
  # Preceding value is below the baseline — check should not fire
  v    <- c(0.05, 1.0)
  flag <- qc_relative_spike(v, relative_spike_ratio = 10, min_baseline = 0.1)
  expect_equal(flag, c(FALSE, FALSE))
})

test_that("qc_relative_spike returns all FALSE for length-1 input", {
  expect_false(qc_relative_spike(42))
})

# ---- qc_spike ---------------------------------------------------------------

test_that("qc_spike flags a jump up or down that comes back", {
  base <- rep(1, 20)
  expect_equal(which(qc_spike(c(base, 1.5, base), 0.1)), 21L)
  expect_equal(which(qc_spike(c(base, 0.5, base), 0.1)), 21L)    # a dropout
  expect_equal(which(qc_spike(c(base, 1.5, 1.6, base), 0.1)), 21:22)
})

test_that("qc_spike needs the jump to be over both limits", {
  level <- rep(1, 20)
  expect_false(any(qc_spike(c(level, 1.1, level), 0.1)))   # 0.1 is not over 0.1
  expect_true(qc_spike(c(level, 1.11, level), 0.1)[21L])
  # From 10, half the flow is 5: 14 and 6 are not spikes, 16 and 4 are
  flow <- function(v) which(qc_spike(c(rep(10, 20), v, rep(10, 20)), 0.05, 0.5))
  expect_length(flow(14), 0L)
  expect_length(flow(6), 0L)
  expect_equal(flow(16), 21L)
  expect_equal(flow(4), 21L)
  # From 0.02 to 0.06 trebles the flow but is a change of only 0.04
  expect_false(any(qc_spike(c(rep(0.02, 20), 0.06, rep(0.02, 20)), 0.05, 0.5)))
})

test_that("qc_spike needs the value back within the window", {
  held <- function(k) c(rep(5, 20), rep(50, k), rep(5, 20))
  expect_equal(which(qc_spike(held(4), 0.05, 0.5)), 21:24)
  expect_false(any(qc_spike(held(5), 0.05, 0.5)))
  expect_false(any(qc_spike(c(rep(5, 20), rep(50, 20)), 0.05, 0.5)))
  # A jump of 1 has to come back to within 0.25 of where it began
  expect_true(qc_spike(c(rep(1, 20), 2, rep(1.2, 20)), 0.1)[21L])
  expect_false(any(qc_spike(c(rep(1, 20), 2, rep(1.3, 20)), 0.1)))
})

test_that("qc_spike leaves a flood peak, a pumped level and a tide alone", {
  # Up 0.3 m in one step, then falling by a fifth of what is left each step
  flood <- c(rep(0.2, 20), 0.2 + 0.3 * 0.8^(0:30))
  expect_false(any(qc_spike(flood, 0.1)))
  # A pump takes 0.2 m off in one step; the level comes back 0.05 m a step
  pump <- rep(c(0.8, 0.6, 0.65, 0.7, 0.75), 20)
  expect_false(any(qc_spike(pump, 0.1)))
  # A 12.4 hour tide of 5 m range changes by up to 0.32 m a step
  tide <- 2.5 * sin(2 * pi * (0:400) * 0.25 / 12.4)
  expect_gt(max(diff(tide)), 0.3)
  expect_false(any(qc_spike(tide, 0.1)))
})

test_that("qc_spike copes with short, constant and missing readings", {
  expect_false(any(qc_spike(rep(10, 20), 0.1)))
  expect_equal(qc_spike(10, 0.1), FALSE)
  expect_equal(qc_spike(c(1, 5), 0.1), c(FALSE, FALSE))
  expect_false(any(qc_spike(rep(NA_real_, 10), 0.1)))
  # A missing reading inside the spike is not flagged
  v <- c(rep(5, 10), 50, NA, 49, rep(5, 10))
  expect_equal(which(qc_spike(v, 0.05, 0.5)), c(11L, 13L))
  # One reading before the jump is too few to call steady
  expect_false(any(qc_spike(c(1, 5, rep(1, 10)), 0.1)))
})

# ---- qc_drop ----------------------------------------------------------------

test_that("qc_drop marks every reading of a dropout, on a small stream too", {
  # 20 readings at 0.4 m3/s, 21 at zero, then 0.4 again
  v <- c(rep(0.4, 20), rep(0, 21), rep(0.4, 20))
  expect_equal(which(qc_drop(v)), 21:41)
  # One reading part of the way back does not hide it, and is not marked
  v <- c(rep(1, 20), rep(0, 30), 0.4, rep(1, 20))
  expect_equal(which(qc_drop(v)), 21:50)
  # A missing reading inside the dropout stays missing
  v <- c(rep(1, 20), 0, NA, 0, rep(1, 20))
  expect_equal(which(qc_drop(v)), c(21L, 23L))
})

test_that("qc_drop marks a fall of exactly 80%, and no less", {
  dip <- function(x) c(rep(1, 10), rep(x, 6), rep(1, 10))
  expect_equal(which(qc_drop(dip(0.2))), 11:16)
  expect_false(any(qc_drop(dip(0.21))))
  # The flow before must be over 0.1 m3/s
  expect_false(any(qc_drop(0.1 * dip(0))))
  expect_equal(which(qc_drop(0.11 * dip(0))), 11:16)
})

test_that("qc_drop needs the flow back, suddenly, within 48 hours", {
  hold <- function(n) c(rep(1, 20), rep(0, n), rep(1, 20))
  # With 192 low readings, the flow is back 192 readings after the first of them
  expect_equal(sum(qc_drop(hold(192))), 192L)
  expect_false(any(qc_drop(hold(193))))
  expect_equal(sum(qc_drop(hold(193), drop_return_window = 193L)), 193L)
  # A sluice shuts and opens: the flow climbs back over an hour
  expect_false(any(qc_drop(c(rep(1, 20), rep(0.01, 20), 0.25, 0.3, 0.4, 0.6, 0.8, rep(1, 20)))))
  # It never comes back
  expect_false(any(qc_drop(c(rep(1, 20), rep(0, 20)))))
})

test_that("qc_drop leaves out tides and the return from a bad spike", {
  # The flow turns negative within a day of the fall, so it is a tide
  tide <- c(rep(50, 20), 1, 1, rep(50, 40), -5, rep(50, 20))
  expect_false(any(qc_drop(tide)))
  expect_equal(which(qc_drop(abs(tide)))[1:2], 21:22)
  # Good readings between two bad spikes: the usual flow is 1, not 40
  expect_false(any(qc_drop(c(rep(1, 20), 40, rep(1, 10), 46, rep(1, 20)))))
})

test_that("qc_drop returns all FALSE for length-1 input", {
  expect_false(qc_drop(10))
})

# ---- qc_fluctuation ---------------------------------------------------------

test_that("qc_fluctuation flags rapid alternating series", {
  # Perfectly alternating series: 1, 5, 1, 5, ... triggers fluctuation
  v    <- rep(c(1, 5), 10)
  flag <- qc_fluctuation(v, fluctuation_window = 8L, fluctuation_min_reversals = 4L)
  expect_true(any(flag))
})

test_that("qc_fluctuation does not flag a monotone series", {
  v    <- seq(1, 20)
  flag <- qc_fluctuation(v)
  expect_true(all(!flag))
})

test_that("qc_fluctuation returns all FALSE for short series", {
  v    <- c(1, 2, 1)
  flag <- qc_fluctuation(v, fluctuation_window = 8L, fluctuation_min_reversals = 4L)
  expect_true(all(!flag))
})

# ---- qc_truncation_low ------------------------------------------------------

test_that("qc_truncation_low flags long runs at low flow", {
  # 10 identical low-flow values at the 5th percentile of the series
  v    <- c(rep(0.1, 10), seq(1, 90))
  flag <- qc_truncation_low(v, truncation_min_run = 4L,
                            truncation_low_quantile = 0.1)
  expect_true(any(flag[1:10]))
})

test_that("qc_truncation_low does not flag short runs", {
  v    <- c(0.1, 0.1, 0.1, seq(1, 97))
  flag <- qc_truncation_low(v, truncation_min_run = 4L,
                            truncation_low_quantile = 0.1)
  expect_true(all(!flag[1:3]))
})

test_that("qc_truncation_low does not flag identical values at mid range", {
  v    <- c(seq(1, 40), rep(50, 10), seq(60, 99))
  flag <- qc_truncation_low(v, truncation_min_run = 4L,
                            truncation_low_quantile = 0.1)
  expect_true(all(!flag[41:50]))
})

# ---- qc_truncation_high -----------------------------------------------------

test_that("qc_truncation_high flags long runs at high flow", {
  v    <- c(seq(1, 90), rep(100, 10))
  flag <- qc_truncation_high(v, truncation_min_run = 4L,
                             truncation_high_quantile = 0.9)
  expect_true(any(flag[91:100]))
})

test_that("qc_truncation_high does not flag short runs", {
  v    <- c(seq(1, 97), 100, 100, 100)
  flag <- qc_truncation_high(v, truncation_min_run = 4L,
                             truncation_high_quantile = 0.9)
  expect_true(all(!flag[98:100]))
})

# ---- apply_y_digit ----------------------------------------------------------

test_that("apply_y_digit returns 0 for a clean series", {
  v <- seq(1, 10, by = 0.5)
  y <- apply_y_digit(v)
  expect_true(all(y == 0L))
})

test_that("apply_y_digit assigns code 1 for negative values when allow_negative = FALSE", {
  v <- c(0.5, -1, 0.5)
  y <- apply_y_digit(v, allow_negative = FALSE)
  expect_equal(y[2L], 1L)
})

test_that("a fall to a negative flow is a negative flow, and still Rejected", {
  y <- apply_y_digit(c(5, -1, 5), allow_negative = FALSE)
  expect_equal(y[2L], 1L)
  expect_equal(y_to_qc_flag(y[2L]), 4L)
})

test_that("a long dropout on one value is code 9, and Suspect", {
  # 100 readings at 0.01 m3/s is a dropout and a flat run in the lowest tenth
  set.seed(1)
  v <- c(1 + runif(900, 0, 0.1), rep(0.01, 100), 1 + runif(100, 0, 0.1))
  y <- apply_y_digit(v)
  expect_true(all(y[901:1000] == 9L))
  expect_equal(unique(y_to_qc_flag(y[901:1000])), 3L)
})

test_that("apply_y_digit leaves an allowed negative flow alone", {
  # The tide turned: not a dropout, however far the flow fell
  y <- apply_y_digit(c(5, -1, 5), allow_negative = TRUE)
  expect_equal(y[2L], 0L)
})

test_that("apply_y_digit does not flag negative values when allow_negative = TRUE", {
  v <- c(5, -1, 5)
  y <- apply_y_digit(v, allow_negative = TRUE)
  expect_false(y[2L] == 1L)
})

test_that("apply_y_digit assigns code 8 when a ten-fold rise is also a spike", {
  v <- c(rep(2, 50), 500, rep(2, 49))
  y <- apply_y_digit(v, relative_spike_ratio = 10, min_baseline = 0.1)
  expect_equal(y[51L], 8L)
})

test_that("apply_y_digit returns integer vector", {
  y <- apply_y_digit(c(1, 2, 3))
  expect_type(y, "integer")
})

test_that("apply_y_digit output length matches input", {
  v <- runif(200)
  y <- apply_y_digit(v)
  expect_equal(length(y), 200L)
})

# ---- y_to_qc_flag -----------------------------------------------------------

test_that("y_to_qc_flag maps 0 to Good (1)", {
  expect_equal(y_to_qc_flag(0L), 1L)
})

test_that("y_to_qc_flag maps suspect codes to 3", {
  expect_true(all(y_to_qc_flag(2L:7L) == 3L))
})

test_that("y_to_qc_flag maps rejected codes to 4", {
  expect_true(all(y_to_qc_flag(c(1L, 8L)) == 4L))
})

test_that("y_to_qc_flag never returns 2 (Estimated is manual-only)", {
  all_y <- 0L:9L
  expect_true(all(y_to_qc_flag(all_y) != 2L))
})

# ---- silver_path ------------------------------------------------------------

test_that("silver_path builds correct path", {
  p <- silver_path("data/hydro", "hydrometric", "Q", "EA_39001_Q_20260115")
  expect_equal(p,
               "data/hydro/silver/hydrometric/Q/2026/EA_39001_Q_20260115.parquet")
})

# ---- promote_to_silver ------------------------------------------------------

# Helper: minimal Bronze data.table for two sites
make_bronze_dt <- function() {
  data.table::data.table(
    # seq(<Date>, by = "15 min") is rejected by R ("invalid string for 'by'"), so
    # build the 15-minute steps as POSIXct doubles (also what arrow writes correctly)
    timestamp     = rep(as.POSIXct("2022-01-01", tz = "UTC") + (0:99) * 900, 2),
    value         = c(runif(100, 1, 10), runif(100, 1, 10)),
    supplier_flag = NA_character_,
    dataset_id    = rep(c("EA_39001_Q_20220101",
                          "EA_39002_Q_20220101"), each = 100L),
    site_id       = rep(c("39001", "39002"), each = 100L),
    data_type     = "Q"
  )
}

test_that("promote_to_silver adds all required Silver columns", {
  dt  <- make_bronze_dt()
  out <- promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
  expect_true(all(c("qc_flag", "qc_value", "qc_y_code",
                    "qc_flagged_at") %in% names(out)))
})

test_that("promote_to_silver qc_flag is never NA", {
  dt  <- make_bronze_dt()
  out <- promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
  expect_false(anyNA(out$qc_flag))
})

test_that("promote_to_silver qc_value equals value where qc_flag is Good (1)", {
  dt  <- make_bronze_dt()
  out <- promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
  good <- out[qc_flag == 1L]
  expect_equal(good$qc_value, good$value)
})

test_that("promote_to_silver qc_value is NA where qc_flag is Rejected (4)", {
  dt  <- make_bronze_dt()
  out <- promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
  rejected <- out[qc_flag == 4L]
  if (nrow(rejected) > 0L) expect_true(all(is.na(rejected$qc_value)))
})

test_that("promote_to_silver flags negative flow as Rejected when allow_negative = FALSE", {
  dt          <- make_bronze_dt()
  dt$value[5] <- -1.0
  out <- promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE,
                           allow_negative = FALSE)
  expect_equal(out$qc_flag[5L], 4L)
})

test_that("promote_to_silver accepts negative flow when allow_negative = TRUE", {
  dt          <- make_bronze_dt()
  dt$value[5] <- -1.0
  out <- promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE,
                           allow_negative = TRUE)
  expect_false(out$qc_flag[5L] == 4L)
})

test_that("promote_to_silver errors on missing Bronze columns", {
  dt <- data.table::data.table(timestamp = Sys.time(), value = 1)
  # promote_to_silver() always warns that it is a skeleton before it errors
  expect_error(suppressWarnings(promote_to_silver(dt, tempdir(), write_output = FALSE)),
               "missing column")
})

test_that("promote_to_silver errors on non-existent file path", {
  expect_error(
    suppressWarnings(promote_to_silver("does/not/exist.parquet", tempdir())),
    "Bronze file not found"
  )
})

test_that("promote_to_silver errors on invalid bronze_data type", {
  expect_error(suppressWarnings(promote_to_silver(42L, tempdir())),
               "file path.*data.table")
})

test_that("promote_to_silver writes Parquet when write_output = TRUE", {
  tmp <- tempfile()
  dir.create(tmp)
  dt  <- make_bronze_dt()
  promote_to_silver(dt, output_dir = tmp, write_output = TRUE)
  silver_files <- list.files(tmp, pattern = "\\.parquet$", recursive = TRUE)
  expect_true(length(silver_files) > 0L)
})

test_that("promote_to_silver returns data.table invisibly when writing", {
  tmp <- tempfile()
  dir.create(tmp)
  dt  <- make_bronze_dt()
  out <- promote_to_silver(dt, output_dir = tmp, write_output = TRUE)
  expect_true(data.table::is.data.table(out))
})

test_that("a spike is flagged without stopping the promotion or losing a reading", {
  # 50 steady readings, one spike, 50 more: 5 to 90 m3/s is both kinds of flow spike
  # (18 times, and it falls straight back), so Rejected. Level and rain are Suspect.
  cases <- list(Q = list(usual = 5, spike = 90, flag = 4L),
                H = list(usual = 1, spike = 3,  flag = 3L),
                P = list(usual = 0, spike = 30, flag = 3L))
  at <- as.POSIXct("2024-01-01", tz = "UTC") + 900 * (0:100)
  for (type in names(cases)) {
    k <- cases[[type]]
    v <- c(rep(k$usual, 50), k$spike, rep(k$usual, 50))
    dt <- data.table::data.table(timestamp = at, value = v, supplier_flag = NA_character_,
                                 dataset_id = paste0("EA_1_", type, "_20240201"),
                                 site_id = "1", data_type = type)
    warned <- capture_warnings({
      out <- promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
    })
    expect_match(warned, "skeleton implementation", info = type)   # given on every call
    expect_length(warned, 1L)
    expect_equal(out$value, v, info = type)               # every reading, as received
    expect_equal(out$qc_flag[51L], k$flag, info = type)
    expect_equal(out$qc_value[51L], if (k$flag == 4L) NA_real_ else k$spike, info = type)
  }
})

test_that("promote_to_silver applies checks independently per site_id", {
  # A spike in site 39001 should not affect site 39002
  # so 39002 gets the same codes with and without it
  promote <- function(dt) {
    suppressWarnings(
      promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
    )
  }
  dt     <- make_bronze_dt()
  spiked <- data.table::copy(dt)
  spiked$value[50] <- 999  # spike in site 39001 only
  before <- promote(dt)
  after  <- promote(spiked)
  expect_equal(after[site_id == "39002", qc_y_code],
               before[site_id == "39002", qc_y_code])
  expect_gt(after[site_id == "39001", qc_flag][50L], 1L)
})

# ---- deduplication ----------------------------------------------------------

test_that("promote_to_silver removes duplicate (site_id, timestamp) rows", {
  dt       <- make_bronze_dt()
  dt_duped <- rbind(dt, dt[1:10])
  expect_warning(
    out <- promote_to_silver(dt_duped, output_dir = tempdir(),
                             write_output = FALSE, dedup = TRUE),
    "duplicate"
  )
  expect_equal(nrow(out), nrow(dt))
})

test_that("promote_to_silver preserves all rows when dedup = FALSE", {
  dt       <- make_bronze_dt()
  dt_duped <- rbind(dt, dt[1:5])
  out <- suppressWarnings(
    promote_to_silver(dt_duped, output_dir = tempdir(),
                      write_output = FALSE, dedup = FALSE)
  )
  expect_equal(nrow(out), nrow(dt_duped))
})

# ---- gap annotation ---------------------------------------------------------

test_that("promote_to_silver attaches gap_counts attribute when annotate_gaps = TRUE", {
  dt  <- make_bronze_dt()
  out <- suppressWarnings(
    promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE,
                      annotate_gaps = TRUE)
  )
  gc <- attr(out, "gap_counts")
  expect_false(is.null(gc))
  expect_true(is.integer(gc))
  expect_named(gc)
})

test_that("gap_counts has one entry per site_id", {
  dt  <- make_bronze_dt()
  out <- suppressWarnings(
    promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE,
                      annotate_gaps = TRUE)
  )
  expect_setequal(names(attr(out, "gap_counts")), dt[, unique(site_id)])
})

test_that("promote_to_silver does not attach gap_counts when annotate_gaps = FALSE", {
  dt  <- make_bronze_dt()
  out <- suppressWarnings(
    promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE,
                      annotate_gaps = FALSE)
  )
  expect_null(attr(out, "gap_counts"))
})


# ---- Off-grid timestamp resolution ------------------------------------------

test_that("snap_offgrid_timestamps returns dt unchanged when all timestamps are on-grid", {
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = seq(as.POSIXct("2022-01-01 00:00", tz = "UTC"),
                    by = "15 min", length.out = 8L),
    value     = 1:8
  )
  out <- snap_offgrid_timestamps(data.table::copy(dt))
  expect_equal(nrow(out), 8L)
  expect_true(all(!out$.snapped))
})

test_that("snap_offgrid_timestamps drops off-grid row when on-grid slot is occupied", {
  ts_base <- as.POSIXct("2022-01-01 00:00", tz = "UTC")
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = ts_base + c(0L, 60L, 900L),   # :00, :01, :15
    value     = c(1.0, 1.1, 2.0)
  )
  out <- suppressWarnings(snap_offgrid_timestamps(data.table::copy(dt)))
  expect_equal(nrow(out), 2L)
  expect_equal(sort(out$timestamp), ts_base + c(0L, 900L))
  expect_true(all(!out$.snapped))
})

test_that("snap_offgrid_timestamps snaps off-grid row when target slot is empty", {
  ts_base <- as.POSIXct("2022-01-01 00:00", tz = "UTC")
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = ts_base + c(60L, 900L),   # :01, :15 — no :00
    value     = c(1.0, 2.0)
  )
  out <- suppressWarnings(snap_offgrid_timestamps(data.table::copy(dt)))
  expect_equal(nrow(out), 2L)
  expect_equal(nrow(out[.snapped == TRUE]), 1L)
  expect_equal(out[.snapped == TRUE, timestamp], ts_base)   # snapped :01 → :00
})

test_that("snap_offgrid_timestamps handles the mixed case: 00, 01, 15, 30, 43, 45", {
  ts_base <- as.POSIXct("2022-01-01 00:00", tz = "UTC")
  # :01 snaps to :00 (occupied) → dropped; :43 snaps to :45 (occupied) → dropped
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = ts_base + c(0L, 60L, 900L, 1800L, 2580L, 2700L),
    value     = seq_len(6L) * 1.0
  )
  out <- suppressWarnings(snap_offgrid_timestamps(data.table::copy(dt)))
  expect_equal(nrow(out), 4L)
  expect_true(all(!out$.snapped))
  expect_equal(sort(out$timestamp), ts_base + c(0L, 900L, 1800L, 2700L))
})

test_that("promote_to_silver sets qc_flag = 2 for a snapped off-grid timestamp", {
  ts_base <- as.POSIXct("2022-01-01 00:00", tz = "UTC")
  # :01 snaps to :00 (empty) and should emerge with qc_flag = 2
  dt <- data.table::data.table(
    timestamp     = ts_base + c(60L, 900L, 1800L, 2700L),
    value         = c(1.5, 1.6, 1.7, 1.8),
    supplier_flag = NA_character_,
    dataset_id    = "EA_39001_Q_20220101",
    site_id       = "39001",
    data_type     = "Q"
  )
  out <- suppressWarnings(
    promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE,
                      annotate_gaps = FALSE)
  )
  snapped_row <- out[timestamp == ts_base]
  expect_equal(nrow(snapped_row), 1L)
  expect_equal(snapped_row$qc_flag, 2L)
})

test_that("promote_to_silver drops off-grid row when on-grid slot is occupied", {
  n       <- 100L
  ts_base <- as.POSIXct("2022-01-01 00:00", tz = "UTC")
  on_grid <- seq(ts_base, by = "15 min", length.out = n)
  dt <- data.table::data.table(
    timestamp     = sort(c(on_grid, ts_base + 60L)),   # inject :01 off-grid
    value         = runif(n + 1L),
    supplier_flag = NA_character_,
    dataset_id    = "EA_39001_Q_20220101",
    site_id       = "39001",
    data_type     = "Q"
  )
  out <- suppressWarnings(
    promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE,
                      annotate_gaps = FALSE)
  )
  expect_equal(nrow(out), n)
})


# ---- Stage / Level (H) QC checks --------------------------------------------

# Helper: 200-row Bronze data.table for stage data
make_h_bronze_dt <- function(n = 200L) {
  data.table::data.table(
    timestamp     = seq(as.POSIXct("2022-01-01", tz = "UTC"),
                        by = "15 min", length.out = n),
    value         = runif(n, 0.5, 3.0),
    supplier_flag = NA_character_,
    dataset_id    = "EA_39001_H_20220101",
    site_id       = "39001",
    data_type     = "H"
  )
}

test_that("qc_h_range flags values outside plausible datum bounds", {
  v    <- c(-0.5, 0.0, 1.0, 5.0, 10.5)
  flag <- qc_h_range(v, min_datum = 0.0, max_credible = 10.0)
  expect_equal(flag, c(TRUE, FALSE, FALSE, FALSE, TRUE))
})

test_that("qc_h_range returns all FALSE when no bounds are set", {
  expect_true(all(!qc_h_range(c(-99, 0, 99))))
})

test_that("qc_h_range returns FALSE for NA", {
  expect_false(qc_h_range(NA_real_, min_datum = 0, max_credible = 5))
})

test_that("a level step counts as too fast over 1 m, not 0.5 m", {
  step <- function(by) qc_h_rate_of_change(c(rep(1, 10), rep(1 + by, 10)))
  expect_false(any(step(0.9)))
  expect_false(any(step(-0.9)))
  expect_equal(which(step(1.1)), 11L)
  expect_equal(which(step(-1.1)), 11L)
})

test_that("a level or flow dropout is flagged Suspect by promote_to_silver", {
  at <- as.POSIXct("2024-01-01", tz = "UTC") + 900 * (0:100)
  for (type in c("H", "Q")) {
    # 0.39 falls to 0.14 for two readings: 0.25 is over 0.1 m and over half the flow
    v  <- c(rep(0.39, 50), 0.14, 0.14, rep(0.39, 49))
    dt <- data.table::data.table(timestamp = at, value = v, supplier_flag = NA_character_,
                                 dataset_id = paste0("EA_1_", type, "_20240201"),
                                 site_id = "1", data_type = type)
    out <- suppressWarnings(
      promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
    )
    expect_equal(which(out$qc_flag == 3L), 51:52, info = type)
    code <- if (type == "H") out$qc_h_code else out$qc_y_code
    expect_equal(code[51:52], if (type == "H") c(2L, 2L) else c(3L, 3L), info = type)
  }
})

test_that("qc_h_rate_of_change flags an implausible single-step rise", {
  v    <- c(rep(1.0, 10), 3.0, rep(3.0, 10))
  flag <- qc_h_rate_of_change(v, max_rise_per_step = 1.0)
  expect_true(flag[11L])
  expect_true(all(!flag[1:10]))
})

test_that("qc_h_rate_of_change flags an implausible single-step fall", {
  v    <- c(rep(3.0, 10), 1.0, rep(1.0, 10))
  flag <- qc_h_rate_of_change(v, max_fall_per_step = 1.0)
  expect_true(flag[11L])
})

test_that("qc_h_rate_of_change does not flag gradual changes", {
  v    <- seq(1.0, 2.0, length.out = 20)
  flag <- qc_h_rate_of_change(v, max_rise_per_step = 0.5)
  expect_true(all(!flag))
})

test_that("qc_h_flatline flags runs of identical stage values", {
  v    <- c(runif(20, 0.5, 1.5), rep(1.234, 10), runif(20, 0.5, 1.5))
  flag <- qc_h_flatline(v, flatline_min_run = 4L)
  expect_true(all(flag[21:30]))
})

test_that("qc_h_flatline does not flag short runs", {
  v    <- c(1.0, 1.0, 1.0, runif(20, 0.5, 1.5))
  flag <- qc_h_flatline(v, flatline_min_run = 4L)
  expect_true(all(!flag[1:3]))
})

test_that("qc_h_stage_flow_consistency flags sustained stage-up / flow-down", {
  stage <- c(seq(1.0, 1.5, length.out = 10L),
             seq(1.5, 1.0, length.out = 10L),
             rep(1.0, 10L))
  flow  <- c(seq(5.0, 3.0, length.out = 10L),
             seq(3.0, 5.0, length.out = 10L),
             rep(5.0, 10L))
  flag  <- qc_h_stage_flow_consistency(stage, flow, consistency_window = 4L)
  # Stage and flow move in opposite directions into steps 2 to 10 and 12 to 20;
  # neither moves into step 11 or after step 20. Windows of 4 cover both runs.
  expect_equal(which(flag), c(2:10, 12:20))
})

test_that("qc_h_stage_flow_consistency errors when lengths differ", {
  expect_error(qc_h_stage_flow_consistency(1:10, 1:9), "same length")
})

test_that("qc_h_datum_shift flags a persistent step-change in stage", {
  v    <- c(rep(1.0, 50), rep(1.8, 50))
  flag <- qc_h_datum_shift(v, shift_window = 20L, shift_threshold = 0.3)
  expect_true(any(flag[51:70]))
  expect_true(all(!flag[1:30]))
})

test_that("promote_to_silver dispatches H checks for data_type = 'H'", {
  dt  <- make_h_bronze_dt()
  out <- suppressWarnings(
    promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
  )
  expect_true("qc_h_code" %in% names(out))
  expect_false("qc_y_code" %in% names(out))
  expect_false(anyNA(out$qc_flag))
})


# ---- Rainfall (P) QC checks -------------------------------------------------

# Helper: 200-row Bronze data.table for rainfall data
make_p_bronze_dt <- function(n = 200L) {
  data.table::data.table(
    timestamp     = seq(as.POSIXct("2022-01-01", tz = "UTC"),
                        by = "15 min", length.out = n),
    value         = runif(n, 0, 2),
    supplier_flag = NA_character_,
    dataset_id    = "EA_39001_P_20220101",
    site_id       = "39001",
    data_type     = "P"
  )
}

test_that("qc_p_negative flags values below zero", {
  expect_equal(qc_p_negative(c(-0.5, 0.0, 1.2)), c(TRUE, FALSE, FALSE))
})

test_that("qc_p_negative returns FALSE for NA", {
  expect_false(qc_p_negative(NA_real_))
})

test_that("qc_p_intensity flags values exceeding the cap", {
  flag <- qc_p_intensity(c(1.0, 25.0, 75.0), max_intensity_15min = 50)
  expect_equal(flag, c(FALSE, FALSE, TRUE))
})

test_that("the UK's record rain is under the default limits", {
  # 56 mm in 15 minutes at Bolton in 1964; 341.4 mm in 24 hours at Honister in 2015
  expect_equal(qc_p_intensity(c(56, 60, 60.2)), c(FALSE, FALSE, TRUE))
  expect_false(any(qc_p_daily_cap(rep(341.4 / 96, 96))))
  expect_true(all(qc_p_daily_cap(rep(351 / 96, 96))))
})

test_that("qc_p_intensity does not flag values at or below the cap", {
  expect_false(qc_p_intensity(50.0, max_intensity_15min = 50))
})

test_that("qc_p_daily_cap flags windows exceeding the 24-h total", {
  v    <- rep(4.0, 200L)   # 4 × 96 = 384 mm — exceeds 300 mm cap
  flag <- qc_p_daily_cap(v, max_daily_mm = 300, steps_per_day = 96L)
  expect_true(any(flag))
})

test_that("qc_p_daily_cap does not flag a series well below the cap", {
  v    <- rep(0.5, 200L)   # 0.5 × 96 = 48 mm/day
  flag <- qc_p_daily_cap(v, max_daily_mm = 300, steps_per_day = 96L)
  expect_true(all(!flag))
})

test_that("qc_p_dry_run flags extended zeros during wet periods", {
  v    <- c(rep(0.0, 20L), rep(0.5, 30L))
  mask <- rep(TRUE, 50L)
  flag <- qc_p_dry_run(v, wet_period_mask = mask, dry_run_min_steps = 10L)
  expect_true(all(flag[1:20]))
  expect_true(all(!flag[21:50]))
})

test_that("qc_p_dry_run does not flag zeros outside wet periods", {
  v    <- rep(0.0, 30L)
  mask <- rep(FALSE, 30L)
  expect_true(all(!qc_p_dry_run(v, wet_period_mask = mask, dry_run_min_steps = 5L)))
})

test_that("qc_p_dry_run errors when mask length differs from value", {
  expect_error(qc_p_dry_run(1:10, wet_period_mask = rep(TRUE, 5)), "same length")
})

test_that("qc_p_reset flags a large isolated spike followed by return to normal", {
  v    <- c(rep(0.2, 30L), 55.0, 0.2, rep(0.2, 30L))
  flag <- qc_p_reset(v)
  expect_true(flag[31L])
  expect_true(all(!flag[1:30]))
})

test_that("qc_p_reset works on a mostly dry series and keeps real rain", {
  # Dry gauge: 24 mm is under the 25 mm minimum, 25 mm is not
  dry <- rep(0, 50)
  expect_false(any(qc_p_reset(c(dry, 24, dry))))
  expect_equal(which(qc_p_reset(c(dry, 25, dry))), 51L)
  # A 30 mm burst that tails off over three steps is a storm, not a reset
  expect_false(any(qc_p_reset(c(dry, 4, 30, 6, 2, 1, dry))))
  # Nor is one that builds up and then stops dead
  expect_false(any(qc_p_reset(c(dry, 1.8, 8, 41.8, 0, 3.2, dry))))
})

test_that("qc_p_reset allows a tenth of the depth either side, and finds one in rain", {
  wet <- rep(2, 20)
  expect_equal(which(qc_p_reset(c(wet, 30, wet))), 21L)
  expect_equal(which(qc_p_reset(c(wet, 3, 30, wet))), 22L)
  expect_false(any(qc_p_reset(c(wet, 3.1, 30, wet))))
  # With nothing after it, there is no telling
  expect_false(any(qc_p_reset(c(wet, 30))))
  expect_false(any(qc_p_reset(c(wet, 30, NA, NA))))
})

test_that("a gauge reset is Suspect, and only a negative value is Rejected", {
  expect_equal(p_to_qc_flag(0:5), c(1L, 4L, 3L, 3L, 3L, 3L))
})

test_that("qc_p_reset does not flag all of a sustained high-rainfall block", {
  v    <- c(rep(0.2, 10L), rep(5.0, 20L), rep(0.2, 10L))
  flag <- qc_p_reset(v, min_reset_mm = 5)
  expect_false(any(flag))
})

test_that("qc_p_temporal_consistency flags rain when all neighbours show zero", {
  n    <- 50L
  v    <- c(rep(0.0, 20L), rep(2.0, 10L), rep(0.0, 20L))
  nbrs <- matrix(0.0, nrow = n, ncol = 3L)
  flag <- qc_p_temporal_consistency(v, neighbours = nbrs,
                                    isolation_threshold = 0.1,
                                    isolation_fraction  = 0.8)
  expect_true(all(flag[21:30]))
  expect_true(all(!flag[1:20]))
})

test_that("qc_p_temporal_consistency does not flag rain when neighbours also show rain", {
  n    <- 30L
  v    <- rep(2.0, n)
  nbrs <- matrix(1.5, nrow = n, ncol = 3L)
  expect_true(all(!qc_p_temporal_consistency(v, neighbours = nbrs,
                                             isolation_threshold = 0.1,
                                             isolation_fraction  = 0.8)))
})

test_that("qc_p_temporal_consistency errors when neighbour rows differ from value length", {
  expect_error(
    qc_p_temporal_consistency(1:10, neighbours = matrix(0, nrow = 5, ncol = 2)),
    "same number of rows"
  )
})

test_that("promote_to_silver dispatches P checks for data_type = 'P'", {
  dt  <- make_p_bronze_dt()
  out <- suppressWarnings(
    promote_to_silver(dt, output_dir = tempdir(), write_output = FALSE)
  )
  expect_true("qc_p_code" %in% names(out))
  expect_false("qc_y_code" %in% names(out))
  expect_false(anyNA(out$qc_flag))
})


# ---- Rating extrapolation flag — planned -------------------------------------

test_that("stage outside valid rating curve range sets extrapolated = TRUE", {
  skip("Rating extrapolation flag not yet implemented — requires operational rating curve store")
})
