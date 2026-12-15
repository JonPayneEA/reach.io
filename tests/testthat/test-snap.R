# -- Tests for snap_offgrid_timestamps() gating and purity -------------------

snap_input <- function(period = NULL) {
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = as.POSIXct(c("2022-01-01 00:00", "2022-01-01 00:01", "2022-01-01 00:15",
                             "2022-01-01 00:43"), tz = "UTC"),
    value     = 1:4
  )
  if (!is.null(period)) dt[, period := period]
  dt
}

test_that("snap_offgrid_timestamps drops redundant and snaps isolated off-grid rows", {
  expect_warning(expect_warning(out <- snap_offgrid_timestamps(snap_input())))
  expect_equal(format(out$timestamp, "%H:%M"), c("00:00", "00:15", "00:45"))
  expect_equal(out$.snapped, c(FALSE, FALSE, TRUE))
})

test_that("snap_offgrid_timestamps leaves non-15min periods alone", {
  for (p in c("hourly", "daily", "5min")) {
    out <- snap_offgrid_timestamps(snap_input(p))
    expect_equal(nrow(out), 4L)
    expect_false(any(out$.snapped))
    expect_equal(format(out$timestamp, "%H:%M"), c("00:00", "00:01", "00:15", "00:43"))
  }
})

test_that("snap_offgrid_timestamps treats 15min and NA periods as 15-minute data", {
  expect_warning(expect_warning(out <- snap_offgrid_timestamps(snap_input("15min"))))
  expect_equal(nrow(out), 3L)
  expect_warning(expect_warning(out <- snap_offgrid_timestamps(snap_input(NA_character_))))
  expect_equal(nrow(out), 3L)
})

test_that("snap_offgrid_timestamps does not modify its input", {
  dt <- snap_input()
  before <- data.table::copy(dt)
  suppressWarnings(snap_offgrid_timestamps(dt))
  expect_equal(dt, before)
  expect_false(".snapped" %in% names(dt))
})


# -- two off-grid rows competing for one empty slot ----------------------------
#
# Regression: occupancy was judged against on-grid rows only, so 00:13 and 00:14
# (both rounding to the empty 00:15 slot) were both kept at 00:15.

compete <- function(times, site = "A") {
  data.table::data.table(
    site_id   = site,
    timestamp = as.POSIXct(times, tz = "UTC"),
    value     = seq_along(times)
  )
}

test_that("only the nearest of several off-grid rows is snapped onto an empty slot", {
  dt <- compete(c("2022-01-01 00:00", "2022-01-01 00:13", "2022-01-01 00:14"))
  expect_warning(expect_warning(out <- snap_offgrid_timestamps(dt)))
  expect_equal(format(out$timestamp, "%H:%M"), c("00:00", "00:15"))
  expect_equal(out[.snapped == TRUE, value], 3L)          # the 00:14 reading (nearer)
  expect_false(anyDuplicated(out[, .(site_id, timestamp)]) > 0L)
})

test_that("on an equal distance the earlier off-grid row is kept", {
  # 00:07:30 and 00:22:30 are not competing; use symmetric rows around 00:15
  dt <- compete(c("2022-01-01 00:14", "2022-01-01 00:16"))
  # one row is snapped and the other dropped, so two warnings are issued
  expect_warning(expect_warning(out <- snap_offgrid_timestamps(dt)))
  expect_equal(nrow(out), 1L)
  expect_equal(out$value, 1L)
})

test_that("competition is judged per site", {
  dt <- data.table::rbindlist(list(
    compete(c("2022-01-01 00:00", "2022-01-01 00:14"), site = "A"),
    compete(c("2022-01-01 00:00", "2022-01-01 00:14"), site = "B")
  ))
  expect_warning(out <- snap_offgrid_timestamps(dt))
  expect_equal(nrow(out), 4L)                              # one snapped row per site
  expect_equal(out[.snapped == TRUE, site_id], c("A", "B"))
})


# -- off-grid rows like those seen in an HDE rainfall pull ----------------------
#
# A handful of readings arrive at 13:05, 13:10, 08:35 and 08:40, sometimes with
# the same value as their on-grid neighbour. They come from the source, not from
# reach.io, and the function must neither hide them nor change anything else.

hde_like <- function() {
  ts <- c("2022-03-01 13:00", "2022-03-01 13:05", "2022-03-01 13:10", "2022-03-01 13:15",
          "2022-03-01 08:30", "2022-03-01 08:35", "2022-03-01 08:40", "2022-03-01 08:45")
  data.table::data.table(
    site_id   = "A",
    timestamp = as.POSIXct(ts, tz = "UTC"),
    value     = c(0.2, 0.2, 0.4, 0.4, 0.0, 0.0, 0.2, 0.2),
    period    = "15min"
  )
}

test_that("off-grid rows next to on-grid readings are dropped and counted, not silently kept", {
  dt <- hde_like()
  expect_warning(out <- snap_offgrid_timestamps(dt), "4 off-grid timestamp\\(s\\) dropped")
  expect_equal(nrow(out), 4L)
  expect_true(all(format(out$timestamp, "%M") %in% c("00", "15", "30", "45")))
  expect_false(any(out$.snapped))
  expect_equal(sort(out$value), sort(c(0.2, 0.4, 0.0, 0.2)))
})

test_that("an off-grid row with no on-grid neighbour is snapped, flagged and reported", {
  dt <- hde_like()[c(2, 5)]                      # 13:05 and 08:30: slot 13:00 is empty
  expect_warning(out <- snap_offgrid_timestamps(dt), "1 off-grid timestamp\\(s\\) snapped")
  expect_equal(format(out[.snapped == TRUE, timestamp], "%H:%M"), "13:00")
  expect_equal(nrow(out), 2L)
})

test_that("snapping never creates two rows for one site and timestamp", {
  dt <- hde_like()
  out <- suppressWarnings(snap_offgrid_timestamps(dt))
  expect_false(anyDuplicated(out[, .(site_id, timestamp)]) > 0L)
  expect_equal(nrow(dt), 8L)                     # the input still has all eight rows
  expect_false(".snapped" %in% names(dt))
})


# -- regressions: seconds and missing timestamps ---------------------------------
#
# Regression: the grid test read the minute only, so 00:15:30 counted as on-grid
# and was never resolved; an NA timestamp read as off-grid and was "snapped" to
# an NA slot and flagged Estimated.

test_that("a reading a few seconds off the grid is off-grid even if its minute is 15", {
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = as.POSIXct(c("2022-01-01 00:00:00", "2022-01-01 00:15:30",
                             "2022-01-01 00:30:00"), tz = "UTC"),
    value     = 1:3
  )
  expect_warning(out <- snap_offgrid_timestamps(dt), "snapped")
  expect_equal(format(out$timestamp, "%H:%M:%S"), c("00:00:00", "00:30:00", "00:15:00"))
  expect_equal(out$.snapped, c(FALSE, FALSE, TRUE))
})

test_that("fractional seconds count as off-grid; exact grid times do not", {
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = as.POSIXct("2022-01-01 00:00:00", tz = "UTC") + c(0, 900.4, 1800, 2700),
    value     = 1:4
  )
  expect_warning(out <- snap_offgrid_timestamps(dt), "snapped")
  expect_equal(sum(out$.snapped), 1L)
})

test_that("a missing timestamp is left alone, not snapped or flagged", {
  dt <- data.table::data.table(
    site_id   = "A",
    timestamp = as.POSIXct(c("2022-01-01 00:00", NA, "2022-01-01 00:30"), tz = "UTC"),
    value     = 1:3
  )
  expect_no_warning(out <- snap_offgrid_timestamps(dt))
  expect_equal(nrow(out), 3L)
  expect_false(any(out$.snapped))
  expect_equal(sum(is.na(out$timestamp)), 1L)
})
