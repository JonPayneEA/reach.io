# -- Tests for double_mass_plot() and the series it combines -------------------
#
# All data are small deterministic synthetic series; nothing needs the network or
# ggplot2 except the tests that inspect the plot itself. The numeric core,
# .double_mass_data(), is tested directly.

day_ts <- function(n, start = "2023-01-01", offset_hours = 0) {
  as.POSIXct(start, tz = "UTC") + 86400 * (seq_len(n) - 1L) + 3600 * offset_hours
}

min15_ts <- function(n, start = "2023-01-01") {
  as.POSIXct(start, tz = "UTC") + 900 * (seq_len(n) - 1L)
}

make_readings <- function(values, ts, extra = NULL) {
  dt <- data.table::data.table(dateTime = ts, date = as.Date(ts),
                               value = as.numeric(values), measure_notation = "g")
  if (!is.null(extra)) for (nm in names(extra)) data.table::set(dt, j = nm, value = extra[[nm]])
  dt
}

rain_daily <- function(values, ts = day_ts(length(values)), extra = NULL) {
  reach.utils::FlodeRainfall_Daily(readings = make_readings(values, ts, extra))
}

rain_15min <- function(values, ts = min15_ts(length(values))) {
  reach.utils::FlodeRainfall_15min(readings = make_readings(values, ts))
}

flow_daily <- function(values, ts = day_ts(length(values))) {
  reach.utils::FlodeFlow_Daily(readings = make_readings(values, ts))
}

dm <- function(...) .double_mass_data(...)


# -- A. Missing-data semantics -------------------------------------------------

test_that("all sources present: every policy gives the same weighted mean", {
  r1 <- rain_daily(c(1, 2, 3, 4))
  r2 <- rain_daily(c(3, 2, 1, 0))
  target <- rain_daily(c(2, 2, 2, 2))
  for (policy in c("complete", "propagate", "renormalise")) {
    res <- dm(list(r1, r2), target, weights_x = c(1, 1), weights_mode = "normalised",
              output_units = "mm", missing = policy)
    expect_equal(res$data$x_val, c(2, 2, 2, 2), info = policy)
    expect_equal(res$data$n_x, rep(2L, 4L), info = policy)
    expect_equal(res$diagnostics$n_incomplete_x, 0L, info = policy)
  }
})

test_that("a missing constituent is handled by the chosen policy, never as zero", {
  r1 <- rain_daily(c(1, NA, 3, 4))
  r2 <- rain_daily(c(3, 2, 1, 0))
  w  <- c(0.5, 0.5)
  cs <- function(policy) {
    .combine_series(list(r1, r2), w, NULL, "mm", NULL, missing = policy)
  }

  complete <- cs("complete")
  expect_equal(complete$series$value, c(2, 2, 2))            # day 2 removed
  expect_equal(complete$n_incomplete, 1L)
  expect_equal(nrow(complete$series), 3L)

  propagate <- cs("propagate")
  expect_equal(propagate$series$value, c(2, NA, 2, 2))       # day 2 kept as NA
  expect_equal(propagate$series$n_used, c(2L, 1L, 2L, 2L))

  renorm <- cs("renormalise")
  expect_equal(renorm$series$value, c(2, 2, 2, 2))           # day 2 = mean of what exists

  # With unequal weights the available weights are rescaled to sum to one
  r1b <- rain_daily(c(10, NA, 10, 10))
  r2b <- rain_daily(c(0, 6, 0, 0))
  out <- .combine_series(list(r1b, r2b), c(0.75, 0.25), NULL, "mm", NULL,
                         missing = "renormalise")
  expect_equal(out$series$value, c(7.5, 6, 7.5, 7.5))
})

test_that("all constituents missing gives NA (or no row), never 0", {
  r1 <- rain_daily(c(1, NA, 3))
  r2 <- rain_daily(c(2, NA, 4))
  cs <- function(policy) {
    .combine_series(list(r1, r2), c(0.5, 0.5), NULL, "mm", NULL, missing = policy)
  }
  expect_equal(cs("complete")$series$dateTime, day_ts(3)[c(1, 3)])
  expect_true(is.na(cs("propagate")$series$value[2]))
  expect_true(is.na(cs("renormalise")$series$value[2]))
  expect_equal(cs("propagate")$series$n_used[2], 0L)
  # the old behaviour is still reachable, explicitly, and is the only one that gives 0
  expect_equal(cs("legacy")$series$value[2], 0)
})

test_that("a genuine observed zero is kept and counted as present", {
  r1 <- rain_daily(c(0, 0, 0))
  r2 <- rain_daily(c(0, 0, 0))
  out <- .combine_series(list(r1, r2), c(0.5, 0.5), NULL, "mm", NULL, missing = "complete")
  expect_equal(out$series$value, c(0, 0, 0))
  expect_equal(out$series$n_used, rep(2L, 3L))
  expect_equal(out$n_incomplete, 0L)
})

test_that("a missing timestamp is treated like a missing value, not as zero", {
  r1 <- rain_daily(c(1, 2, 3, 4))
  r2 <- rain_daily(c(3, 1, 0), ts = day_ts(4)[c(1, 2, 4)])        # no row for day 3
  out <- .combine_series(list(r1, r2), c(0.5, 0.5), NULL, "mm", NULL, missing = "complete")
  expect_equal(out$series$dateTime, day_ts(4)[c(1, 2, 4)])
  expect_equal(out$series$value, c(2, 1.5, 2))
  legacy <- .combine_series(list(r1, r2), c(0.5, 0.5), NULL, "mm", NULL, missing = "legacy")
  expect_equal(legacy$series$value[3], 1.5)                      # day 3: 0.5 * 3 + 0
})

test_that("unequal temporal coverage only uses the common period under 'complete'", {
  target <- rain_daily(rep(1, 6))
  r1 <- rain_daily(rep(2, 6))
  r2 <- rain_daily(rep(4, 3), ts = day_ts(6)[4:6])               # only the last three days
  res <- dm(list(r1, r2), target, weights_mode = "normalised", output_units = "mm")
  expect_equal(res$data$dateTime, day_ts(6)[4:6])
  expect_equal(res$data$x_val, rep(3, 3))
  expect_equal(res$diagnostics$n_incomplete_x, 3L)
  expect_equal(res$diagnostics$n_unmatched_y, 3L)
  # Y is accumulated over the same days as X, not over all six
  expect_equal(res$data$cum_y, c(1, 2, 3))
  # and the exclusions are announced, not silent
  expect_message(.report_exclusions(res$diagnostics), "without every source present")
})

test_that("missing = 'legacy' reproduces the old zero-fill sum and warns", {
  r1 <- rain_daily(c(1, NA, 3, 4))
  r2 <- rain_daily(c(3, 2, 1, 0), ts = day_ts(4))
  target <- rain_daily(c(1, 1, 1, 1))
  expect_warning(
    res <- dm(list(r1, r2), target, weights_x = c(0.5, 0.5), output_units = "mm",
              missing = "legacy"),
    "legacy"
  )
  old_style <- rowSums(cbind(0.5 * c(1, NA, 3, 4), 0.5 * c(3, 2, 1, 0)), na.rm = TRUE)
  expect_equal(res$data$x_val, old_style)
})

test_that("renormalise needs normalised weights", {
  r1 <- rain_daily(c(1, 2))
  expect_error(dm(list(r1, r1), r1, output_units = "mm", missing = "renormalise"),
               "weights_mode")
})


# -- B. Weighting -------------------------------------------------------------

test_that("normalised weights are rescaled to sum to one", {
  r <- rain_daily(c(1, 2))
  eq <- dm(list(r, r, r, r), r, weights_mode = "normalised", output_units = "mm")
  expect_equal(eq$diagnostics$weights_x, rep(0.25, 4))
  uneq <- dm(list(r, r), r, weights_x = c(3, 1), weights_mode = "normalised",
             output_units = "mm")
  expect_equal(uneq$diagnostics$weights_x, c(0.75, 0.25))
  # the weighted MEAN of identical series is that series
  expect_equal(uneq$data$x_val, c(1, 2))
})

test_that("absolute weights are used as given", {
  a <- rain_daily(c(1, 2, 3))
  b <- rain_daily(c(10, 20, 30))
  res <- dm(list(a, b), a, weights_x = c(2, 3), output_units = "mm")
  expect_equal(res$data$x_val, 2 * c(1, 2, 3) + 3 * c(10, 20, 30))
  expect_equal(res$diagnostics$weights_x, c(2, 3))
  # a negative absolute weight (for example an abstraction) is allowed
  net <- dm(list(b, a), a, weights_x = c(1, -1), output_units = "mm")
  expect_equal(net$data$x_val, c(9, 18, 27))
})

test_that("invalid weights are rejected", {
  r <- rain_daily(c(1, 2))
  expect_error(dm(list(r, r), r, weights_x = c(1, 1, 1), output_units = "mm"),
               "same length")
  expect_error(dm(list(r, r), r, weights_x = c(1, NA), output_units = "mm"), "NA, NaN")
  expect_error(dm(list(r, r), r, weights_x = c(1, NaN), output_units = "mm"), "NA, NaN")
  expect_error(dm(list(r, r), r, weights_x = c(1, Inf), output_units = "mm"), "infinite")
  expect_error(dm(list(r, r), r, weights_x = c("a", "b"), output_units = "mm"),
               "numeric vector")
  expect_error(dm(r, list(r, r), weights_y = 1, output_units = "mm"), "weights_y")
  expect_error(dm(list(r, r), r, weights_x = c(1, -1), weights_mode = "normalised",
                  output_units = "mm"), "negative")
  expect_error(dm(list(r, r), r, weights_x = c(0, 0), weights_mode = "normalised",
                  output_units = "mm"), "sums to zero")
})

test_that("a single reference gauge with normalised weights is just that gauge", {
  r <- rain_daily(c(2, 4, 6))
  res <- dm(r, r, weights_x = 5, weights_mode = "normalised", output_units = "mm")
  expect_equal(res$diagnostics$weights_x, 1)
  expect_equal(res$data$x_val, c(2, 4, 6))
})


# -- C. Units ---------------------------------------------------------------------

test_that("rainfall depth works directly in mm without a catchment area", {
  r <- rain_daily(c(1.5, 0, 2.5))
  res <- dm(r, r, output_units = "mm")
  expect_equal(res$data$x_val, c(1.5, 0, 2.5))
  expect_equal(res$data$cum_x, c(1.5, 1.5, 4))
  expect_equal(.axis_label(list(r), "mm"), "Cumulative rainfall (mm)")
  expect_equal(.axis_label(list(r, r), "mm", "normalised"),
               "Cumulative weighted-mean rainfall (mm)")
})

test_that("1 mm of rain over 1 km2 is 1 Ml, 1000 m3 and 0.001 Gl", {
  r <- rain_daily(1)
  vol <- function(unit) dm(r, r, catchment_area_km2 = 1, output_units = unit)$data$x_val
  expect_equal(vol("Ml"), 1)
  expect_equal(vol("m3"), 1000)
  expect_equal(vol("Gl"), 0.001)
  # depth scales with area: 1 mm over 25 km2 is 25 Ml
  expect_equal(dm(r, r, catchment_area_km2 = 25, output_units = "Ml")$data$x_val, 25)
})

test_that("flow volumes and their units are unchanged", {
  q <- flow_daily(c(1, 2))                 # m3/s, daily mean
  vol <- function(unit) dm(q, q, output_units = unit)$data$x_val
  expect_equal(vol("m3"), c(86400, 172800))
  expect_equal(vol("Ml"), c(86.4, 172.8))
  expect_equal(vol("Gl"), c(0.0864, 0.1728))
})

test_that("depth and volume are never mixed", {
  r <- rain_daily(c(1, 2))
  q <- flow_daily(c(1, 2))
  expect_error(dm(r, q, output_units = "mm"), "rainfall depth")
  expect_error(dm(q, r, output_units = "mm"), "rainfall depth")
  expect_error(dm(r, r, output_units = "Ml"), "catchment_area_km2")
  expect_error(dm(r, r, output_units = "furlongs"), "should be one of")
})

test_that("flow versus rainfall volume is unchanged for complete data", {
  # Independent hand calculation: flow m3/s * 86400 s / 1e3 = Ml; rainfall mm * km2 = Ml
  q <- flow_daily(c(1, 2, 3, 4))
  r <- rain_daily(c(1, 1, 2, 2))
  res <- dm(q, r, catchment_area_km2 = 10, output_units = "Ml")
  expect_equal(res$data$x_val, c(86.4, 172.8, 259.2, 345.6))
  expect_equal(res$data$y_val, c(10, 10, 20, 20))
  expect_equal(res$data$cum_x, cumsum(c(86.4, 172.8, 259.2, 345.6)))
  expect_equal(res$data$cum_y, c(10, 20, 40, 60))
  expect_true(all(c("dateTime", "x_val", "y_val", "cum_x", "cum_y") %in% names(res$data)))
})

test_that("daily PE is subtracted from rainfall, and missing PE days are counted", {
  r  <- rain_daily(c(5, 5, 5))
  pe <- reach.utils::FlodePotEvap_Daily(readings = data.table::data.table(
    dateTime = day_ts(3)[1:2], date = as.Date(day_ts(3)[1:2]), value = c(2, 1),
    measure_notation = "pe"
  ))
  res <- dm(r, r, pe = pe, output_units = "mm")
  expect_equal(res$data$x_val, c(3, 4, 5))           # day 3 has no PE: unreduced
  expect_equal(res$diagnostics$n_pe_missing, 2L)     # once per axis
})


# -- D. Temporal behaviour ----------------------------------------------------

test_that("identical timestamps align one to one", {
  r <- rain_daily(c(1, 2, 3))
  res <- dm(r, r, output_units = "mm")
  expect_equal(res$data$dateTime, day_ts(3))
  expect_equal(res$diagnostics$n_unmatched_x, 0L)
  expect_equal(res$diagnostics$n_unmatched_y, 0L)
})

test_that("duplicate timestamps in a source are an error, not a cartesian merge", {
  dup <- rain_daily(c(1, 2, 3), ts = day_ts(3)[c(1, 1, 2)])
  ok  <- rain_daily(c(1, 2, 3))
  expect_error(dm(ok, dup, output_units = "mm"), "duplicated dateTime")
  expect_error(dm(dup, ok, output_units = "mm"), "`x_data`\\[\\[1\\]\\]")
})

test_that("sources with different temporal resolutions are refused, not resampled", {
  daily <- flow_daily(c(1, 2))
  fine  <- rain_15min(rep(0.1, 192))
  expect_error(dm(daily, fine, catchment_area_km2 = 10), "one temporal resolution")
  expect_error(dm(list(rain_daily(c(1, 2)), fine), fine, output_units = "mm"),
               "daily, 15min")
})

test_that("off-grid timestamps are counted and never snapped", {
  ts_off <- min15_ts(4)
  ts_off[3] <- ts_off[3] + 300                               # 00:35 instead of 00:30
  x <- rain_15min(c(1, 1, 1, 1), ts = ts_off)
  y <- rain_15min(c(2, 2, 2, 2))
  res <- dm(x, y, output_units = "mm")
  expect_equal(res$diagnostics$n_offgrid, 1L)
  expect_equal(res$data$dateTime, min15_ts(4)[c(1, 2, 4)])   # the 00:35 row simply fails to match
  expect_false(any(res$data$dateTime == ts_off[3]))
  expect_equal(res$diagnostics$n_unmatched_x, 1L)           # x's 00:35 has no partner in y
  expect_equal(res$diagnostics$n_unmatched_y, 1L)           # y's 00:30 has none in x
  # the source object itself is untouched
  expect_equal(x@readings$dateTime, ts_off)
  # a second of drift is off-grid too (the minute alone looks fine)
  ts_sec <- min15_ts(3)
  ts_sec[2] <- ts_sec[2] + 30
  expect_equal(.n_offgrid(ts_sec, "15min"), 1L)
})

test_that("a daily series is judged against its own clock time", {
  nine <- day_ts(4, offset_hours = 9)                        # a 09:00 rainfall day
  expect_equal(.n_offgrid(nine, "daily"), 0L)
  odd <- nine
  odd[2] <- odd[2] + 3600
  expect_equal(.n_offgrid(odd, "daily"), 1L)
})

test_that("the optional completeness rule treats unaccepted labels as missing", {
  lab <- c("Complete", "Estimated", "Complete", NA)
  x <- rain_daily(c(1, 2, 3, 4), extra = list(completeness = lab))
  y <- rain_daily(c(1, 1, 1, 1), extra = list(completeness = rep("Complete", 4)))
  res <- dm(x, y, output_units = "mm", completeness = "Complete")
  expect_equal(res$data$dateTime, day_ts(4)[c(1, 3)])
  expect_equal(res$data$x_val, c(1, 3))
  no_label <- rain_daily(c(1, 1, 1, 1))
  expect_error(dm(x, no_label, output_units = "mm", completeness = "Complete"),
               "no `completeness` column")
  expect_error(dm(x, y, output_units = "mm", completeness = 1), "character vector")
  # without the rule the labels are ignored: documented limitation
  expect_equal(nrow(dm(x, y, output_units = "mm")$data), 4L)
})

test_that("no overlap between the axes is an error", {
  x <- rain_daily(c(1, 2), ts = day_ts(2))
  y <- rain_daily(c(1, 2), ts = day_ts(2, start = "2024-01-01"))
  expect_error(dm(x, y, output_units = "mm"), "No overlapping timestamps")
})

test_that("only hydrometric and PE objects are accepted, and not level", {
  r <- rain_daily(c(1, 2))
  expect_error(dm(list(1, 2), r, output_units = "mm"), "must be a FlodeHydroData")
  lev <- reach.utils::FlodeLevel_Daily(readings = make_readings(c(1, 2), day_ts(2)))
  expect_error(dm(lev, r, catchment_area_km2 = 1, output_units = "Ml"), "level gauge data")
  expect_error(dm(list(), r, output_units = "mm"), "at least one")
})


# -- E. Numerical equivalence with an independent calculation --------------------

test_that("cumulative series match R_t = sum(w_j P_j,t), X_k = cumsum(R), Y_k = cumsum(P)", {
  set.seed(42)
  n <- 60
  p <- lapply(1:4, function(i) round(rexp(n, 1 / 3) * (0.8 + 0.1 * i), 1))
  target_p <- p[[1]]
  refs <- lapply(p[2:4], rain_daily)
  target <- rain_daily(target_p)
  w_ref <- c(5, 3, 2)                                         # normalised to 0.5, 0.3, 0.2

  res <- dm(refs, target, weights_x = w_ref, weights_mode = "normalised",
            output_units = "mm", fit = "origin", rolling_window = 10L)

  r_t <- 0.5 * p[[2]] + 0.3 * p[[3]] + 0.2 * p[[4]]
  x_k <- cumsum(r_t)
  y_k <- cumsum(target_p)
  expect_equal(res$data$x_val, r_t, tolerance = 1e-12)
  expect_equal(res$data$cum_x, x_k, tolerance = 1e-12)
  expect_equal(res$data$cum_y, y_k, tolerance = 1e-12)

  # least squares through the origin, and the overall gradient
  expect_equal(res$diagnostics$fit$slope, sum(x_k * y_k) / sum(x_k^2), tolerance = 1e-12)
  expect_equal(res$diagnostics$gradient, y_k[n] / x_k[n], tolerance = 1e-12)
  # local gradient over the last 10 steps
  expect_true(all(is.na(res$data$local_slope[1:10])))
  expect_equal(res$data$local_slope[30], (y_k[30] - y_k[20]) / (x_k[30] - x_k[20]),
               tolerance = 1e-12)
})

test_that("a free-intercept fit agrees with lm(), and no inference is reported", {
  r <- rain_daily(c(1, 3, 2, 5, 4))
  y <- rain_daily(c(2, 2, 4, 4, 6))
  res <- dm(r, y, output_units = "mm", fit = "lm")
  x_k <- cumsum(c(1, 3, 2, 5, 4))
  y_k <- cumsum(c(2, 2, 4, 4, 6))
  co <- unname(stats::coef(stats::lm(y_k ~ x_k)))
  expect_equal(res$diagnostics$fit$intercept, co[1], tolerance = 1e-12)
  expect_equal(res$diagnostics$fit$slope, co[2], tolerance = 1e-12)
  expect_setequal(names(res$diagnostics$fit), c("method", "intercept", "slope"))
})

test_that("user-supplied markers give the gradient of each segment", {
  # Y accumulates at the same rate as X for 4 days, then at twice the rate
  x <- rain_daily(rep(1, 8))
  y <- rain_daily(c(rep(1, 4), rep(2, 4)))
  res <- dm(x, y, output_units = "mm", markers = as.Date("2023-01-04"))
  seg <- res$diagnostics$segments
  expect_equal(seg$slope, c(1, 2))
  expect_equal(seg$from, day_ts(8)[c(1, 5)])
  expect_equal(seg$to, day_ts(8)[c(4, 8)])
  expect_equal(nrow(res$diagnostics$marker_rows), 1L)
  # a marker outside the data is ignored with a warning
  expect_warning(dm(x, y, output_units = "mm", markers = as.Date("2030-01-01")),
                 "outside")
  expect_error(dm(x, y, output_units = "mm", markers = "2023-01-04"), "Date / POSIXct")
})

test_that("diagnostic arguments are validated", {
  r <- rain_daily(c(1, 2, 3))
  expect_error(dm(r, r, output_units = "mm", rolling_window = 0), "whole number")
  expect_error(dm(r, r, output_units = "mm", rolling_window = 1.5), "whole number")
  expect_error(dm(r, r, output_units = "mm", fit = "quadratic"), "should be one of")
  expect_error(dm(r, r, output_units = "mm", missing = "zero"), "should be one of")
})


# -- F. The plot -------------------------------------------------------------------

test_that("double_mass_plot returns a plot carrying the data and diagnostics", {
  skip_if_not_installed("ggplot2")
  skip_if_not_installed("reach.viz")
  q <- flow_daily(c(1, 2, 3, 4))
  r <- rain_daily(c(1, 1, 2, 2))
  p <- double_mass_plot(q, r, catchment_area_km2 = 10, output_units = "Ml")
  expect_s3_class(p, "ggplot")
  expect_true(all(c("dateTime", "x_val", "y_val", "cum_x", "cum_y") %in% names(attr(p, "data"))))
  expect_equal(attr(p, "data")$cum_y, c(10, 20, 40, 60))
  expect_true(is.list(attr(p, "diagnostics")))
  # reference lines + curve only, as before, when no diagnostics are requested
  expect_length(p$layers, 2L)
  expect_null(p$labels$caption)
})

test_that("fit and markers add layers and the interpretation caption only when asked", {
  skip_if_not_installed("ggplot2")
  skip_if_not_installed("reach.viz")
  r <- rain_daily(c(1, 2, 3, 4, 5, 6))
  p <- double_mass_plot(r, r, output_units = "mm", fit = "origin",
                        markers = as.Date("2023-01-03"))
  expect_length(p$layers, 4L)
  expect_match(p$labels$caption, "does not by itself show that a gauge has failed")
})

test_that("double_mass_plot reports what was left out, in mm with normalised weights", {
  skip_if_not_installed("ggplot2")
  skip_if_not_installed("reach.viz")
  target <- rain_daily(c(1, 2, 3, 4))
  refs <- list(rain_daily(c(1, NA, 3, 4)), rain_daily(c(3, 2, 1, 0)))
  expect_message(
    p <- double_mass_plot(refs, target, weights_mode = "normalised", output_units = "mm"),
    "without every source present"
  )
  expect_equal(p$labels$x, "Cumulative weighted-mean rainfall (mm)")
  expect_equal(p$labels$y, "Cumulative rainfall (mm)")
  expect_equal(nrow(attr(p, "data")), 3L)
})
