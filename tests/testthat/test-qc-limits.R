# The limits the quality checks work to, and what they leave alone. Synthetic data.
# Every step is 15 minutes unless a test says otherwise.

at <- function(n, by = 900) as.POSIXct("2024-01-01", tz = "UTC") + by * (seq_len(n) - 1)

promoted <- function(value, type, times = at(length(value)), flag = NA_character_,
                     period = "15min", ...) {
  dt <- data.table::data.table(timestamp = times, value = as.numeric(value),
                               supplier_flag = flag, site_id = "1", data_type = type,
                               dataset_id = paste0("EA_1_", type, "_20250101"),
                               period = period)
  suppressWarnings(promote_to_silver(dt, tempfile(), write_output = FALSE, ...))
}

# A flood wave: 1 m of rise over 10 hours, then a slower fall
flood <- c(rep(0.5, 60), 0.5 + sin(seq(0, pi / 2, length.out = 41)),
           0.5 + exp(-(1:200) / 60))

test_that("an ordinary flood is not a datum shift", {
  # 1 m in 10 hours is under 0.04 m a step, so no single step passes 0.1 m
  expect_lt(max(abs(diff(flood))), 0.1)
  expect_false(any(qc_h_datum_shift(flood)))
  expect_true(all(promoted(flood + 1e-4 * seq_along(flood), "H")$qc_flag == 1L))
})

test_that("a sudden step that holds is a datum shift, for the readings after it", {
  v <- c(rep(1, 40), rep(1.15, 40))
  expect_equal(which(qc_h_datum_shift(v)), 41:64)              # 24 readings
  expect_false(any(qc_h_datum_shift(c(rep(1, 40), rep(1.09, 40)))))  # under 0.1 m
  # The level ranging over 0.08 m before a 0.15 m step is more than half of it
  expect_false(any(qc_h_datum_shift(c(rep(c(1, 1.08), 20), rep(1.2, 40)))))
  expect_false(any(qc_h_datum_shift(c(rep(1, 30), NA, rep(1.2, 40)))))
})

test_that("a level or flow must stand still for 24 hours to be flagged", {
  moving <- 1 + (1:100) / 100
  expect_false(any(qc_h_flatline(c(moving, rep(3, 95), moving))))
  expect_equal(which(qc_h_flatline(c(moving, rep(3, 96), moving))), 101:196)
  high <- c(moving, rep(9, 96), moving)
  expect_equal(which(qc_truncation_high(high)), 101:196)
  expect_false(any(qc_truncation_high(high[-101])))
  low <- c(moving, rep(0.2, 96), rep(moving, 9))
  expect_equal(which(qc_truncation_low(low)), 101:196)
})

test_that("a dry stream is not a truncated low flow", {
  v <- c(rep(0, 300), 1:50)
  expect_false(any(qc_truncation_low(v)))
  expect_true(all(promoted(v[1:300], "Q")$qc_flag == 1L))
})

test_that("a wobble counts as fluctuation only from 5% of the flow", {
  # Between 10 and 10.4 each swing is 0.4 / 10.4 = 3.8%; to 10.6 it is 5.7%
  expect_false(any(qc_fluctuation(rep(c(10, 10.4), 20))))
  # The first reading is in no window: a window starts at the first change
  expect_true(all(qc_fluctuation(rep(c(10, 10.6), 20))[-1]))
  expect_true(all(qc_fluctuation(rep(c(10, 10.4), 20), fluctuation_min_swing = 0)[-1]))
})

test_that("daily and hourly rain are held to limits for their own step", {
  # Three wet days in a dry month: each over the 25 mm and 50 mm set for 15 minutes
  day <- replace(rep(0, 60), c(10, 20, 30), c(30, 60, 120))
  expect_true(all(promoted(day, "P", at(60, 86400), period = "daily")$qc_flag == 1L))
  # 5 mm on each of 200 days is 480 mm in 96 days, and only 5 mm in any one
  expect_true(all(promoted(rep(5, 200), "P", at(200, 86400), period = "daily")$qc_flag == 1L))
  expect_equal(which(promoted(replace(day, 40, 301), "P", at(60, 86400),
                              period = "daily")$qc_flag == 3L), 40L)
  # With no period stored, the spacing says it is daily
  expect_true(all(promoted(day, "P", at(60, 86400), period = NA)$qc_flag == 1L))
  # 13 mm an hour is 312 mm in 24 hours; 12 mm is 288
  expect_true(all(promoted(rep(13, 48), "P", at(48, 3600), period = "hourly")$qc_flag == 3L))
  expect_true(all(promoted(rep(12, 48), "P", at(48, 3600), period = "hourly")$qc_flag == 1L))
})

test_that("readings either side of a gap are not compared", {
  # 2 m3/s in January, 30 in July: 15 times, but six months apart
  times <- c(at(50), as.POSIXct("2024-07-01", tz = "UTC") + 900 * (0:49))
  v     <- c(rep(2, 50), rep(30, 50)) + (1:100) / 1000
  expect_true(all(promoted(v, "Q", times)$qc_flag == 1L))
  expect_equal(which(promoted(v, "Q")$qc_flag > 1L), 51L)        # the same without the gap
  # 60 equal readings, a week missing, 60 more: neither run lasts a day
  week <- c(at(60), at(60) + 7 * 86400)
  expect_true(all(promoted(rep(1, 120), "H", week)$qc_flag == 1L))
  expect_true(all(promoted(rep(1, 120), "H")$qc_flag == 3L))
})

test_that("a missing reading has no flag and no code", {
  v   <- replace(1 + (1:50) / 100, 20, NA)
  for (type in c("Q", "H", "P", "SM")) {
    out <- promoted(v, type)
    expect_equal(which(is.na(out$qc_flag)), 20L, info = type)
    expect_true(is.na(out$qc_value[20L]), info = type)
  }
  expect_true(is.na(promoted(v, "Q")$qc_y_code[20L]))
})

test_that("the supplier's own doubts lower a flag and never raise it", {
  v    <- 1 + (1:50) / 100
  v[5] <- -1
  flag <- rep("Good", 50)
  flag[c(1, 2, 3, 4, 5)] <- c("Suspect", "Estimated", "Unchecked", NA, "Estimated")
  out <- promoted(v, "Q", flag = flag)
  expect_equal(out$qc_flag[1:6], c(3L, 2L, 1L, 1L, 4L, 1L))
  expect_equal(out$qc_y_code[1:5], c(0L, 0L, 0L, 0L, 9L))   # 9: a drop to a negative flow
  expect_equal(out$qc_value[1L], v[1L])
  off <- promoted(v, "Q", flag = flag, use_supplier_flag = FALSE)
  expect_equal(off$qc_flag[1:5], c(1L, 1L, 1L, 1L, 4L))
})

test_that("an empty table is refused in plain words", {
  dt <- flow_rows(at(3), 1:3)[0L]
  expect_error(suppressWarnings(promote_to_silver(dt, tempfile(), write_output = FALSE)),
               "no rows to promote")
})

test_that("the Silver tools keep the underscores in a site number", {
  root <- withr::local_tempdir()
  for (id in c("1903_w1TH", "w1TH")) {
    dt <- bronze_fixture(at(4) + if (id == "w1TH") 86400 else 0, 1:4, site = id, type = "H",
                         supplier = "WISKI", trace = "sg_ds")
    suppressWarnings(suppressMessages(promote_to_silver(dt, root)))
  }
  capture.output(out <- list_silver_gauges(root))
  expect_setequal(out$site_id, c("1903_w1TH", "w1TH"))
  # The two are a day apart, so pooling them would show a gap
  capture.output(suppressMessages(gaps <- check_silver_gaps(root, "w1TH", "H")))
  expect_equal(nrow(gaps), 0L)
})

test_that("check_gaps() keeps apart two sites whose numbers end alike", {
  root <- withr::local_tempdir()
  for (id in c("1903_w1TH", "w1TH")) {
    dt <- bronze_fixture(at(4) + if (id == "w1TH") 86400 else 0, 1:4, site = id, type = "H",
                         supplier = "WISKI")
    write_fixture(root, dt, supplier = "WISKI", type = "H")
  }
  # 9: a drop to a negative flow
  capture.output(suppressMessages(gaps <- check_gaps(root, "w1TH", "H", expected_interval = "15min")))
  expect_equal(nrow(gaps), 0L)
})

test_that("read_silver() keeps the stored step when most readings are left out", {
  # One reading in 5 is Good, so those left are 75 minutes apart
  root <- withr::local_tempdir()
  dt   <- bronze_fixture(at(50), 1 + (1:50) / 100, site = "8", type = "H")
  data.table::set(dt, j = "supplier_flag", value = rep(c("Good", rep("Suspect", 4)), 10))
  suppressWarnings(suppressMessages(promote_to_silver(dt, root)))
  x <- suppressMessages(read_silver(root, "8", "H"))
  expect_true(S7::S7_inherits(x, reach.utils::FlodeLevel_15min))
  expect_equal(nrow(x@readings), 10L)
})

test_that("hourly readings come back as a series object", {
  root <- withr::local_tempdir()
  dt   <- bronze_fixture(at(5, 3600), 1:5 / 10, site = "7", type = "H", period = "hourly")
  write_fixture(root, dt, type = "H")
  suppressWarnings(suppressMessages(promote_to_silver(dt, root)))
  for (x in list(read_bronze(root, "7", "H"), read_silver(root, "7", "H"))) {
    expect_true(S7::S7_inherits(x, reach.utils::FlodeSeries))
    expect_equal(c(x@parameter, x@period_name), c("level", "hourly"))
    expect_equal(x@readings$value, 1:5 / 10)
  }
})

test_that("a busy or lost service is asked again, and a plain refusal is not", {
  asked  <- 0L
  answer <- function(...) {
    asked <<- asked + 1L
    a <- answers[[asked]]
    if (is.character(a)) stop(a)
    structure(list(status_code = a), class = "response")
  }
  testthat::local_mocked_bindings(GET = answer, .package = "httr")
  answers <- list(503L, "connection lost", 200L)
  expect_equal(.get("x")$status_code, 200L)
  expect_equal(asked, 3L)
  asked   <- 0L
  answers <- list(404L)
  expect_equal(.get("x")$status_code, 404L)
  expect_equal(asked, 1L)
  asked   <- 0L
  answers <- list(503L, 503L, 429L)
  expect_equal(.get("x")$status_code, 429L)
  asked   <- 0L
  answers <- as.list(rep("connection lost", 3))
  expect_error(.get("x"), "connection lost")
  expect_equal(asked, 3L)
})
