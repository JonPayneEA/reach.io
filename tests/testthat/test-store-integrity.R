# -- Data must not be lost, doubled, hidden or mixed on the way through the store --
#
# Regression tests: each one failed on version 0.2.1.

steps <- function(from, n, by = 900) as.POSIXct(from, tz = "UTC") + (seq_len(n) - 1) * by

flow_rows <- function(ts, value, received = "2026-01-15", ...) {
  bronze_fixture(ts, value, site = "39001", type = "Q", received = received, ...)
}

promote <- function(dt, root = NULL) {
  suppressMessages(suppressWarnings(
    promote_to_silver(dt, output_dir = root, write_output = !is.null(root))
  ))
}


# -- Silver: one row for each time ---------------------------------------------------

test_that("read_silver returns each time once, from the latest receipt", {
  root <- withr::local_tempdir()
  ts   <- steps("2024-01-01", 20)
  # The later receipt is promoted first, so file order alone cannot pass this
  promote(flow_rows(ts, 7 + seq_len(20) / 100, received = "2026-02-15"), root)
  promote(flow_rows(ts, 5 + seq_len(20) / 100, received = "2026-01-15"), root)

  rd <- suppressMessages(read_silver(root, "39001", "Q", min_quality = NULL))@readings
  expect_equal(nrow(rd), 20L)
  expect_equal(rd$raw_value, 7 + seq_len(20) / 100)
})

test_that("a reading rejected in the latest copy does not come back from an older one", {
  root <- withr::local_tempdir()
  ts   <- steps("2024-01-01", 20)
  bad  <- 5 + seq_len(20) / 100
  bad[10] <- -1                                       # negative flow: Rejected
  promote(flow_rows(ts, 5 + seq_len(20) / 100, received = "2026-01-15"), root)
  promote(flow_rows(ts, bad, received = "2026-02-15"), root)

  rd <- suppressMessages(read_silver(root, "39001", "Q", min_quality = 3L))@readings
  expect_false(ts[10] %in% rd$dateTime)
})

test_that("summarise_silver_coverage counts a reading once", {
  root <- withr::local_tempdir()
  ts   <- steps("2024-01-01", 20)
  promote(flow_rows(ts, 5 + seq_len(20) / 100, received = "2026-01-15"), root)
  promote(flow_rows(ts, 5 + seq_len(20) / 100, received = "2026-02-15"), root)
  capture.output(out <- summarise_silver_coverage(root))
  expect_equal(out$n_rows, 20L)
})

test_that("read_silver does not pool two series, and `trace` or `supplier_code` chooses", {
  root <- withr::local_tempdir()
  ts   <- steps("2024-01-01", 20)
  one  <- function(supplier, trace, add) {
    promote(bronze_fixture(ts, add + seq_len(20) / 100, site = "S1", type = "H",
                           supplier = supplier, trace = trace), root)
  }
  one("WISKI", "sg", 1)
  one("WISKI", "sg_ds", 2)
  one("EA", NULL, 3)
  first <- function(...) {
    suppressMessages(read_silver(root, "S1", "H", min_quality = NULL, ...))@readings$raw_value[1]
  }
  expect_error(first(), "several series.*sg_ds")
  expect_equal(first(trace = "sg"), 1.01)
  expect_equal(first(trace = "sg_ds"), 2.01)
  expect_equal(first(supplier_code = "EA"), 3.01)
  expect_error(first(trace = "none"), "No Silver series")
})

test_that("read_silver does not take a longer site number for a shorter one", {
  root <- withr::local_tempdir()
  promote(bronze_fixture(steps("2024-01-01", 20), 1 + seq_len(20) / 100,
                         site = "1903_w1TH", type = "Q"), root)
  expect_error(read_silver(root, "w1TH", "Q"), "No Silver data found")
  expect_equal(nrow(read_silver(root, "1903_w1TH", "Q", min_quality = NULL)@readings), 20L)
})


# -- Promotion: one series at a time -------------------------------------------------

test_that("promote_to_silver keeps both of two series at one site", {
  ts  <- steps("2024-01-01", 40)
  sg  <- bronze_fixture(ts, 1 + seq_len(40) / 100, site = "S1", type = "H",
                        supplier = "WISKI", trace = "sg")
  ds  <- bronze_fixture(ts, 3 + seq_len(40) / 100, site = "S1", type = "H",
                        supplier = "WISKI", trace = "sg_ds")
  out  <- promote(rbind(sg, ds))
  expect_equal(nrow(out), 80L)
  # and the flags are those each series gets on its own
  expect_equal(out[grepl("_sg_ds_", dataset_id), qc_flag], promote(ds)$qc_flag)
  expect_equal(out[!grepl("_sg_ds_", dataset_id), qc_flag], promote(sg)$qc_flag)
  expect_equal(attr(out, "gap_counts"), c(S1 = 0L))
  expect_false(".series" %in% names(out))
})

test_that("promote_to_silver keeps daily and 15-minute readings apart", {
  fine  <- flow_rows(steps("2024-01-01", 96 * 3), 1 + seq_len(96 * 3) / 1000)
  daily <- flow_rows(steps("2024-01-01 09:00", 3, 86400), c(2, 2.1, 2.2), period = "daily")
  out   <- promote(rbind(fine, daily))
  expect_equal(out[, .N, keyby = period]$N, c(96L * 3L, 3L))
})

test_that("promote_to_silver keeps the latest receipt whatever the row order", {
  ts  <- steps("2024-01-01", 20)
  new <- flow_rows(ts, 7 + seq_len(20) / 100, received = "2026-02-15")
  old <- flow_rows(ts, 5 + seq_len(20) / 100, received = "2026-01-15")
  expect_equal(promote(rbind(new, old))$value, 7 + seq_len(20) / 100)
})

test_that("promote_to_silver refuses two data types in one call", {
  ts <- steps("2024-01-01", 20)
  both <- rbind(bronze_fixture(ts, site = "S1", type = "Q"),
                bronze_fixture(ts, site = "S1", type = "H"))
  expect_error(promote(both), "several data types \\(Q, H\\)")
})

test_that("snapping looks at each series separately", {
  # 00:01 of one trace is not a copy of 00:00 of the other
  a  <- bronze_fixture("2024-01-01 00:00:00", 1, type = "H", supplier = "WISKI", trace = "a")
  b  <- bronze_fixture("2024-01-01 00:01:00", 2, type = "H", supplier = "WISKI", trace = "b")
  out <- suppressWarnings(snap_offgrid_timestamps(rbind(a, b)))
  expect_equal(nrow(out), 2L)
  expect_equal(names(out), c(names(a), ".snapped"))
})


# -- Site numbers keep their leading zeros --------------------------------------------

test_that("a registry of all-digit site numbers keeps leading zeros", {
  dir <- withr::local_tempdir()
  csv <- file.path(dir, "gauges.csv")
  writeLines(c("gauge_id,source_system,data_type,category,catchment,ea_site_ref",
               "031555,HDE,rainfall,hydrometric,,0012"), csv)
  reg <- suppressMessages(build_gauge_registry(csv, dir))
  expect_identical(reg$gauge_id, "031555")
  expect_identical(reg$ea_site_ref, "0012")
  expect_identical(reg$catchment, NA_character_)
})

test_that("the catalogue finds a site number with a leading zero", {
  root  <- withr::local_tempdir()
  dt    <- bronze_fixture(steps("2024-01-01", 96), site = "031555")
  files <- write_fixture(root, dt)
  suppressMessages(.write_provenance_rows(
    .bronze_prov_rows(files, dataset_id = dt$dataset_id[1], supplier = "HDE",
                      supplier_code = "EA", site_id = "031555", data_type = "P",
                      temporal_resolution = "15min", method_of_receipt = "test"),
    file.path(root, "register", "hydrometric_data_register.csv")
  ))
  capture.output({
    all <- list_available_gauges(root)
    one <- summarise_coverage(root, site_id = "031555")
  })
  expect_identical(all$site_id, "031555")
  expect_equal(nrow(one), 1L)
  expect_message(capture.output(check_gaps(root, "031555", "P")), NA)   # interval is known
})


# -- Stations whose identifier carries a reference ------------------------------------

test_that(".parse_measure_notation reads an identifier with a station reference", {
  id <- "34f4e53b-4616-4aaa-b8ad-170c22c808c4"
  expect_warning(
    out <- .parse_measure_notation(c(
      paste0(id, "_589359-rainfall-t-900-mm-qualified"),
      paste0(id, "_2879_w2TH-flow-i-900-m3s-qualified"),
      paste0(id, "_520785_FW-level-max-86400-m-qualified")
    )), NA
  )
  expect_equal(out$parameter,  c("rainfall", "flow", "level"))
  expect_equal(out$value_type, c("total", "instantaneous", "max"))
  expect_equal(out$period,     c("15min", "15min", "daily"))
})


# -- Downloads that fail part way ------------------------------------------------------

flow_station <- function(period = "15min", value_type = "instantaneous") {
  data.table::data.table(
    label = "Test", notation = "stn", wiskiID = "39001",
    measure_notation = paste("m", period, value_type, sep = "-"),
    parameter = "flow", value_type = value_type, period = period
  )
}

# One reading at the start of each chunk; the chunk starting `fails` errors
yearly <- function(fails = "never") {
  function(measure_notation, from_date, to_date, ...) {
    if (from_date == fails) stop("HTTP 503")
    d <- data.table::data.table(dateTime = paste0(from_date, "T09:00:00"), date = from_date,
                                value = if (grepl("daily", measure_notation)) 99 else 1,
                                quality = "Good")
    d[, measure_notation := measure_notation]
    .parse_reading_datetimes(d)
    d
  }
}

get_flow <- function(output, root = NULL, station = flow_station(), fails = "never", ...) {
  testthat::local_mocked_bindings(find_stations = function(...) station,
                                  fetch_readings = yearly(fails), .package = "reach.io")
  suppressMessages(download_hydrology("flow", "2021-01-01", "2024-01-01", output = output,
                                      out_dir = root, wiski_ids = "39001", ...))
}

test_that("a year that fails in memory is named in a warning and the summary", {
  expect_warning(res <- get_flow("memory", fails = "2022-01-01"),
                 "did not download in full.*2022-01-01 to 2023-01-01")
  expect_equal(format(res$flow@readings$dateTime, "%Y"), c("2021", "2023"))
  expect_equal(res$summary$missing, "2022-01-01 to 2023-01-01")
  expect_warning(ok <- get_flow("memory"), NA)
  expect_identical(ok$summary$missing, NA_character_)
})

test_that("a year that fails on disk leaves no gap for run_incremental to step over", {
  root <- withr::local_tempdir()
  expect_warning(res <- get_flow("disk", root, fails = "2022-01-01"),
                 "2022-01-01 to 2024-01-01")
  expect_false(res$ok)
  expect_equal(format(read_bronze(root, "39001", "Q")@readings$dateTime, "%Y"), "2021")
  expect_equal(format(get_high_watermark(root, "39001", "Q"), "%Y"), "2021")
})


# -- Daily and 15-minute readings stay apart -------------------------------------------

test_that("downloading daily and 15-minute flow in separate runs keeps both", {
  root <- withr::local_tempdir()
  get_flow("disk", root)
  get_flow("disk", root, station = flow_station("daily", "mean"),
           period_name = "daily", value_type = "mean")

  expect_equal(read_bronze(root, "39001", "Q", trace = "")@readings$value, c(1, 1, 1))
  daily <- read_bronze(root, "39001", "Q", trace = "daily_mean")
  expect_equal(daily@readings$value, c(99, 99, 99))
  expect_true(S7::S7_inherits(daily, reach.utils::FlodeFlow_Daily))
  expect_error(read_bronze(root, "39001", "Q"), "several series.*daily_mean")
})

test_that(".series_traces leaves the default measure plain and works site by site", {
  m <- data.table::data.table(
    site_id    = c("A", "A", "B", "B", "C", "C"),
    period     = c("15min", "daily", "daily", "15min", "15min", "15min"),
    value_type = c("instantaneous", "max", "max", "mean", "instantaneous", "instantaneous")
  )
  expect_equal(.series_traces(m, PARAMETER_CONFIG$flow),
               c(NA, "daily_max", "daily_max", "15min_mean",
                 "15min_instantaneous", "15min_instantaneous_1"))
})

test_that("a store that already mixes resolutions asks which one is wanted", {
  root <- withr::local_tempdir()
  write_fixture(root, flow_rows(steps("2024-01-01", 96), 1), type = "Q")
  write_fixture(root, flow_rows(steps("2024-01-01 09:00", 2, 86400), 99,
                                received = "2026-01-16", period = "daily"), type = "Q")
  expect_error(read_bronze(root, "39001", "Q"), "15min, daily.*`period`")
  # Choosing before the overlap is resolved brings the 09:00 reading back
  fine <- read_bronze(root, "39001", "Q", period = "15min")@readings
  expect_equal(fine$value, rep(1, 96))
  expect_equal(read_bronze(root, "39001", "Q", period = "daily")@readings$value, c(99, 99))
  expect_error(read_bronze(root, "39001", "Q", period = "hourly"), "Stored: 15min, daily")
})

test_that("a daily series does not move the start of the 15-minute update", {
  root <- withr::local_tempdir()
  seed_bronze(root, "G001", steps("2024-01-01", 10))
  write_fixture(root, bronze_fixture(steps("2024-01-01 09:00", 30, 86400), 9, site = "G001",
                                     type = "Q", trace = "daily_mean", period = "daily"),
                type = "Q")
  calls <- mock_route(bronze_rows("G001", steps("2024-01-01", 200)))
  res   <- suppressMessages(.incremental_one(reg_row(), root, "2024-02-01", "2000-01-01",
                                             Sys.time()))
  expect_equal(calls$start_date, "2024-01-01")
  expect_equal(res$log$rows, 190L)
})
