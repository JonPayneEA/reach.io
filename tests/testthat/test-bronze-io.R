# -- Tests for the Bronze writer / reader ------------------------------------

# -- .write_bronze_by_year() --------------------------------------------------

test_that(".write_bronze_by_year writes one file per observation year", {
  root <- withr::local_tempdir()
  dt   <- bronze_fixture(c("2022-12-31 23:45:00", "2023-01-01 00:00:00",
                           "2023-06-01 12:00:00"))
  files <- write_fixture(root, dt)

  expect_equal(files$year, c("2022", "2023"))
  expect_equal(files$rows, c(1L, 2L))
  expect_true(all(file.exists(files$path)))
  expect_match(files$path[1], "bronze/hydrometric/EA/P/2022/EA_S1_P_20260115.parquet",
               fixed = TRUE)
  expect_equal(files$period_start, c("2022-12-31", "2023-01-01"))
  expect_equal(files$period_end,   c("2022-12-31", "2023-06-01"))
  # No temp files left behind
  expect_length(list.files(root, pattern = "\\.tmp$", recursive = TRUE), 0L)
})

test_that(".write_bronze_by_year drops (and warns about) missing timestamps", {
  root <- withr::local_tempdir()
  dt   <- bronze_fixture(c("2023-01-01 00:00:00", NA))
  expect_warning(files <- write_fixture(root, dt), "missing timestamp")
  expect_equal(sum(files$rows), 1L)
})

test_that(".write_bronze_by_year returns an empty table for empty input", {
  root <- withr::local_tempdir()
  dt   <- bronze_fixture(character(0))
  files <- write_fixture(root, dt)
  expect_equal(nrow(files), 0L)
})

test_that(".write_parquet_atomic overwrites an existing file", {
  root <- withr::local_tempdir()
  p <- file.path(root, "x", "a.parquet")
  .write_parquet_atomic(data.frame(v = 1), p)
  .write_parquet_atomic(data.frame(v = 2), p)
  expect_equal(arrow::read_parquet(p)$v, 2)
})


# -- file listing -------------------------------------------------------------

test_that(".re_escape escapes regex metacharacters", {
  expect_equal(.re_escape("S11512_FW.x(1)"), "S11512_FW\\.x\\(1\\)")
  expect_true(grepl(paste0("^", .re_escape("a.b")), "a.b"))
  expect_false(grepl(paste0("^", .re_escape("a.b")), "aXb"))
})

test_that(".list_bronze_files matches the exact gauge, oldest-received first", {
  root <- withr::local_tempdir()
  write_fixture(root, bronze_fixture("2023-01-01", site = "S1",  received = "2026-03-01"))
  write_fixture(root, bronze_fixture("2023-01-01", site = "S1",  received = "2026-01-01"))
  write_fixture(root, bronze_fixture("2023-01-01", site = "S10", received = "2026-02-01"))

  f <- .list_bronze_files(root, "S1", "P")
  expect_length(f, 2L)
  expect_equal(basename(f), c("EA_S1_P_20260101.parquet", "EA_S1_P_20260301.parquet"))
  expect_length(.list_bronze_files(root, "S1", "Q"), 0L)
  expect_length(.list_bronze_files(root, "nope", "P"), 0L)
})

test_that(".list_bronze_files narrows by year range", {
  root <- withr::local_tempdir()
  write_fixture(root, bronze_fixture(c("2020-06-01", "2021-06-01", "2022-06-01")))
  expect_length(.list_bronze_files(root, "S1", "P"), 3L)
  expect_length(.list_bronze_files(root, "S1", "P", start = "2021-01-01",
                                   end = "2021-12-31"), 1L)
})


# -- read_bronze() ------------------------------------------------------------

test_that("read_bronze returns the S7 class matching data type and period", {
  root <- withr::local_tempdir()
  write_fixture(root, bronze_fixture(c("2023-01-01 00:00:00", "2023-01-01 00:15:00")))
  obj <- read_bronze(root, "S1", "P")
  expect_true(S7::S7_inherits(obj, reach.utils::FlodeRainfall_15min))
  expect_equal(nrow(obj@readings), 2L)
  expect_true(all(c("dateTime", "date", "value", "measure_notation",
                    "supplier_flag", "site_id", "data_type") %in% names(obj@readings)))
})

test_that("read_bronze reads across year partitions in time order", {
  root <- withr::local_tempdir()
  write_fixture(root, bronze_fixture(c("2023-01-01 00:00:00", "2022-12-31 23:45:00")))
  obj <- read_bronze(root, "S1", "P")
  expect_equal(nrow(obj@readings), 2L)
  expect_false(is.unsorted(obj@readings$dateTime))
})

test_that("read_bronze keeps the most recently received row for overlaps", {
  root <- withr::local_tempdir()
  ts <- c("2023-01-01 00:00:00", "2023-01-01 00:15:00")
  write_fixture(root, bronze_fixture(ts, value = c(1, 2), received = "2026-01-01"))
  write_fixture(root, bronze_fixture(c(ts, "2023-01-01 00:30:00"),
                                     value = c(10, 20, 30), received = "2026-02-01"))
  obj <- read_bronze(root, "S1", "P")
  expect_equal(nrow(obj@readings), 3L)
  expect_equal(obj@readings$value, c(10, 20, 30))
})

test_that("read_bronze start/end are applied (end day is inclusive)", {
  root <- withr::local_tempdir()
  write_fixture(root, bronze_fixture(c("2023-01-01 00:00:00", "2023-01-02 12:00:00",
                                       "2023-01-03 00:00:00")))
  obj <- read_bronze(root, "S1", "P", start = "2023-01-02", end = "2023-01-02")
  expect_equal(nrow(obj@readings), 1L)
})

test_that("read_bronze requires `trace` when a gauge holds several series", {
  root <- withr::local_tempdir()
  a <- bronze_fixture("2023-01-01", site = "3401TH", type = "H", supplier = "WISKI",
                      trace = "sg", value = 1)
  b <- bronze_fixture("2023-01-01", site = "3401TH", type = "H", supplier = "WISKI",
                      trace = "sg_ds", value = 2)
  write_fixture(root, a, "WISKI", "H")
  write_fixture(root, b, "WISKI", "H")

  expect_error(read_bronze(root, "3401TH", "H", supplier_code = "WISKI"),
               "several series")
  up <- read_bronze(root, "3401TH", "H", supplier_code = "WISKI", trace = "sg")
  ds <- read_bronze(root, "3401TH", "H", supplier_code = "WISKI", trace = "sg_ds")
  expect_equal(up@readings$value, 1)
  expect_equal(ds@readings$value, 2)
  expect_error(read_bronze(root, "3401TH", "H", supplier_code = "WISKI",
                           trace = "zzz"), "No Bronze series")
})

test_that("read_bronze gives clear errors for missing data", {
  root <- withr::local_tempdir()
  expect_error(read_bronze(root, "S1", "P"), "No Bronze store")
  dir.create(file.path(root, "bronze"))
  expect_error(read_bronze(root, "S1", "P"), "No Bronze data found")
})

test_that("read_bronze_multi skips gauges with no data", {
  root <- withr::local_tempdir()
  write_fixture(root, bronze_fixture("2023-01-01", site = "S1"))
  expect_warning(objs <- read_bronze_multi(root, c("S1", "NOPE"), "P"), "Skipping")
  expect_named(objs, "S1")
})


# -- handle_output() ----------------------------------------------------------

test_that("handle_output returns data unchanged in memory mode", {
  dt <- data.table::data.table(dateTime = Sys.time(), value = 1)
  expect_identical(handle_output(dt, "memory", NULL, "rainfall", "m"), dt)
})

test_that("handle_output writes year-partitioned Bronze Parquet in disk mode", {
  root <- withr::local_tempdir()
  dt <- data.table::data.table(
    dateTime = as.POSIXct(c("2022-12-31 23:45:00", "2023-01-01 00:00:00"), tz = "UTC"),
    value    = c(0.2, 0.4),
    quality  = c("Good", "Good")
  )
  paths <- handle_output(dt, "disk", root, "rainfall", "measure-x",
                         site_id = "SS92F014", period = "15min")
  expect_length(paths, 2L)
  expect_true(all(file.exists(paths)))
  expect_match(paths, "/bronze/hydrometric/EA/P/(2022|2023)/EA_SS92F014_P_", all = TRUE)

  back <- read_bronze(root, "SS92F014", "P")
  expect_equal(back@readings$value, c(0.2, 0.4))
  expect_equal(back@readings$supplier_flag, c("Good", "Good"))
})

test_that("handle_output honours supplier_code and category", {
  root <- withr::local_tempdir()
  dt <- data.table::data.table(dateTime = as.POSIXct("2023-01-01", tz = "UTC"), value = 1)
  paths <- handle_output(dt, "disk", root, "flow", "m", site_id = "X1",
                         supplier_code = "WISKI", category = "radarH19")
  expect_match(paths, "/bronze/radarH19/WISKI/Q/2023/", fixed = FALSE)
})


# -- integer-backed POSIXct ---------------------------------------------------
#
# In recent R, seq(<POSIXct>, by = "15 min") returns integer-backed values and
# arrow writes those to Parquet as garbage. The writers must normalise them.

int_posixct <- function() {
  ts <- seq(as.POSIXct("2024-01-01", tz = "UTC"), by = "15 min", length.out = 4)
  storage.mode(ts) <- "integer"
  ts
}

test_that("apply_bronze_schema stores timestamps as double", {
  out <- apply_bronze_schema(
    data.table::data.table(dateTime = int_posixct(), value = 1:4),
    dataset_id = "EA_S1_P_20260101", site_id = "S1", data_type = "P"
  )
  expect_identical(typeof(out$timestamp), "double")
})

test_that(".write_parquet_atomic round-trips integer-backed POSIXct correctly", {
  p  <- file.path(withr::local_tempdir(), "x.parquet")
  ts <- int_posixct()
  dt <- data.table::data.table(timestamp = ts, v = 1:4)
  .write_parquet_atomic(dt, p)
  back <- arrow::read_parquet(p)
  expect_equal(as.numeric(back$timestamp), as.numeric(ts))
  expect_identical(typeof(dt$timestamp), "integer")   # caller's data untouched
})

test_that("read_bronze validates data_type before looking at the file system", {
  expect_error(read_bronze(tempfile(), "S1", "Z"), "No parameter mapping")
})


# -- start / end bounds -------------------------------------------------------

test_that(".bound_posixct handles dates, datetimes and POSIXct", {
  expect_equal(.bound_posixct("2023-01-02", "start"), as.POSIXct("2023-01-02", tz = "UTC"))
  expect_equal(as.numeric(.bound_posixct("2023-01-02", "end")),
               as.numeric(as.POSIXct("2023-01-03", tz = "UTC")) - 0.001)
  expect_equal(.bound_posixct("2023-01-02 12:30:00", "start"),
               as.POSIXct("2023-01-02 12:30:00", tz = "UTC"))
  expect_equal(.bound_posixct("2023-01-02T12:30:00", "end"),
               as.POSIXct("2023-01-02 12:30:00", tz = "UTC"))
  expect_equal(.bound_posixct(as.Date("2023-01-02"), "start"),
               as.POSIXct("2023-01-02", tz = "UTC"))
  expect_error(.bound_posixct("not a date", "start"))
})

test_that("read_bronze honours a time of day in start and end", {
  root <- withr::local_tempdir()
  write_fixture(root, bronze_fixture(c("2023-01-01 06:00:00", "2023-01-01 12:00:00",
                                       "2023-01-01 18:00:00")))
  obj <- read_bronze(root, "S1", "P", start = "2023-01-01 12:00:00",
                     end = "2023-01-01 12:00:00")
  expect_equal(format(obj@readings$dateTime, "%H:%M"), "12:00")
  obj <- read_bronze(root, "S1", "P", start = "2023-01-01 07:00", end = "2023-01-01")
  expect_equal(format(obj@readings$dateTime, "%H:%M"), c("12:00", "18:00"))
})


# -- same-day writes merge rather than replace ----------------------------------
#
# Regression: the file name ends in the received DATE, so a second write of the
# same series and year on the same day hits the same path. It used to replace
# the file (a full day of rows became 2 after a same-day incremental run).

test_that("a same-day write merges into the existing year file", {
  root <- withr::local_tempdir()
  # 96 quarter-hours = exactly 1 January, so the second write's rows are new
  first <- bronze_fixture(format(as.POSIXct("2023-01-01", tz = "UTC") + (0:95) * 900,
                                 "%Y-%m-%d %H:%M:%S"), value = 1:96)
  second <- bronze_fixture(c("2023-01-02 00:00:00", "2023-01-02 00:15:00"),
                           value = c(901, 902))
  f1 <- write_fixture(root, first)
  f2 <- write_fixture(root, second)

  expect_identical(f1$path, f2$path)                 # genuinely the same file
  stored <- data.table::as.data.table(arrow::read_parquet(f2$path))
  expect_equal(nrow(stored), 98L)
  expect_false(is.unsorted(stored$timestamp))
  expect_equal(f2$rows, 2L)                          # rows written by THIS call
  expect_equal(f2$period_end, "2023-01-02")          # period describes the merged file
  expect_equal(f2$period_start, "2023-01-01")
})

test_that("on a same-day overlap the newer value wins and nothing is duplicated", {
  root <- withr::local_tempdir()
  ts <- c("2023-01-01 00:00:00", "2023-01-01 00:15:00")
  write_fixture(root, bronze_fixture(ts, value = c(1, 2)))
  f <- write_fixture(root, bronze_fixture(c(ts[2], "2023-01-01 00:30:00"),
                                          value = c(20, 30)))
  stored <- data.table::as.data.table(arrow::read_parquet(f$path))
  expect_equal(stored$value, c(1, 20, 30))
})

test_that("a write on a different day still creates a separate file", {
  root <- withr::local_tempdir()
  a <- write_fixture(root, bronze_fixture("2023-01-01 00:00:00", received = "2026-01-01"))
  b <- write_fixture(root, bronze_fixture("2023-01-01 00:15:00", received = "2026-01-02"))
  expect_false(identical(a$path, b$path))
})
