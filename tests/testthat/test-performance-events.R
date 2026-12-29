at <- function(x) as.POSIXct(x, tz = "UTC")

pt_file <- function(rows, header = "WISKI,Location,Type,EventID,Datetime_obs,Obs,Lead") {
  file <- withr::local_tempfile(fileext = ".csv", .local_envir = parent.frame())
  writeLines(c(header, rows), file)
  file
}

rows <- c(
  "1234,River Alpha,Flow,2,05/02/2014 18:00,37.9,2",
  "1234,River Alpha,Flow,1,24/12/2013 06:15,41.2,2",
  "1234,River Alpha,Flow,1,24/12/2013 06:15,41.2,6",
  "1234,River Alpha,Stage,1,24/12/2013 06:30,2.31,2",
  "0077_FW,Beta,Flow,1,2020-10-04 00:00:00,12,2"
)

test_that("each event comes back once, largest first, for the sites and type asked for", {
  out <- read_performance_events(pt_file(rows), sites = "001234")
  expect_equal(out$site_id, rep("001234", 2))
  expect_equal(out$event, 1:2)
  expect_equal(out$value, c(41.2, 37.9))
  expect_equal(out$time, at(c("2013-12-24 06:15", "2014-02-05 18:00")))
  level <- read_performance_events(pt_file(rows), sites = "1234", type = "level")
  expect_equal(level$value, 2.31)
  expect_equal(level$type, "level")
})

test_that("every site is read as text, and n keeps the largest", {
  out <- read_performance_events(pt_file(rows), n = 1)
  expect_equal(out$site_id, c("0077_FW", "1234"))
  expect_equal(out$time[1], at("2020-10-04 00:00"))
  expect_equal(out$value, c(12, 41.2))
})

test_that("times are read whatever way the spreadsheet left them", {
  got <- .read_event_time(c("4/10/2020", "04/10/2020 9:15", "04/10/2020 09:15:30",
                            "2020-10-04T09:15:00"), "GMT")
  expect_equal(got, at(c("2020-10-04 00:00:00", "2020-10-04 09:15:00", "2020-10-04 09:15:30",
                         "2020-10-04 09:15:00")))
  expect_error(.read_event_time("04/10/20 09:15", "GMT"), "not a date and time")
  expect_error(.read_event_time("31/02/2020 09:15", "GMT"), "31/02/2020")
})

test_that("what is wrong with the file is said", {
  expect_warning(read_performance_events(pt_file(rows), sites = c("1234", "999")), "site 999")
  expect_error(read_performance_events(pt_file("1,2", "WISKI,Obs")), "Location, Type, EventID")
  expect_error(read_performance_events(pt_file(rows), sites = 1234), "must be text")
  expect_error(read_performance_events(pt_file("1,A,Flow,1,24/12/2013 06:15,high,2")), "\"high\"")
  two <- c(rows[2], "1234,River Alpha,Flow,1,25/12/2013 06:15,40,2")
  expect_warning(out <- read_performance_events(pt_file(two)), "more than one peak")
  expect_equal(nrow(out), 2L)
})

# An API with one level series for site 1234, a reading every 15 minutes in 2013 only.
mock_api <- function(env = parent.frame()) {
  asked <- new.env()
  asked$dates <- list()
  testthat::local_mocked_bindings(
    find_stations = function(wiski_ids, ...) {
      if (wiski_ids != "1234") return(data.table::data.table())
      data.table::data.table(
        parameter = c("level", "level", "flow"), period = c("15min", "daily", "daily"),
        value_type = c("instantaneous", "max", "mean"), measure_notation = c("lev", "max", "q")
      )
    },
    fetch_readings = function(measure_notation, from_date, to_date, ...) {
      asked$dates <- c(asked$dates, list(c(measure_notation, from_date, to_date)))
      time <- seq(at(from_date), at(to_date) - 1, by = 900)
      time <- time[format(time, "%Y") == "2013"]
      if (!length(time)) return(data.table::data.table())
      data.table::data.table(dateTime = time, value = 1, quality = "Good")
    }, .env = env
  )
  asked
}

test_that("download_event_data() keeps the window about each peak and writes PDM files", {
  asked <- mock_api()
  events <- data.table::data.table(site_id = "1234", type = "level", event = 1:2,
                                   time = at(c("2013-12-24 06:15", "2015-01-01 00:00")))
  folder <- file.path(withr::local_tempdir(), "events")
  expect_warning(out <- download_event_data(events, hours = 12, out_dir = folder),
                 "around 1234 event 2")
  # 18:15 on the 23rd to 18:15 on the 24th, both ends in: 24 hours of four and one more.
  expect_equal(nrow(out), 97L)
  expect_equal(range(out$dateTime), at(c("2013-12-23 18:15", "2013-12-24 18:15")))
  expect_equal(unique(out$event), 1L)
  expect_equal(asked$dates[[1]], c("lev", "2013-12-23", "2013-12-25"))
  files <- attr(out, "files")
  expect_equal(basename(files), "1234_level_event1_2013-12-24.csv")
  written <- data.table::fread(files)
  expect_named(written, c("year", "month", "day", "hour", "minute", "second", "level"))
  expect_equal(unlist(written[1, 1:5], use.names = FALSE), c(2013, 12, 23, 18, 15))
})

test_that("a site with no 15-minute record is left out, not fatal", {
  mock_api()
  events <- data.table::data.table(site_id = c("1234", "999"), type = "level", event = 1,
                                   time = at("2013-12-24 06:15"))
  expect_warning(out <- download_event_data(events, hours = 1), "Site 999 has no")
  expect_equal(unique(out$site_id), "1234")
  events$type <- "flow"
  expect_error(suppressWarnings(download_event_data(events)), "None of the sites")
  expect_error(download_event_data(events[, -"time"]), "columns site_id")
  expect_error(download_event_data(events, hours = 0), "above 0")
})
