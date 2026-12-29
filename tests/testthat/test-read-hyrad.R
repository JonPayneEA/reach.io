# Made-up files in the layout HYRAD writes.
hyrad_file <- function(heading, rows, above = 17L, env = parent.frame()) {
  file <- withr::local_tempfile(fileext = ".csv", .local_envir = env)
  writeLines(c(rep("About, the export", above), heading, rows), file)
  file
}
times <- "Year,Month,Day,Minutes,Date,Time,"

test_that("rain is read with its coverage, whatever line the headings are on", {
  rows <- c("2020,3,29,0,29/03/2020,00:45,0.25,100,", "2020,3,29,15,29/03/2020,01:00,,80,",
            "2020,3,29,30,29/03/2020,01:15,-1,80,", "2020,3,29,45,29/03/2020,01:30,0,75.5,")
  for (above in c(17L, 18L, 3L)) {
    x <- read_hyrad(hyrad_file(paste0(times, "rainfall(mm),Areal coverage"), rows, above))
    expect_s7_class(x, reach.utils::FlodeRainfall_15min)
    # 01:00 to 02:00 does not exist on this day in British Summer Time: the file is in GMT.
    expect_equal(x@readings$dateTime,
                 as.POSIXct("2020-03-29 00:45", tz = "UTC") + 900 * 0:3)
    expect_equal(x@readings$value, c(0.25, NA, NA, 0))
    expect_equal(x@readings$coverage, c(100, 80, 80, 75.5))
  }
})

test_that("evaporation in mm a day comes back in mm per step", {
  heading <- paste0("ID,", times, "evaporation(mmpday)")
  daily <- read_hyrad(hyrad_file(heading, sprintf("a,2020,1,%d,0,0%d/01/2020,00:00,2.4", 1:3, 1:3)))
  expect_s7_class(daily, reach.utils::FlodePotEvap_Daily)
  expect_equal(daily@readings$value, rep(2.4, 3))
  hourly <- read_hyrad(hyrad_file(heading, sprintf("a,2020,1,1,0,01/01/2020,0%d:00,2.4", 0:2)))
  expect_equal(hourly@readings$value, rep(0.1, 3))          # a 24th of the day's 2.4 mm
})

test_that("one catchment is chosen by its id", {
  rows <- c("a,2020,1,1,0,01/01/2020,00:00,1", "b,2020,1,1,0,01/01/2020,00:00,2",
            "a,2020,1,1,15,01/01/2020,00:15,3", "b,2020,1,1,15,01/01/2020,00:15,4")
  file <- hyrad_file(paste0("ID,", times, "rainfall(mm)"), rows)
  expect_error(read_hyrad(file), "more than one catchment.*a, b")
  expect_equal(read_hyrad(file, id = "b")@readings$value, c(2, 4))
  expect_error(read_hyrad(file, id = "c"), "no catchment c")
})

test_that("times come back in order and once each", {
  rows <- c("2020,1,1,15,01/01/2020,00:15,3", "2020,1,1,0,01/01/2020,00:00,1",
            "2020,1,1,15,01/01/2020,00:15,9")
  expect_warning(x <- read_hyrad(hyrad_file(paste0(times, "rainfall(mm)"), rows)), "1 times")
  expect_equal(x@readings$value, c(1, 3))
})

test_that("a file it cannot read is refused, with why", {
  expect_error(read_hyrad("nowhere.csv"), "no file at nowhere.csv")
  expect_error(read_hyrad(hyrad_file("time,value", "1,2")), "not a HYRAD export")
  expect_error(read_hyrad(hyrad_file(paste0(times, "flow(m3/s)"), "1,2,3,4,5,6,7")), "one column")
  expect_error(read_hyrad(hyrad_file(paste0(times, "rainfall(inches)"), "1,2,3,4,5,6,7")),
               "rainfall\\(inches\\)")
  bad <- c("2020,1,1,0,01/01/2020,00:00,1", "2020,13,1,0,01/13/2020,00:00,1")
  expect_error(read_hyrad(hyrad_file(paste0(times, "rainfall(mm)"), bad)), "line 20")
})
