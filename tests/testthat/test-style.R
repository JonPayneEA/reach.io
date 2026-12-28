# ============================================================ #
# Tool:         test-style
# Description:  The chart style: colours from reach.viz only
# Flode Module: reach.io
# Author:       Jonathan Payne
# Created:      2026-12-28
# Tier:         2
# Inputs:       Small made-up records
# Outputs:      testthat expectations
# Dependencies: testthat, reach.viz
# ============================================================ #

test_that("no colour is written outside R/style.R", {
  folder <- testthat::test_path("..", "..", "R")
  skip_if_not(file.exists(file.path(folder, "style.R")), "the source is not here")
  files <- setdiff(list.files(folder, "[.]R$"), "style.R")
  code <- unlist(lapply(file.path(folder, files), readLines, encoding = "UTF-8"))
  found <- grep("#[0-9A-Fa-f]{6}\\b|[\"']gr[ea]y[0-9]*[\"']|theme_(bw|minimal)", code,
                value = TRUE)
  expect_equal(found, character(0))
})

test_that("records are the measured colour and fitted lines the model's", {
  skip_if_not_installed("ggplot2")
  skip_if_not_installed("reach.viz")
  flood <- function(role) unname(reach.viz::flood_colours(role))
  drawn <- function(p, i) unique(ggplot2::layer_data(p, i)$colour)

  days <- as.POSIXct("2023-01-01", tz = "UTC") + 86400 * 0:5
  rain <- reach.utils::FlodeRainfall_Daily(readings = data.table::data.table(
    dateTime = days, date = as.Date(days), value = c(1, 2, 3, 4, 5, 6), measure_notation = "m"
  ))
  p <- double_mass_plot(rain, rain, output_units = "mm", fit = "origin",
                        markers = as.Date("2023-01-03"))
  expect_equal(drawn(p, 2), flood("observed"))
  expect_equal(drawn(p, 3), flood("simulated"))
  expect_equal(drawn(p, 4), flood("alternative"))

  dates <- as.Date("2023-01-01") + 0:364
  pe <- compare_pe_sine(rep(1, 365), dates, B = 1, A = 0.5, phi = 100, plot = TRUE)$plot
  expect_equal(drawn(pe, 1), flood("observed"))
  expect_equal(drawn(pe, 2), flood("simulated"))
})

test_that("a chart says which package it lacks", {
  local_mocked_bindings(requireNamespace = function(package, ...) package != "reach.viz",
                        .package = "base")
  expect_error(.need_chart_packages("double_mass_plot()"),
               "double_mass_plot.. requires the 'reach.viz'")
})
