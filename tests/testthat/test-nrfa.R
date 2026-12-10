make_zip <- function(files, zipfile) {
  src <- tempfile("src_")
  dir.create(src)
  for (nm in names(files)) {
    p <- file.path(src, nm)
    dir.create(dirname(p), showWarnings = FALSE, recursive = TRUE)
    writeLines(files[[nm]], p)
  }
  old <- setwd(src)
  on.exit(setwd(old))
  utils::zip(zipfile, names(files), flags = "-rq")
  zipfile
}

test_that("a zip is fetched and unpacked, returning the manifest folder", {
  z <- make_zip(list("NRFAPeakFlow_v15/manifest.xml" = "<m/>",
                     "NRFAPeakFlow_v15/a.csv" = "x"), tempfile(fileext = ".zip"))
  testthat::local_mocked_bindings(.nrfa_fetch = function(url, dest) file.copy(z, dest))
  dir <- download_nrfa_peak_flows("https://example.org/p.zip")
  expect_true(file.exists(file.path(dir, "manifest.xml")))
  expect_equal(basename(dir), "NRFAPeakFlow_v15")
})

test_that("non-https addresses are refused before any download", {
  testthat::local_mocked_bindings(.nrfa_fetch = function(url, dest) stop("called"))
  expect_error(download_nrfa_peak_flows("http://example.org/p.zip"), "Only https")
  expect_error(download_nrfa_peak_flows("ftp://example.org/p.zip"), "Only https")
  expect_error(download_nrfa_peak_flows(c("https://a", "https://b")), "single https")
})

test_that("a zip without a manifest is an error", {
  z <- make_zip(list("a.csv" = "x"), tempfile(fileext = ".zip"))
  testthat::local_mocked_bindings(.nrfa_fetch = function(url, dest) file.copy(z, dest))
  expect_error(download_nrfa_peak_flows("https://example.org/p.zip"), "No manifest")
})

test_that("keep_zip controls whether the zip stays", {
  z <- make_zip(list("manifest.xml" = "<m/>"), tempfile(fileext = ".zip"))
  testthat::local_mocked_bindings(.nrfa_fetch = function(url, dest) file.copy(z, dest))
  d1 <- tempfile()
  download_nrfa_peak_flows("https://example.org/p.zip", d1)
  expect_false(file.exists(file.path(d1, "download.zip")))
  d2 <- tempfile()
  download_nrfa_peak_flows("https://example.org/p.zip", d2, keep_zip = TRUE)
  expect_true(file.exists(file.path(d2, "download.zip")))
})

test_that("a failed fetch surfaces as an error", {
  testthat::local_mocked_bindings(.nrfa_fetch = function(url, dest) stop("offline"))
  expect_error(download_nrfa_peak_flows("https://example.org/p.zip"), "offline")
})
