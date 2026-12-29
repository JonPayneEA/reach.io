# What the API would answer, for each measure and end asked for.
answer <- function(time = NULL, status = 200L) {
  item <- if (!is.null(time)) sprintf("{\"dateTime\": \"%s\", \"value\": 1}", time)
  type <- structure(list(`content-type` = "application/json"), class = c("insensitive", "list"))
  structure(list(status_code = status, headers = type,
                 content = charToRaw(paste0("{\"items\": [", item, "]}"))), class = "response")
}

test_that("record_span() gives each measure's first and last readings, in the order asked", {
  asked <- character(0)
  local_mocked_bindings(.get = function(url, ...) {
    asked <<- c(asked, sub(".*/id/measures/", "", url))
    if (grepl("none", url)) return(answer())
    if (grepl("gone", url)) return(answer(status = 404L))
    answer(if (grepl("earliest", url)) "2002-05-13T10:45:00" else "2026-01-31T09:00:00")
  })
  got <- record_span(c("none", "a-flow", "gone"))
  expect_identical(got$measure_notation, c("none", "a-flow", "gone"))
  expect_equal(got$first, as.POSIXct(c(NA, "2002-05-13 10:45", NA), tz = "UTC"))
  expect_equal(got$last, as.POSIXct(c(NA, "2026-01-31 09:00", NA), tz = "UTC"))
  # A measure with no first reading is not asked for its last.
  expect_identical(asked, c("none/readings.json?earliest", "a-flow/readings.json?earliest",
                            "a-flow/readings.json?latest", "gone/readings.json?earliest"))
})

test_that("record_span() stops on a refusal and on a bad argument", {
  local_mocked_bindings(.get = function(url, ...) answer(status = 403L))
  expect_error(record_span("a"), "403")
  expect_error(record_span(character(0)), "one or more measure notations")
  expect_error(record_span(NA_character_), "one or more measure notations")
})
