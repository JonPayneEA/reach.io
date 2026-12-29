# ============================================================
# Tool:        read_hyrad
# Description: Reads the catchment average rain or evaporation that HYRAD exports as a CSV
# Flode Module: reach.io
# Author:      reach.io contributors
# Created:     2026-12-29
# Tier:        1
# Inputs:      A HYRAD catchment-average CSV
# Outputs:     A series object: rainfall, or potential evaporation
# Dependencies: data.table, reach.utils
# ============================================================

#' Read a catchment average exported from HYRAD
#'
#' Reads the CSV HYRAD writes for a catchment's average rain (such as H19 radar) or evaporation
#' (such as MOSES). The lines about the export at the top are skipped: the data start under the
#' headings `Year,Month,Day,Minutes,Date,Time`, wherever those come. The file's own heading says
#' whether it holds rain, `rainfall(mm)`, or evaporation, `evaporation(mmpday)`.
#'
#' **Times** are as the file has them, in GMT. HYRAD's own settings decide whether a time is the
#' start or the end of its step, and the file does not say which, so nothing is shifted.
#'
#' **Evaporation** is in mm a day in the file. It comes back in mm per step, so a daily file is
#' unchanged. A value that is missing, or below zero, comes back as `NA`.
#'
#' @param path The CSV file.
#' @param id The catchment to read, where the file has an `ID` column with more than one.
#'
#' @return A series object from [reach.utils::hydro_series()], for `"rainfall"` or `"pe"`. Its
#'   readings have a `coverage` column where the file has one for areal coverage.
#'
#' @seealso [double_mass_plot()] to set radar rain against gauges; [format_for_pdm()].
#'
#' @examples
#' file <- tempfile(fileext = ".csv")
#' writeLines(c("Made-up export", "Catchment: Practice Brook",
#'              "Year,Month,Day,Minutes,Date,Time,rainfall(mm),Areal coverage",
#'              "2020,1,1,0,01/01/2020,00:00,0.2,100",
#'              "2020,1,1,15,01/01/2020,00:15,0.4,100"), file)
#' read_hyrad(file)
#' @export
read_hyrad <- function(path, id = NULL) {
  if (!is.character(path) || length(path) != 1L || !file.exists(path)) {
    stop("There is no file at ", path, call. = FALSE)
  }
  top <- readLines(path, n = 200L, warn = FALSE)
  at <- grep("Year,Month,Day,Minutes,Date,Time,", gsub("[\" ]", "", top), ignore.case = TRUE,
             useBytes = TRUE)[1L]
  if (is.na(at)) {
    stop("This is not a HYRAD export: it has no headings Year,Month,Day,Minutes,Date,Time.",
         call. = FALSE)
  }
  heading <- tolower(gsub("[\" ]", "", strsplit(top[at], ",", fixed = TRUE)[[1L]]))
  kind <- c(rainfall = grep("^rainfall", heading)[1L], pe = grep("^evaporation", heading)[1L])
  if (sum(!is.na(kind)) != 1L) {
    stop("The file must have one column of rainfall(mm) or of evaporation(mmpday).", call. = FALSE)
  }
  parameter <- names(kind)[!is.na(kind)]
  unit <- heading[kind[[parameter]]]
  if (!unit %in% c("rainfall(mm)", "evaporation(mmpday)")) {
    stop("The file's values are ", unit, ", not rainfall(mm) or evaporation(mmpday).",
         call. = FALSE)
  }
  raw <- data.table::fread(path, skip = at, header = FALSE, sep = ",", fill = TRUE,
                           colClasses = "character", na.strings = c("", "NA"))
  if (!nrow(raw)) stop("The file has headings and no data.", call. = FALSE)
  column <- function(name) trimws(raw[[match(name, heading)]])
  if ("id" %in% heading) {
    ids <- column("id")
    if (is.null(id) && length(unique(ids)) > 1L) {
      stop("The file has more than one catchment. Give the `id` of one: ",
           paste(utils::head(unique(ids), 10L), collapse = ", "), call. = FALSE)
    }
    if (!is.null(id)) raw <- raw[ids %in% id]
    if (!nrow(raw)) stop("The file has no catchment ", id, ".", call. = FALSE)
  }
  time <- as.POSIXct(paste(column("year"), column("month"), column("day"),
                           substr(column("time"), 1L, 5L)), format = "%Y %m %d %H:%M", tz = "UTC")
  if (anyNA(time)) {
    stop(sum(is.na(time)), " of the file's times could not be read; the first is on line ",
         at + which(is.na(time))[1L], ".", call. = FALSE)
  }
  number <- function(x) suppressWarnings(as.numeric(x))
  value <- number(trimws(raw[[kind[[parameter]]]]))
  value[value < 0] <- NA_real_
  out <- data.table::data.table(dateTime = time, value = value)
  covered <- grep("^arealcoverage", heading)[1L]
  if (!is.na(covered)) data.table::set(out, j = "coverage", value = number(raw[[covered]]))
  data.table::setorderv(out, "dateTime")
  twice <- duplicated(out$dateTime)
  if (any(twice)) {
    warning(sum(twice), " times are in the file more than once. The first of each is kept.",
            call. = FALSE)
    out <- out[!twice]
  }
  if (parameter == "pe" && nrow(out) > 1L) {
    step_days <- stats::median(diff(as.numeric(out$dateTime))) / 86400
    data.table::set(out, j = "value", value = out$value * step_days)
  }
  reach.utils::hydro_series(out, parameter, source = list(file = path, system = "HYRAD"))
}
