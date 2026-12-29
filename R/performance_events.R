# ============================================================
# Tool:        performance_events
# Description: The ranked events used to test forecast models: read them from the performance
#              testing table, and fetch the 15-minute record around each from the EA Hydrology API
# Flode Module: reach.io
# Author:      reach.io contributors
# Created:     2026-12-29
# Tier:        1
# Inputs:      The performance testing table (PT_raw_data.csv), or any table of peaks
# Outputs:     data.tables of events and readings; CSV files for PDM for PCs
# Dependencies: data.table
# ============================================================

#' Read the performance testing events
#'
#' Reads the ranked flow and level events from the performance testing table, `PT_raw_data.csv`. The
#' table repeats each event for every forecast tested; each comes back once.
#'
#' The file needs the columns `WISKI`, `Location`, `Type` (`Flow` or `Stage`), `EventID` (the rank,
#' 1 for the largest), `Datetime_obs` (day first, or `YYYY-MM-DD`) and `Obs` (the observed peak).
#' Others are ignored.
#'
#' Site numbers are matched without their leading zeros, as a spreadsheet drops them. `site_id` is
#' as you gave it in `sites`, so give them in full if you mean to fetch data next.
#'
#' @param path The CSV file.
#' @param sites WISKI site numbers to keep, as text. `NULL` keeps every site. A site with no events
#'   is named in a warning.
#' @param type `"flow"` or `"level"`. The file calls level `Stage`.
#' @param n How many events to keep for each site, largest first. `NULL` keeps them all.
#' @param tz Time zone of the file's times. They are taken as GMT.
#'
#' @return A `data.table`, one row for each event: `site_id`, `location`, `type`, `event` (its
#'   rank), `time` (UTC) and `value` (m3/s or m).
#'
#' @seealso [download_event_data()] for the record around each event;
#'   `reach.viz::plot_event_season()` for when in the year they came.
#'
#' @examples
#' file <- tempfile(fileext = ".csv")
#' writeLines(c("WISKI,Location,Type,EventID,Datetime_obs,Obs,Lead",
#'              "1234,River Made-up,Flow,1,24/12/2013 06:15,41.2,2",
#'              "1234,River Made-up,Flow,1,24/12/2013 06:15,41.2,6",
#'              "1234,River Made-up,Flow,2,05/02/2014 18:00,37.9,2"), file)
#' read_performance_events(file, sites = "001234", type = "flow")
#' @export
read_performance_events <- function(path, sites = NULL, type = c("flow", "level"), n = NULL,
                                    tz = "GMT") {
  type <- match.arg(type)
  if (!is.null(n) && (!is.numeric(n) || length(n) != 1L || is.na(n) || n < 1 || n != floor(n))) {
    stop("`n` must be a whole number of at least 1.", call. = FALSE)
  }
  if (!is.null(sites) && !is.character(sites)) {
    stop("`sites` must be text, so that a leading zero is kept.", call. = FALSE)
  }
  if (!file.exists(path)) stop("There is no file at ", path, call. = FALSE)
  raw <- data.table::fread(path, colClasses = "character", na.strings = c("", "NA"))
  needed <- c("WISKI", "Location", "Type", "EventID", "Datetime_obs", "Obs")
  absent <- setdiff(needed, names(raw))
  if (length(absent)) {
    stop("The file has no column ", paste(absent, collapse = ", "), ".", call. = FALSE)
  }

  in_file <- .bare_site(raw$WISKI)
  kind <- c(flow = "flow", stage = "level", level = "level")[tolower(trimws(raw$Type))]
  keep <- !is.na(kind) & kind == type & !is.na(in_file)
  site <- trimws(raw$WISKI)
  if (!is.null(sites)) {
    place <- match(in_file, .bare_site(sites))
    keep <- keep & !is.na(place)
    site <- sites[place]
  }
  raw <- raw[keep]
  events <- unique(data.table::data.table(
    site_id = site[keep], location = trimws(raw$Location), type = rep(type, nrow(raw)),
    event = .as_number(raw$EventID, "EventID"),
    time = .read_event_time(raw$Datetime_obs, tz), value = .as_number(raw$Obs, "Obs")
  ))
  none <- setdiff(sites, events$site_id)
  if (length(none)) {
    warning("No ", type, " events for site ", paste(none, collapse = ", "), ".", call. = FALSE)
  }
  if (!is.null(sites)) {
    data.table::setorderv(events[, .order := match(site_id, sites)], c(".order", "event"))
    events[, .order := NULL]
  } else {
    data.table::setorderv(events, c("site_id", "event"))
  }
  twice <- unique(events$site_id[duplicated(events, by = c("site_id", "event"))])
  if (length(twice)) {
    warning("The file gives more than one peak for the same event at site ",
            paste(twice, collapse = ", "), ". All are kept.", call. = FALSE)
  }
  if (!is.null(n)) events <- events[event <= n]
  events[]
}

#' Fetch the record around each event
#'
#' Fetches the 15-minute flow or level from the EA Hydrology API for a window either side of each
#' peak, and can write a file for each in the layout PDM for PCs reads.
#'
#' A site that is not on the API, or has no 15-minute record there, is named in a warning and left
#' out. So is an event with no readings in its window, which may be older than the record.
#'
#' @param events A table from [read_performance_events()], or any with columns `site_id` (WISKI
#'   number), `type` (`"flow"` or `"level"`), `event` and `time` (POSIXct).
#' @param hours Hours to fetch either side of each peak.
#' @param out_dir A folder to write a CSV to for each event, made if it is not there. `NULL` writes
#'   none. A file is named by its site, type, rank and date, and replaces one of the same name.
#'
#' @return A `data.table` of readings: `site_id`, `type`, `event`, `peak_time`, `dateTime`, `value`
#'   and `quality`. With `out_dir`, attribute `files` holds the paths written.
#'
#' @seealso [read_performance_events()], [format_for_pdm()]
#'
#' @examples
#' \dontrun{
#' events <- read_performance_events("PT_raw_data.csv", sites = "405553", type = "level", n = 10)
#' readings <- download_event_data(events, hours = 72, out_dir = "events")
#' }
#' @export
download_event_data <- function(events, hours = 72, out_dir = NULL) {
  if (!is.data.frame(events) || !all(c("site_id", "type", "event", "time") %in% names(events))) {
    stop("`events` must have the columns site_id, type, event and time.", call. = FALSE)
  }
  if (!nrow(events)) stop("`events` has no rows.", call. = FALSE)
  if (!inherits(events$time, "POSIXct") || anyNA(events$time)) {
    stop("`events$time` must be POSIXct, with none missing.", call. = FALSE)
  }
  if (!all(events$type %in% c("flow", "level"))) {
    stop("`events$type` must be \"flow\" or \"level\".", call. = FALSE)
  }
  if (!is.numeric(hours) || length(hours) != 1L || !is.finite(hours) || hours <= 0) {
    stop("`hours` must be a number above 0.", call. = FALSE)
  }

  series <- unique(data.table::data.table(site_id = as.character(events$site_id),
                                          type = as.character(events$type)))
  measure <- vapply(seq_len(nrow(series)), function(i) {
    .event_measure(series$site_id[i], series$type[i])
  }, character(1L))
  if (all(is.na(measure))) stop("None of the sites has a record to fetch.", call. = FALSE)
  notation <- measure[match(paste(events$site_id, events$type),
                            paste(series$site_id, series$type))]

  empty <- character()
  files <- character()
  readings <- list()
  for (i in which(!is.na(notation))) {
    peak <- events$time[i]
    from <- peak - 3600 * hours
    to <- peak + 3600 * hours
    # The API works in whole days, and leaves out the last.
    got <- fetch_readings(notation[i], format(from, "%Y-%m-%d", tz = "UTC"),
                          format(to + 86400, "%Y-%m-%d", tz = "UTC"))
    .pace()
    if (nrow(got)) got <- got[which(got$dateTime >= from & got$dateTime <= to)]
    name <- paste(events$site_id[i], "event", events$event[i])
    if (!nrow(got)) {
      empty <- c(empty, name)
      next
    }
    data.table::setorderv(got, "dateTime")
    readings[[length(readings) + 1L]] <- data.table::data.table(
      site_id = as.character(events$site_id[i]), type = as.character(events$type[i]),
      event = events$event[i], peak_time = peak, dateTime = got$dateTime, value = got$value,
      quality = if ("quality" %in% names(got)) got$quality else NA_character_
    )
    if (!is.null(out_dir)) {
      dir.create(out_dir, recursive = TRUE, showWarnings = FALSE)
      file <- file.path(out_dir, sprintf(
        "%s_%s_event%s_%s.csv", gsub("[^A-Za-z0-9_-]", "-", events$site_id[i]), events$type[i],
        events$event[i], format(peak, "%Y-%m-%d", tz = "UTC")
      ))
      data.table::fwrite(format_for_pdm(got, as.character(events$type[i])), file)
      files <- c(files, file)
    }
  }
  if (length(empty)) {
    warning("No readings around ", paste(empty, collapse = "; "), ".", call. = FALSE)
  }
  out <- data.table::rbindlist(readings)
  if (!is.null(out_dir)) data.table::setattr(out, "files", files)
  out
}

# The one 15-minute series at a site to take an event from, or NA with a warning.
.event_measure <- function(site, type) {
  found <- find_stations(wiski_ids = site)
  .pace()
  if (nrow(found)) {
    found <- found[which(found$parameter == type & found$period == "15min" &
                           found$value_type == "instantaneous")]
  }
  notation <- unique(found$measure_notation)
  if (length(notation) == 1L) return(notation)
  warning("Site ", site, " has ", if (length(notation)) "more than one" else "no",
          " 15-minute ", type, " series on the EA Hydrology API, so its events are left out.",
          call. = FALSE)
  NA_character_
}

.bare_site <- function(x) sub("^0+", "", trimws(x))

.shown <- function(x) if (is.na(x)) "a blank" else paste0("\"", x, "\"")

.as_number <- function(x, column) {
  out <- suppressWarnings(as.numeric(x))
  bad <- which(is.na(out))
  if (length(bad)) {
    stop("Column ", column, " holds ", .shown(x[bad[1L]]), ", which is not a number.",
         call. = FALSE)
  }
  out
}

# Day first, or year first, with or without seconds, and midnight with no time at all.
.read_event_time <- function(x, tz) {
  x <- sub("T", " ", trimws(x), fixed = TRUE)
  day_first <- grepl("^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}( |$)", x)
  year_first <- grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}( |$)", x)
  clock <- ifelse(grepl(" ", x, fixed = TRUE), sub("^[^ ]* ", "", x), "00:00")
  clock <- ifelse(grepl("^[0-9]{1,2}:[0-9]{2}$", clock), paste0(clock, ":00"), clock)
  date <- sub(" .*$", "", x)
  secs <- rep(NA_real_, length(x))
  secs[day_first] <- as.numeric(as.POSIXct(paste(date, clock)[day_first], tz = tz,
                                           format = "%d/%m/%Y %H:%M:%S"))
  secs[year_first] <- as.numeric(as.POSIXct(paste(date, clock)[year_first], tz = tz,
                                            format = "%Y-%m-%d %H:%M:%S"))
  bad <- which(is.na(secs))
  if (length(bad)) {
    stop("Column Datetime_obs holds ", .shown(x[bad[1L]]), ", which is not a date and time.",
         call. = FALSE)
  }
  as.POSIXct(secs, origin = "1970-01-01", tz = "UTC")
}
