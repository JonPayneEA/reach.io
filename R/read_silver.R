# ============================================================
# Tool:        Silver Tier Data Retrieval
# Description: Functions to read QC-flagged data back out of
#              the Silver store. Returns S7 FlodeHydroData objects
#              consistent with Bronze-tier reads so downstream
#              code works unchanged regardless of which tier
#              data comes from.
#
# Functions:
#   read_silver()           — single gauge + data type
#   read_silver_multi()     — multiple gauges, returns named list
#   read_silver_catchment() — all gauges for a catchment via registry
#
# Design notes:
#   - Files are filtered at the year-directory level before reading,
#     reducing I/O without requiring a dplyr dependency.
#   - Quality filtering uses qc_flag: flags ≤ min_quality are kept.
#     NULL min_quality returns all rows including Rejected (flag 4).
#   - The `readings` data.table returned inside the S7 object uses
#     qc_value as `value` (the QC-accepted reading) and retains
#     qc_flag and qc_y_code as additional columns for transparency.
#   - Hard errors (no silent Bronze fallback) when Silver data is
#     absent — callers must be explicit about which tier they want.
#
# Flode Module: flode.io
# Author:      [Hydrometric Data Lead]
# Created:     2026-04-13
# Tier:        2 - Silver, read-only
# Dependencies: data.table, arrow, S7
# ============================================================


# =============================================================================
# Internal helpers
# =============================================================================

# Map a framework data_type code to the parameter name used by series_class().
# A private copy of .data_type_to_param_b() in read_bronze.R, kept separate so
# the two readers stay independent. Only types that have an S7 class are mapped;
# other valid store codes (SM, SWE, PE) are rejected here, before any file I/O.
#' @noRd
.data_type_to_param <- function(data_type) {
  switch(data_type,
    Q  = "flow",
    H  = "level",
    P  = "rainfall",
    stop(sprintf(
      "No parameter mapping for data_type '%s'. Supported: Q, H, P.",
      data_type
    ))
  )
}

# Infer a period label ("15min", "hourly", "daily") from the median timestep
# gap in a POSIXct vector. Falls back to "15min" for single-row inputs.
# Unlike read_bronze(), which prefers the stored `period` column, the Silver
# reader always infers the period from the data it has returned (after the
# date and quality filters), so a heavily filtered or sparse selection can in
# principle be classed differently from the full series. The median gap, rather
# than the mean, keeps isolated gaps from moving the result.
#' @noRd
.infer_period_silver <- function(timestamps) {
  if (length(timestamps) < 2L) return("15min")
  diffs   <- as.numeric(diff(sort(timestamps)), units = "secs")
  med_sec <- stats::median(diffs, na.rm = TRUE)
  if (med_sec <= 900)   return("15min")
  if (med_sec <= 3600)  return("hourly")
  "daily"
}

# Build a readings data.table conforming to the FlodeHydroData validator:
#   required columns: dateTime (POSIXct), date (Date), value (numeric),
#                     measure_notation (character)
# Extra Silver columns (qc_flag, qc_y_code, raw_value, etc.) are appended
# so the caller retains full QC transparency.
#' @noRd
.build_silver_readings <- function(dt) {
  readings <- data.table::data.table(
    dateTime         = dt$timestamp,
    date             = as.Date(dt$timestamp),
    # qc_value is NA where the flag is Rejected (4), so with min_quality = NULL
    # a rejected row has NA `value` but still carries its observation in raw_value
    value            = dt$qc_value,      # QC-accepted value is the primary reading
    # As in Bronze, the dataset_id stands in for the API measure notation
    measure_notation = dt$dataset_id,
    raw_value        = dt$value,         # original observed value preserved
    supplier_flag    = dt$supplier_flag,
    site_id          = dt$site_id,
    qc_flag          = dt$qc_flag,
    qc_flagged_at    = dt$qc_flagged_at
  )
  # Attach qc_y_code if present (Flow/Q data) — NA for other data types
  readings[, qc_y_code := if ("qc_y_code" %in% names(dt))
             dt$qc_y_code
           else
             NA_integer_]
  readings
}

# Count readings by flag, in words: "3 Suspect, 1 Rejected". A flag of NA, or one
# outside 1 to 4, counts as no flag.
#' @noRd
.count_flags <- function(flags) {
  labels <- c("Good", "Estimated", "Suspect", "Rejected")
  n      <- c(tabulate(match(flags, 1:4), nbins = 4L), sum(!flags %in% 1:4))
  text   <- paste(format(n, big.mark = ",", trim = TRUE), c(labels, "with no flag"))
  paste(text[n > 0L], collapse = ", ")
}

# Whole-name pattern for one gauge and data type, capturing supplier (1), trace
# with its leading underscore (2) and received date (3). Supplier codes hold no
# underscore.
.silver_file_pattern <- function(gauge_id, data_type) {
  sprintf("^([^_]+)_%s_%s(_.+)?_([0-9]{8})\\.parquet$",
          .re_escape(gauge_id), .re_escape(data_type))
}

# Reduce a gauge's files to one series, oldest received first. As in
# read_bronze(), several series (WISKI traces, or two suppliers) are never
# pooled: the call stops and lists them unless `trace` / `supplier_code` choose.
.pick_silver_series <- function(files, gauge_id, data_type,
                                trace = NULL, supplier_code = NULL) {
  pat      <- .silver_file_pattern(gauge_id, data_type)
  supplier <- sub(pat, "\\1", basename(files))
  traces   <- sub("^_", "", sub(pat, "\\2", basename(files)))
  received <- sub(pat, "\\3", basename(files))

  keep <- rep(TRUE, length(files))
  if (!is.null(trace))         keep <- keep & traces == trace
  if (!is.null(supplier_code)) keep <- keep & supplier == supplier_code

  series <- unique(sprintf("supplier '%s', trace '%s'", supplier, traces)[
    if (any(keep)) keep else rep(TRUE, length(files))
  ])
  if (!any(keep))
    stop(sprintf("No Silver series for gauge '%s' / '%s' matches. Stored: %s.",
                 gauge_id, data_type, paste(series, collapse = "; ")), call. = FALSE)
  if (length(series) > 1L)
    stop(sprintf(paste0("Gauge '%s' / '%s' holds several series in Silver (%s).",
                        " Choose one with `trace` or `supplier_code`."),
                 gauge_id, data_type, paste(series, collapse = "; ")), call. = FALSE)

  files <- files[keep]
  files[order(received[keep], files)]
}

# Find all Silver Parquet files for a gauge + data_type, optionally filtering
# to a year range derived from the start/end dates.
# Silver paths are silver/<category>/<data_type>/<YYYY>/<dataset_id>.parquet
# (no supplier level), so every category's, supplier's and trace's files for this
# gauge and data type are returned. .pick_silver_series() then chooses one series.
#' @noRd
.locate_silver_files <- function(root, gauge_id, data_type,
                                 start = NULL, end = NULL) {
  silver_root <- file.path(root, "silver")
  if (!dir.exists(silver_root))
    stop(sprintf("No Silver store found at: %s", silver_root))

  # -- Find data type directories ----------------------------------------------
  # Locate all data_type subdirectories (may be under multiple categories)
  # Found by walking the tree and matching a directory named exactly e.g. "Q"
  # (either path separator, for Windows), since the category level is unknown.
  all_dirs <- list.dirs(silver_root, recursive = TRUE, full.names = TRUE)
  dt_dirs  <- all_dirs[grepl(
    paste0("[/\\\\]", data_type, "$"), all_dirs
  )]

  if (length(dt_dirs) == 0L)
    stop(sprintf(
      "No Silver data found for data type '%s'. Has any Bronze data been promoted?",
      data_type
    ))

  # -- Narrow by year ----------------------------------------------------------
  # Narrow to year subdirectories matching the date range
  # promote_to_silver() files Silver by observation year (as Bronze is), so the
  # year directories can be chosen from start/end. Files written by older
  # versions used the received year and may be missed by a date-range read;
  # re-promote them. This is a coarse pre-filter only; exact bounds are applied
  # to the rows in read_silver(). Non-numeric directory names are dropped when a
  # range is given.
  year_dirs <- unlist(lapply(dt_dirs, function(d) {
    yd <- list.dirs(d, recursive = FALSE, full.names = TRUE)
    if (!is.null(start) || !is.null(end)) {
      years <- suppressWarnings(as.integer(basename(yd)))
      lo    <- if (!is.null(start)) as.integer(format(as.Date(start), "%Y")) else -Inf
      hi    <- if (!is.null(end))   as.integer(format(as.Date(end),   "%Y")) else  Inf
      yd    <- yd[!is.na(years) & years >= lo & years <= hi]
    }
    yd
  }))

  if (length(year_dirs) == 0L)
    stop(sprintf(
      "No Silver files for gauge '%s' / '%s' in the requested date range.",
      gauge_id, data_type
    ))

  # -- Match the gauge ---------------------------------------------------------
  # <supplier>_<gauge>_<type>[_<trace>]_<YYYYMMDD>.parquet, matched whole, so
  # gauge "w1TH" does not pick up "1903_w1TH"
  files <- list.files(year_dirs, pattern = .silver_file_pattern(gauge_id, data_type),
                      full.names = TRUE, recursive = FALSE)

  if (length(files) == 0L)
    stop(sprintf(
      paste0("No Silver data found for gauge '%s', data type '%s'. ",
             "Has promote_to_silver() been run for this gauge?"),
      gauge_id, data_type
    ))

  files
}


# =============================================================================
# -- read_silver() --
# =============================================================================

#' Read QC-flagged data for a single gauge from the Silver store
#'
#' Locates all Silver Parquet files for the specified gauge and data type,
#' applies optional date and quality filters, and returns an S7 `FlodeHydroData`
#' object consistent with the output of [download_hydrology()].
#'
#' The primary `value` column in `@readings` is `qc_value` (the QC-accepted
#' reading). The original observed `value` is retained as `raw_value`.
#' `qc_flag` and `qc_y_code` are always present in `@readings` so callers
#' can apply their own thresholds if needed.
#'
#' @details
#' Processing order: the data type is validated, matching files are located
#' (narrowed by the year directories implied by `start` and `end`), read and
#' combined, trimmed to the exact `start`/`end` window, filtered on
#' `qc_flag`, sorted by time, and wrapped in the S7 class. Files that cannot be
#' read are skipped with a warning; an error is raised if no file can be read or
#' if a filter leaves no rows. There is no fallback to Bronze: if Silver is
#' absent the call stops, and the message points to [promote_to_silver()].
#'
#' `end` is inclusive (a bare date covers the whole day, in UTC), unlike the
#' exclusive `to_date`/`end_date` arguments of [download_hydrology()],
#' [run_backfill()] and [run_incremental()].
#'
#' The quality filter keeps rows with `qc_flag <= min_quality`, so rows with a
#' missing flag are dropped whenever a threshold is set. A message gives the
#' number of readings left out, by flag; those times are gaps in the series
#' returned. `qc_value` is `NA` for
#' Rejected rows, so with `min_quality = NULL` those rows have an `NA` `value`
#' and the observation survives only in `raw_value`.
#'
#' If a series was received and promoted more than once, each time appears once,
#' from the latest copy, as in [read_bronze()]. The latest copy is chosen before
#' the quality filter, so a reading it rejects does not come back from an older
#' one. Files are matched on the gauge ID and data type across all categories. A
#' gauge that holds several series, from two WISKI traces or two suppliers, stops
#' with an error that lists them until you choose one. The S7
#' class is chosen from the median timestep of the rows returned (15-minute or
#' daily); for any other period a warning is issued and the plain `readings`
#' `data.table` is returned instead of an S7 object. `cols` only chooses among
#' the columns listed under Value; unknown names are ignored, and `dateTime`,
#' `date`, `value` and `measure_notation` are always kept.
#'
#' @param root Character. Root of the data store (the directory containing
#'   `silver/`).
#' @param gauge_id Character. Site identifier (as used in `site_id` and
#'   the `dataset_id` embedded in file names).
#' @param data_type Character. Framework data type code: `"Q"` (flow),
#'   `"H"` (stage/level), or `"P"` (rainfall).
#' @param start Date, POSIXct or character (`"YYYY-MM-DD"` or
#'   `"YYYY-MM-DD HH:MM:SS"`) or `NULL`. Earliest timestamp to include (a bare
#'   date means midnight UTC). `NULL` reads from the beginning of the record.
#' @param end Date, POSIXct or character or `NULL`. Latest timestamp to include;
#'   a bare date includes the whole of that day. `NULL` reads to the end of the
#'   record.
#' @param min_quality Integer or `NULL`. Maximum `qc_flag` value to include.
#'   `1` = Good only; `2` = Good + Estimated; `3` = Good + Estimated +
#'   Suspect; `NULL` = all flags including Rejected (4). Default `1L`.
#' @param cols Character vector or `NULL`. Additional columns from the Silver
#'   schema to include in `@readings` beyond the defaults. `NULL` returns all
#'   columns.
#' @param trace,supplier_code Character or `NULL`. Which series to read, where the
#'   gauge holds several of the data type. `trace = ""` is the series with no
#'   trace.
#' @param period Character or `NULL`. Keep only readings stored at this
#'   resolution, such as `"15min"` or `"daily"`. Needed only where a store holds
#'   both as one series.
#'
#' @return An S7 object of the appropriate `FlodeHydroData` subclass
#'   ([reach.utils::FlodeFlow_15min], [reach.utils::FlodeLevel_15min],
#'   [reach.utils::FlodeRainfall_15min], [reach.utils::FlodeFlow_Daily], etc.),
#'   depending on the data type and observed timestep. The `@readings`
#'   slot is a `data.table` containing `dateTime`, `date`, `value`
#'   (`qc_value`), `measure_notation`, `raw_value`, `supplier_flag`,
#'   `site_id`, `qc_flag`, `qc_y_code`, and `qc_flagged_at`.
#'
#' @export
#'
#' @examples
#' \dontrun{
#' # Good-only 15-min flow for gauge 39001
#' obj <- read_silver("data/hydro", "39001", "Q",
#'                    start = "2024-01-01", end = "2024-12-31")
#'
#' # Include Suspect readings too
#' obj <- read_silver("data/hydro", "39001", "Q", min_quality = 3L)
#'
#' # All flags (including Rejected) for diagnostics
#' obj <- read_silver("data/hydro", "39001", "Q", min_quality = NULL)
#' }
read_silver <- function(root, gauge_id, data_type,
                        start       = NULL,
                        end         = NULL,
                        min_quality = 1L,
                        cols        = NULL,
                        trace         = NULL,
                        supplier_code = NULL,
                        period        = NULL) {

  # -- Locate files ------------------------------------------------------------
  # Validate the data type before touching the file system
  param <- .data_type_to_param(data_type)

  files <- .locate_silver_files(root, gauge_id, data_type, start, end)
  files <- .pick_silver_series(files, gauge_id, data_type, trace, supplier_code)

  # -- Read and combine files --------------------------------------------------
  # Read and combine all relevant files
  # A damaged file warns and is skipped; only if nothing is readable is it an error
  dt_list <- lapply(files, function(f) {
    tryCatch(
      data.table::as.data.table(.read_parquet(f)),
      error = function(e) {
        warning(sprintf("Could not read Silver file: %s\n  %s", f,
                        conditionMessage(e)), call. = FALSE)
        NULL
      }
    )
  })
  dt <- data.table::rbindlist(Filter(Negate(is.null), dt_list))

  if (nrow(dt) == 0L)
    stop(sprintf("No data could be read for gauge '%s' / '%s'.",
                 gauge_id, data_type))

  # -- One resolution, one row for each time -----------------------------------
  # A series received and promoted again has a file for each receipt. Files are
  # oldest received first, so the last row for a time is the latest. This comes
  # before the quality filter: a reading rejected in the latest copy must not
  # come back from an older one.
  dt <- .one_period(dt, period, gauge_id, data_type)
  dt <- unique(dt, by = "timestamp", fromLast = TRUE)

  # -- Date and quality filters ------------------------------------------------
  # Post-filter by exact timestamp bounds (year-level filtering was approximate)
  # .bound_posixct() makes a bare-date `end` run to the end of that day (inclusive)
  if (!is.null(start)) {
    lo <- .bound_posixct(start, "start")
    dt <- dt[dt$timestamp >= lo]
  }
  if (!is.null(end)) {
    hi <- .bound_posixct(end, "end")
    dt <- dt[dt$timestamp <= hi]
  }

  if (nrow(dt) == 0L)
    stop(sprintf("No Silver data for gauge '%s' / '%s' in the requested date range.",
                 gauge_id, data_type))

  # Quality filter
  # `min_quality` is an argument, not a Silver column, so using it inside dt[...]
  # is safe; the comparison also drops rows whose qc_flag is NA. Whatever it
  # leaves out is reported, because those times are gaps in the series returned
  if (!is.null(min_quality)) {
    flags <- dt$qc_flag
    dt    <- dt[qc_flag <= as.integer(min_quality)]
    out   <- flags[is.na(flags) | flags > as.integer(min_quality)]

    if (nrow(dt) == 0L)
      stop(sprintf(
        paste0("No Silver data for gauge '%s' / '%s' passes the quality filter",
               " (min_quality = %s). Left out: %s."),
        gauge_id, data_type, as.character(min_quality), .count_flags(out)
      ))

    if (length(out) > 0L)
      message(sprintf(
        paste("Gauge %s (%s): left out %s of %s readings (%s).",
              "Set `min_quality` to keep more."),
        gauge_id, data_type, format(length(out), big.mark = ","),
        format(length(flags), big.mark = ","), .count_flags(out)
      ))
  }

  data.table::setorder(dt, site_id, timestamp)

  # -- Build the S7 object -----------------------------------------------------
  # Build FlodeHydroData-compatible readings
  readings <- .build_silver_readings(dt)

  # Column subset (always keep the required FlodeHydroData columns)
  # The subset is applied to `readings` (not the raw Silver table) and before the
  # class is built, so the validator only ever sees the required columns plus
  # the requested extras. intersect() silently ignores names that do not exist.
  if (!is.null(cols)) {
    required_cols <- c("dateTime", "date", "value", "measure_notation")
    keep          <- unique(c(required_cols, cols))
    keep          <- intersect(keep, names(readings))
    readings      <- readings[, .SD, .SDcols = keep]
  }

  # Resolve S7 class
  period <- .infer_period_silver(dt$timestamp)
  cls    <- series_class(param, period)

  # series_class() has no entry for some periods (e.g. "hourly"); return the bare
  # readings with a warning instead of failing
  if (is.null(cls)) {
    warning(sprintf(
      "No S7 class for parameter '%s', period '%s'. Returning data.table.",
      param, period
    ), call. = FALSE)
    return(readings)
  }

  cls(
    readings  = readings,
    from_date = format(min(dt$timestamp), "%Y-%m-%d"),
    to_date   = format(max(dt$timestamp), "%Y-%m-%d")
  )
}


# =============================================================================
# -- read_silver_multi() --
# =============================================================================

#' Read Silver data for multiple gauges
#'
#' Calls [read_silver()] for each supplied `gauge_id` and returns the results
#' as a named list. Gauges that fail (e.g. no Silver data exists) are
#' skipped with a warning rather than stopping the whole call.
#'
#' @details
#' Gauges are read sequentially with identical arguments, so one `start`,
#' `end` and `min_quality` applies to all of them. Every failure, including a
#' gauge whose rows all fail the quality filter, becomes a warning, so compare
#' `names(result)` with `gauge_ids` to see what was skipped. If every gauge
#' fails the result is an empty list rather than an error; only an empty
#' `gauge_ids` stops the call. For raw, un-flagged data use
#' [read_bronze_multi()].
#'
#' @param root Character. Root of the data store.
#' @param gauge_ids Character vector. One or more site identifiers.
#' @param data_type Character. Framework data type code (`"Q"`, `"H"`,
#'   `"P"`).
#' @param ... Additional arguments passed to [read_silver()] (e.g. `start`,
#'   `end`, `min_quality`).
#'
#' @return A named list of S7 `FlodeHydroData` objects, one per successfully read
#'   gauge. Names match `gauge_ids`. Gauges with no data are omitted.
#'
#' @export
#'
#' @examples
#' \dontrun{
#' objs <- read_silver_multi("data/hydro", c("39001", "39002"), "Q",
#'                           start = "2024-01-01", min_quality = 3L)
#' objs[["39001"]]
#' }
read_silver_multi <- function(root, gauge_ids, data_type, ...) {
  if (length(gauge_ids) == 0L)
    stop("`gauge_ids` must contain at least one gauge identifier.")

  # Pre-named list so each result is stored under its gauge ID; a failed gauge
  # assigns NULL, which removes its entry
  results <- vector("list", length(gauge_ids))
  names(results) <- gauge_ids

  # Sequential, so any skip warnings appear in gauge order
  for (gid in gauge_ids) {
    results[[gid]] <- tryCatch(
      read_silver(root, gid, data_type, ...),
      error = function(e) {
        warning(sprintf("Skipping gauge '%s': %s", gid,
                        conditionMessage(e)), call. = FALSE)
        NULL
      }
    )
  }

  # Drop failed gauges
  Filter(Negate(is.null), results)
}


# =============================================================================
# -- read_silver_catchment() --
# =============================================================================

#' Read Silver data for all gauges in a catchment
#'
#' Looks up gauge identifiers for the specified catchment from the gauge
#' registry, then delegates to [read_silver_multi()]. Requires the registry
#' to contain a `catchment_id` column (or equivalent) mapping sites to
#' catchments.
#'
#' @details
#' The registry needs an id column (`site_id`, or `gauge_id` as written by
#' [build_gauge_registry()]) and the catchment column named by `catchment_col`;
#' with the default `"catchment_id"`, a registry that has `catchment` instead
#' (again as [build_gauge_registry()] writes it) is accepted. A gauge appears
#' once per data type in the registry, so ids are de-duplicated. Gauges are
#' matched on exact equality with `catchment_id`; the registry's `data_type`
#' and `category` are not consulted, so the single `data_type` you pass is
#' requested for every gauge. A catchment
#' with no gauges in the registry is an error, whereas gauges that have no
#' Silver data are skipped with a warning (see [read_silver_multi()]).
#'
#' @param root Character. Root of the data store.
#' @param catchment_id Character. Catchment identifier to filter the registry
#'   on.
#' @param data_type Character. Framework data type code.
#' @param registry A `data.table` or `data.frame` with an id column
#'   (`site_id` or `gauge_id`) and a catchment column (`catchment_id`, or
#'   `catchment`). Typically the output of [build_gauge_registry()].
#' @param catchment_col Character. Column name in `registry` that holds
#'   catchment identifiers. Default `"catchment_id"`.
#' @param ... Additional arguments passed to [read_silver_multi()].
#'
#' @return A named list of S7 `FlodeHydroData` objects, one per gauge in the
#'   catchment that has Silver data.
#'
#' @export
#'
#' @examples
#' \dontrun{
#' reg  <- build_gauge_registry("gauges.csv")
#' objs <- read_silver_catchment("data/hydro", "Thames_Upper", "Q",
#'                               registry = reg)
#' }
read_silver_catchment <- function(root, catchment_id, data_type,
                                  registry,
                                  catchment_col = "catchment_id",
                                  ...) {
  # Registry shape checks and the catchment match live in one shared helper
  # (see .gauges_in_catchment() in package.R)
  gauge_ids <- .gauges_in_catchment(registry, catchment_id, catchment_col)

  if (length(gauge_ids) == 0L)
    stop(sprintf("No gauges found in registry for catchment '%s'.",
                 catchment_id))

  read_silver_multi(root, gauge_ids, data_type, ...)
}
