# ============================================================
# Tool:        Double-mass plot (trial)
# Description: Compares two cumulative series built from Flow,
#              Rainfall, and/or PotEvap S7 objects: volumes
#              (m3, Ml, Gl) or rainfall depth (mm). Intended as a
#              trial utility for water-balance and rainfall
#              consistency checks; longer term this belongs in
#              reach.viz or reach.hydro.
# Author:      JP
# Created:     2026-03-19
# Tier:        2
# Inputs:      Lists of FlodeHydroData / FlodePotEvapData S7 objects
# Outputs:     ggplot2 double-mass plot (plus the aligned data and
#              diagnostics as attributes)
# Dependencies: S7, data.table, ggplot2
# Notes:       Level gauge data is not yet supported (requires
#              rating equations). Every source on both axes must share
#              one temporal resolution: nothing is resampled. The
#              numeric work is in .double_mass_data(), which does not
#              need ggplot2, so it can be tested on its own.
# ============================================================


# -- Internal helpers ---------------------------------------------------------

#' @noRd
.dt_seconds <- function(period_name) {
  switch(period_name,
    daily  = 86400L,
    hourly = 3600L,
    `15min` = 900L,
    stop(sprintf("double_mass_plot: unknown period_name '%s'.", period_name))
  )
}

# Divisor from cubic metres to the requested volume unit. "mm" is a depth, not
# a volume, and is handled separately in .scale_to_volume().
#' @noRd
.unit_divisor <- function(output_units) {
  switch(output_units, m3 = 1, Ml = 1e3, Gl = 1e6,
    stop(sprintf("Unknown output_units '%s'. Must be one of: m3, Ml, Gl, mm.", output_units))
  )
}

#' Cumulative sum treating NA as zero contribution
#'
#' Replacement for \code{cumsum()} that treats \code{NA} values as contributing
#' zero to the running total rather than propagating \code{NA} through all
#' subsequent values. Useful for accumulating rainfall or volume series where
#' missing timesteps should not reset the cumulative total.
#'
#' @param x A numeric vector.
#' @return A numeric vector of the same length as \code{x}.
#' @export
#' @examples
#' cumsum_na(c(1, NA, 3))  # returns c(1, 1, 4)
#' cumsum_na(c(NA, NA))    # returns c(0, 0)
cumsum_na <- function(x) {
  x <- as.numeric(x)
  x[is.na(x)] <- 0
  cumsum(x)
}

# Auto-generate a readable axis label from a list of objects
#' @noRd
.axis_label <- function(data_list, output_units, weights_mode = "absolute") {
  params <- vapply(data_list, function(obj) {
    if (S7::S7_inherits(obj, FlodeHydroData))    obj@parameter
    else if (S7::S7_inherits(obj, FlodePotEvapData)) "pot. evaporation"
    else "unknown"
  }, character(1L))

  unique_params <- unique(params)
  param_str <- paste(unique_params, collapse = " + ")
  n <- length(data_list)
  # Normalised weights give a weighted MEAN; absolute weights a weighted sum
  prefix <- if (n > 1L && weights_mode == "normalised") {
    "Cumulative weighted-mean"
  } else if (n > 1L) {
    "Cumulative weighted"
  } else {
    "Cumulative"
  }
  sprintf("%s %s (%s)", prefix, param_str, output_units)
}

# Is this a depth (mm) source, i.e. rainfall or potential evaporation?
#' @noRd
.is_depth_source <- function(obj) {
  (S7::S7_inherits(obj, FlodeHydroData) && obj@parameter == "rainfall") ||
    S7::S7_inherits(obj, FlodePotEvapData)
}

# Scale one S7 object's readings to output_units, optionally subtracting PE from
# rainfall and optionally blanking readings whose `completeness` is not accepted.
#
# Returns data.table(dateTime, value) where value is in output_units (volume,
# or mm depth). The number of rainfall rows with no PE value is attached as the
# "n_pe_missing" attribute: a missing PE day subtracts 0 mm (see the docs).
#' @noRd
.scale_to_volume <- function(obj, weight, catchment_area_km2,
                             output_units, pe_daily = NULL, completeness = NULL) {

  if (S7::S7_inherits(obj, FlodeHydroData) && obj@parameter == "level") {
    stop(
      "double_mass_plot: level gauge data is not yet supported. ",
      "Convert to flow via a rating equation before passing to this function."
    )
  }

  dt <- data.table::copy(obj@readings)

  # Readings that fail the optional completeness rule count as missing, not as
  # zero. A missing completeness label (NA) is not accepted either.
  if (!is.null(completeness)) {
    if (!"completeness" %in% names(dt)) {
      stop("double_mass_plot: `completeness` was given but a source has no ",
           "`completeness` column.", call. = FALSE)
    }
    data.table::set(dt, j = "value", value = as.numeric(dt[["value"]]))
    rejected <- which(!dt[["completeness"]] %in% completeness)
    data.table::set(dt, i = rejected, j = "value", value = NA_real_)
  }
  dt <- dt[, c("dateTime", "date", "value"), with = FALSE]
  # A reading with no timestamp cannot be placed in the series
  dt <- dt[which(!is.na(dt[["dateTime"]]))]

  is_rainfall <- S7::S7_inherits(obj, FlodeHydroData) && obj@parameter == "rainfall"
  is_pe_obj   <- S7::S7_inherits(obj, FlodePotEvapData)
  is_flow     <- S7::S7_inherits(obj, FlodeHydroData) && obj@parameter == "flow"

  dt_sec <- .dt_seconds(obj@period_name)

  # -- Subtract daily PE from rainfall (distributed evenly across sub-day slots)
  # A day with no PE value subtracts nothing; the count is reported, not hidden.
  n_pe_missing <- 0L
  if (is_rainfall && !is.null(pe_daily)) {
    slots_per_day <- 86400L / dt_sec
    dt <- merge(dt, pe_daily[, c("date", "value"), with = FALSE],
                by = "date", all.x = TRUE, suffixes = c("", ".pe"))
    n_pe_missing <- sum(is.na(dt[["value.pe"]]) & !is.na(dt[["value"]]))
    pe_slot <- data.table::fifelse(is.na(dt[["value.pe"]]), 0, dt[["value.pe"]] / slots_per_day)
    data.table::set(dt, j = "value", value = dt[["value"]] - pe_slot)
    data.table::set(dt, j = "value.pe", value = NULL)
  }

  # -- Apply scale factor
  # Depth (mm): used as is, so no catchment area is needed.
  # Rainfall / PE to volume: 1 mm over 1 km2 = 1e-3 m x 1e6 m2 = 1 000 m3 = 1 Ml
  # Flow (m3/s): volume = mean_rate x timestep_seconds
  if (output_units == "mm") {
    if (!(is_rainfall || is_pe_obj)) {
      stop(
        "double_mass_plot: output_units = \"mm\" is a rainfall depth and only ",
        "applies to rainfall and potential evaporation sources. Use m3, Ml or Gl ",
        "for flow.", call. = FALSE
      )
    }
    factor <- weight
  } else if (is_rainfall || is_pe_obj) {
    if (is.null(catchment_area_km2)) {
      stop(
        "double_mass_plot: `catchment_area_km2` must be provided for ",
        "rainfall and potential evaporation sources."
      )
    }
    factor <- weight * catchment_area_km2 * 1e3 / .unit_divisor(output_units)
  } else if (is_flow) {
    factor <- weight * dt_sec / .unit_divisor(output_units)
  } else {
    stop("double_mass_plot: unrecognised object class '", class(obj)[1L], "'.")
  }

  data.table::set(dt, j = "value", value = dt[["value"]] * factor)
  out <- dt[, c("dateTime", "value"), with = FALSE]
  attr(out, "n_pe_missing") <- n_pe_missing
  out
}

# Combine a list of sources into one series per timestamp.
#
# `weights` are applied per source after scaling. A source is PRESENT at a
# timestamp when it has a row there and its value is not NA (and passes the
# optional completeness rule). `missing` says what to do when a timestamp does
# not have every source present:
#   complete    value only where all sources are present; other timestamps are
#               removed from the series
#   propagate   incomplete timestamps are kept with value NA
#   renormalise weighted mean of the sources present, weights rescaled to sum to
#               one (requires normalised weights, enforced by the caller)
#   legacy      the old behaviour: missing contributes 0 (all missing gives 0)
#
# Returns list(series = data.table(dateTime, value, n_used), n_union,
# n_incomplete, n_pe_missing).
#' @noRd
.combine_series <- function(data_list, weights, catchment_area_km2,
                            output_units, pe_daily,
                            missing = "complete", completeness = NULL) {

  k <- length(data_list)

  scaled <- lapply(data_list, function(obj) {
    .scale_to_volume(obj, 1, catchment_area_km2, output_units, pe_daily, completeness)
  })
  n_pe_missing <- sum(vapply(scaled, function(d) as.integer(attr(d, "n_pe_missing")),
                             integer(1L)))
  vcols  <- paste0("v", seq_len(k))
  scaled <- Map(function(dt, nm) {
    data.table::setnames(dt, "value", nm)
    dt
  }, scaled, vcols)

  # Outer join on dateTime: a timestamp absent from a source shows as NA there
  merged <- Reduce(function(a, b) merge(a, b, by = "dateTime", all = TRUE), scaled)

  vals    <- as.matrix(merged[, vcols, with = FALSE])
  weighted <- sweep(vals, 2L, weights, "*")
  present <- !is.na(vals)
  n_used  <- as.integer(rowSums(present))

  value <- switch(missing,
    legacy = rowSums(weighted, na.rm = TRUE),
    renormalise = {
      available <- as.vector(present %*% weights)
      data.table::fifelse(available > 0, rowSums(weighted, na.rm = TRUE) / available,
                          NA_real_)
    },
    # complete / propagate: rowSums() without na.rm is NA if any source is missing
    rowSums(weighted)
  )

  out <- data.table::data.table(dateTime = merged[["dateTime"]],
                                value    = as.numeric(value),
                                n_used   = n_used)
  data.table::setorder(out, dateTime)
  incomplete <- out[["n_used"]] < k
  if (missing == "complete") out <- out[which(!incomplete)]

  list(series = out, n_union = length(incomplete), n_incomplete = sum(incomplete),
       n_pe_missing = n_pe_missing)
}

# Validate one weights argument and, in "normalised" mode, scale to sum 1.
#' @noRd
.check_weights <- function(w, n, mode, arg, data_arg) {
  if (is.null(w)) w <- rep(1, n)
  if (!is.numeric(w) || length(w) != n) {
    stop(sprintf("`%s` must be a numeric vector with the same length as `%s` (%d).",
                 arg, data_arg, n), call. = FALSE)
  }
  if (any(!is.finite(w))) {
    stop(sprintf("`%s` must not contain NA, NaN or infinite values.", arg), call. = FALSE)
  }
  if (mode == "normalised") {
    if (any(w < 0)) {
      stop(sprintf("`%s` must not be negative when weights_mode = \"normalised\".", arg),
           call. = FALSE)
    }
    if (sum(w) == 0) {
      stop(sprintf("`%s` sums to zero, so it cannot be normalised.", arg), call. = FALSE)
    }
    w <- w / sum(w)
  }
  as.numeric(w)
}

# Number of timestamps off the source's own grid. 15-min and hourly series are
# judged against the absolute grid (UTC); a daily series has no fixed clock
# time (a rainfall day can start at 09:00), so it is judged against its modal
# time of day.
#' @noRd
.n_offgrid <- function(ts, period_name) {
  secs <- as.numeric(ts)
  secs <- secs[!is.na(secs)]
  if (length(secs) == 0L) return(0L)
  phase <- secs %% .dt_seconds(period_name)
  expected <- 0
  if (period_name == "daily") {
    u <- unique(phase)
    expected <- u[which.max(tabulate(match(phase, u)))]
  }
  sum(abs(phase - expected) > 1e-6)
}

# One diagnostics row per source; stops on duplicate timestamps (ambiguous).
#' @noRd
.source_info <- function(obj, axis, idx) {
  label <- sprintf("`%s_data`[[%d]]", axis, idx)
  if (!(S7::S7_inherits(obj, FlodeHydroData) || S7::S7_inherits(obj, FlodePotEvapData))) {
    stop(sprintf("double_mass_plot: %s must be a FlodeHydroData or FlodePotEvapData object.",
                 label), call. = FALSE)
  }
  rd <- obj@readings
  ts <- rd[["dateTime"]]
  n_dup <- sum(duplicated(ts[!is.na(ts)]))
  if (n_dup > 0L) {
    stop(sprintf(paste0("double_mass_plot: %s has %d duplicated dateTime value(s). ",
                        "Duplicates make the combination ambiguous; resolve them ",
                        "(for example with read_bronze(), which keeps the latest ",
                        "received row) before plotting."), label, n_dup), call. = FALSE)
  }
  param <- if (S7::S7_inherits(obj, FlodeHydroData)) obj@parameter else "pot. evaporation"
  data.table::data.table(
    axis           = axis,
    source         = idx,
    parameter      = param,
    period_name    = obj@period_name,
    n_rows         = nrow(rd),
    n_missing_time = sum(is.na(ts)),
    n_missing_value = sum(is.na(rd[["value"]])),
    n_offgrid      = .n_offgrid(ts, obj@period_name)
  )
}

# Coerce `x` to a list of sources
#' @noRd
.as_source_list <- function(x, arg) {
  if (!is.list(x) || S7::S7_inherits(x, S7::S7_object)) x <- list(x)
  if (length(x) == 0L) {
    stop(sprintf("`%s` must contain at least one data source.", arg), call. = FALSE)
  }
  x
}

# Numeric core of double_mass_plot(): validates, combines each axis, aligns and
# accumulates. Returns list(data, diagnostics). Needs no ggplot2.
#' @noRd
.double_mass_data <- function(x_data, y_data,
                              catchment_area_km2 = NULL,
                              weights_x = NULL, weights_y = NULL,
                              weights_mode = c("absolute", "normalised"),
                              pe = NULL,
                              output_units = "Ml",
                              missing = c("complete", "renormalise", "propagate", "legacy"),
                              completeness = NULL,
                              fit = NULL, rolling_window = NULL, markers = NULL) {

  x_data <- .as_source_list(x_data, "x_data")
  y_data <- .as_source_list(y_data, "y_data")

  output_units <- match.arg(output_units, c("m3", "Ml", "Gl", "mm"))
  weights_mode <- match.arg(weights_mode)
  missing      <- match.arg(missing)
  if (!is.null(fit)) fit <- match.arg(fit, c("origin", "lm"))

  if (missing == "renormalise" && weights_mode != "normalised") {
    stop("`missing = \"renormalise\"` needs `weights_mode = \"normalised\"`: rescaling ",
         "absolute contributions would inflate the remaining sources.", call. = FALSE)
  }
  if (!is.null(completeness) && !is.character(completeness)) {
    stop("`completeness` must be NULL or a character vector of accepted labels.",
         call. = FALSE)
  }
  window_ok <- is.null(rolling_window) ||
    (is.numeric(rolling_window) && length(rolling_window) == 1L &&
       !is.na(rolling_window) && rolling_window >= 1 &&
       rolling_window == round(rolling_window))
  if (!window_ok) {
    stop("`rolling_window` must be NULL or a single whole number >= 1.", call. = FALSE)
  }
  if (!is.null(markers)) {
    if (!inherits(markers, c("Date", "POSIXct")) || anyNA(markers)) {
      stop("`markers` must be NULL or Date / POSIXct values (no NA).", call. = FALSE)
    }
    markers <- as.POSIXct(markers)
  }

  weights_x <- .check_weights(weights_x, length(x_data), weights_mode, "weights_x", "x_data")
  weights_y <- .check_weights(weights_y, length(y_data), weights_mode, "weights_y", "y_data")

  # -- Sources: type, duplicates, temporal resolution -------------------------
  info <- data.table::rbindlist(c(
    Map(function(o, i) .source_info(o, "x", i), x_data, seq_along(x_data)),
    Map(function(o, i) .source_info(o, "y", i), y_data, seq_along(y_data))
  ))
  periods <- unique(info[["period_name"]])
  if (length(periods) > 1L) {
    stop(sprintf(paste0("double_mass_plot: all sources must share one temporal resolution, ",
                        "but found: %s. Aggregate to a common resolution first; this ",
                        "function never resamples."), paste(periods, collapse = ", ")),
         call. = FALSE)
  }

  # -- Units: depth (mm) only makes sense for rainfall and PE ------------------
  if (output_units == "mm" && !all(vapply(c(x_data, y_data), .is_depth_source, logical(1L)))) {
    stop("double_mass_plot: output_units = \"mm\" is a rainfall depth and only applies when ",
         "every source is rainfall or potential evaporation. Use m3, Ml or Gl to compare ",
         "flow with rainfall.", call. = FALSE)
  }

  # -- Optional PE object -----------------------------------------------------
  pe_daily <- NULL
  if (!is.null(pe)) {
    if (!S7::S7_inherits(pe, FlodePotEvapData)) {
      stop("`pe` must be a FlodePotEvapData object (e.g. FlodePotEvap_Daily).")
    }
    pe_daily <- data.table::copy(pe@readings)
    if (anyDuplicated(pe_daily[["date"]]) > 0L) {
      stop("`pe` has duplicated dates, so the PE correction would be ambiguous.",
           call. = FALSE)
    }
  }

  if (missing == "legacy") {
    warning("missing = \"legacy\" treats missing values as zero, which can distort ",
            "the double-mass gradient. It exists only to reproduce older results.",
            call. = FALSE)
  }

  # -- Combined series for each axis -----------------------------------------
  cx <- .combine_series(x_data, weights_x, catchment_area_km2, output_units, pe_daily,
                        missing, completeness)
  cy <- .combine_series(y_data, weights_y, catchment_area_km2, output_units, pe_daily,
                        missing, completeness)

  # -- Align to the shared timestamps (inner join) -----------------------------
  # Rows with NA (propagate / renormalise with nothing present) are not
  # accumulated, so X and Y are always summed over exactly the same timestamps.
  x_ok <- cx$series[which(!is.na(cx$series[["value"]]))]
  y_ok <- cy$series[which(!is.na(cy$series[["value"]]))]
  xs <- data.table::data.table(dateTime = x_ok[["dateTime"]], x_val = x_ok[["value"]],
                               n_x = x_ok[["n_used"]])
  ys <- data.table::data.table(dateTime = y_ok[["dateTime"]], y_val = y_ok[["value"]],
                               n_y = y_ok[["n_used"]])
  aligned <- merge(xs, ys, by = "dateTime")
  data.table::setorder(aligned, dateTime)

  if (nrow(aligned) == 0L) {
    stop("No overlapping timestamps between X and Y data sources.")
  }

  data.table::set(aligned, j = "cum_x", value = cumsum_na(aligned[["x_val"]]))
  data.table::set(aligned, j = "cum_y", value = cumsum_na(aligned[["y_val"]]))
  data.table::setcolorder(aligned, c("dateTime", "x_val", "y_val", "cum_x", "cum_y",
                                     "n_x", "n_y"))
  n <- nrow(aligned)

  # -- Optional local gradient: change in Y per change in X over the last w steps
  if (!is.null(rolling_window)) {
    w     <- as.integer(rolling_window)
    local <- rep(NA_real_, n)
    if (n > w) {
      idx   <- (w + 1L):n
      dx    <- aligned[["cum_x"]][idx] - aligned[["cum_x"]][idx - w]
      dy    <- aligned[["cum_y"]][idx] - aligned[["cum_y"]][idx - w]
      local[idx] <- data.table::fifelse(dx != 0, dy / dx, NA_real_)
    }
    data.table::set(aligned, j = "local_slope", value = local)
  }

  # -- Gradients -------------------------------------------------------------
  # Overall gradient is final Y over final X. The fitted lines are descriptive
  # only: points on a cumulative curve are strongly autocorrelated, so
  # standard errors or p-values from the regression would be meaningless.
  final_x <- aligned[["cum_x"]][n]
  final_y <- aligned[["cum_y"]][n]
  fit_res <- NULL
  if (!is.null(fit)) {
    cxv <- aligned[["cum_x"]]
    cyv <- aligned[["cum_y"]]
    if (fit == "origin") {
      denom   <- sum(cxv^2)
      fit_res <- list(method = "origin", intercept = 0,
                      slope = if (denom > 0) sum(cxv * cyv) / denom else NA_real_)
    } else {
      co <- if (n >= 2L) stats::coef(stats::lm(cyv ~ cxv)) else c(NA_real_, NA_real_)
      fit_res <- list(method = "lm", intercept = unname(co[1L]), slope = unname(co[2L]))
    }
  }

  # -- User-supplied break points: gradient of each segment between them -------
  segments    <- NULL
  marker_rows <- NULL
  if (!is.null(markers)) {
    rng    <- range(aligned[["dateTime"]])
    inside <- markers >= rng[1L] & markers <= rng[2L]
    if (any(!inside)) {
      warning(sprintf("%d marker(s) fall outside the aligned data range and were ignored.",
                      sum(!inside)), call. = FALSE)
    }
    rows <- unique(findInterval(as.numeric(markers[inside]),
                                as.numeric(aligned[["dateTime"]])))
    rows <- rows[rows >= 1L & rows < n]
    bounds <- c(0L, sort(rows), n)
    cx0 <- c(0, aligned[["cum_x"]])[bounds + 1L]
    cy0 <- c(0, aligned[["cum_y"]])[bounds + 1L]
    nb  <- length(bounds)
    dxs <- diff(cx0)
    segments <- data.table::data.table(
      segment = seq_len(nb - 1L),
      from    = aligned[["dateTime"]][bounds[-nb] + 1L],
      to      = aligned[["dateTime"]][bounds[-1L]],
      slope   = data.table::fifelse(dxs != 0, diff(cy0) / dxs, NA_real_)
    )
    marker_rows <- aligned[rows]
  }

  diagnostics <- list(
    sources        = info,
    missing        = missing,
    weights_mode   = weights_mode,
    weights_x      = weights_x,
    weights_y      = weights_y,
    output_units   = output_units,
    n_aligned      = n,
    n_incomplete_x = cx$n_incomplete,
    n_incomplete_y = cy$n_incomplete,
    n_unmatched_x  = nrow(xs) - n,
    n_unmatched_y  = nrow(ys) - n,
    n_pe_missing   = cx$n_pe_missing + cy$n_pe_missing,
    n_offgrid      = sum(info[["n_offgrid"]]),
    gradient       = if (final_x != 0) final_y / final_x else NA_real_,
    fit            = fit_res,
    segments       = segments,
    marker_rows    = marker_rows
  )

  list(data = aligned, diagnostics = diagnostics)
}

# One message summarising anything that was left out of the aligned series, so
# exclusions are never silent.
#' @noRd
.report_exclusions <- function(diag) {
  parts <- c(
    if (diag$n_incomplete_x > 0L) {
      sprintf("%d X timestamp(s) without every source present", diag$n_incomplete_x)
    },
    if (diag$n_incomplete_y > 0L) {
      sprintf("%d Y timestamp(s) without every source present", diag$n_incomplete_y)
    },
    if (diag$n_unmatched_x > 0L) {
      sprintf("%d X timestamp(s) with no matching Y", diag$n_unmatched_x)
    },
    if (diag$n_unmatched_y > 0L) {
      sprintf("%d Y timestamp(s) with no matching X", diag$n_unmatched_y)
    },
    if (diag$n_offgrid > 0L) {
      sprintf("%d off-grid timestamp(s) in the sources (left unchanged, not snapped)",
              diag$n_offgrid)
    },
    if (diag$n_pe_missing > 0L) {
      sprintf("%d rainfall row(s) with no PE value (subtracted 0 mm)", diag$n_pe_missing)
    }
  )
  if (length(parts) > 0L) {
    message("double_mass_plot (missing = \"", diag$missing, "\"): ",
            paste(parts, collapse = "; "), ". See attr(p, \"diagnostics\").")
  }
  invisible(NULL)
}


# -- Exported function --------------------------------------------------------

#' Double-mass plot for hydrological volume or rainfall-depth comparison (trial)
#'
#' Builds two cumulative series, one for each axis, from any combination of
#' [FlodeRainfall_Daily], [FlodeRainfall_15min], [FlodeFlow_Daily],
#' [FlodeFlow_15min], [FlodePotEvap_Daily], [FlodePotEvap_Hourly], or
#' [FlodePotEvap_15min] objects, then plots the cumulative X series against the
#' cumulative Y series. A constant ratio between the two records plots as a
#' straight line. Values are volumes (`"m3"`, `"Ml"`, `"Gl"`) or, for rainfall
#' and potential evaporation only, depth in millimetres (`"mm"`).
#'
#' Dashed reference lines are drawn at 1:1 and at ±(final Y − final X)
#' to give a visual sense of overall balance and drift. They are visual guides,
#' not a test of consistency.
#'
#' @section Interpreting the curve:
#' A break or change of gradient shows that the *relationship between the two
#' records* changed at that point. It is not, on its own, evidence that either
#' gauge failed: a real change in the catchment, in the reference gauges, in
#' exposure, in abstraction, or in the data supply can all do the same. A
#' gradient different from one is not an error either (the two axes need not
#' be in the same units or have the same catchment-wide scale). Use the curve
#' to decide where to look, not to decide what went wrong.
#'
#' @section Missing data:
#' Missing readings are never treated as zero rainfall (or zero flow). A source
#' is *present* at a timestamp when it has a row there, its value is not `NA`
#' and, if `completeness` is given, its label is accepted. `missing` sets the
#' rule when some sources of an axis are absent at a timestamp:
#' \describe{
#'   \item{`"complete"` (default)}{The combined value is calculated only when
#'     **all** sources of that axis are present. Other timestamps are removed
#'     from that axis's series.}
#'   \item{`"propagate"`}{The timestamp is kept with an `NA` combined value when
#'     any source is missing. `NA` values are not accumulated, so the plotted
#'     series is the same as with `"complete"`; the difference is that the
#'     gaps remain visible in the intermediate series.}
#'   \item{`"renormalise"`}{The combined value is the weighted mean of the
#'     sources that are present, with their weights rescaled to sum to one.
#'     Only allowed with `weights_mode = "normalised"`: rescaling *absolute*
#'     contributions (for example separate sub-catchments) would inflate the
#'     ones that remain. If every source is missing the value is `NA`, not 0.}
#'   \item{`"legacy"`}{Reproduces the behaviour before these policies existed:
#'     missing values contribute 0, so an all-missing timestamp becomes 0.
#'     It warns, and exists only to reproduce older results.}
#' }
#' A genuine observed zero is always kept as zero. Timestamps are accumulated
#' only where **both** axes have a value, so X and Y always cover identical
#' timestamps; everything left out is counted in `attr(p, "diagnostics")` and
#' summarised in one message. A missing PE day is the one exception: it
#' subtracts 0 mm (so rainfall is left unreduced) and is counted.
#'
#' @section Weights:
#' `weights_mode = "absolute"` (default) uses the weights as given, so each
#' source contributes `weight x value`: right for separate contributions to a
#' water balance, and unchanged from earlier versions. Negative absolute weights
#' are allowed (for example an abstraction or transfer that is subtracted).
#' `weights_mode = "normalised"` divides the weights of each axis by their sum,
#' giving a weighted **mean**: right for a rainfall reference built from several
#' gauges. Normalised weights must not be negative or sum to zero. Weights must
#' always be finite, one per source.
#'
#' @section Temporal alignment:
#' Sources are matched on exact `dateTime`. Every source on both axes must share
#' one temporal resolution (`period_name`); mixing daily with 15-minute data is
#' an error because nothing is resampled or aggregated here. Duplicate
#' timestamps within a source are an error. Off-grid timestamps (not on the
#' source's own :00/:15/:30/:45, hourly or daily grid) are counted but never
#' snapped or modified; they simply fail to match another source and are
#' reported. Whether a 15-minute value represents a complete accumulation
#' period cannot be known from the generic objects: a row with a value is taken
#' at face value unless `completeness` is used with a `completeness` column.
#'
#' @section PE subtraction:
#' When `pe` is supplied, the daily PE signal is subtracted from every
#' rainfall source on both axes before conversion. The PE value is
#' distributed evenly across sub-daily rainfall intervals (e.g. ÷96 for
#' 15-minute data).
#'
#' @section Not yet supported:
#' Level gauge data requires rating equations and is not currently
#' handled. Convert level to flow before passing data to this function.
#'
#' @param x_data A `FlodeHydroData` or `FlodePotEvapData` object, **or** a list of
#'   such objects, contributing to the X axis.
#' @param y_data A `FlodeHydroData` or `FlodePotEvapData` object, **or** a list of
#'   such objects, contributing to the Y axis.
#' @param catchment_area_km2 Numeric scalar. Catchment area in km². Needed to
#'   turn rainfall or potential evaporation (mm) into a **volume**; not needed
#'   when `output_units = "mm"`.
#' @param weights_x Numeric vector, length `length(x_data)`. Weight of each X
#'   source (see the Weights section). Defaults to `1` for all sources, or to
#'   equal weights when `weights_mode = "normalised"`.
#' @param weights_y Numeric vector, length `length(y_data)`. As `weights_x`
#'   for the Y sources.
#' @param pe An optional [FlodePotEvap_Daily] object. When provided, the PE
#'   signal is subtracted from every rainfall source on both axes before
#'   any scaling or weighting is applied.
#' @param output_units Character scalar. `"m3"` (cubic metres), `"Ml"`
#'   (megalitres, default), `"Gl"` (gigalitres), or `"mm"` (rainfall depth).
#'   `"mm"` is valid only when every source is rainfall or potential
#'   evaporation; it is never mixed with flow or any volume. One millimetre
#'   over one square kilometre is one megalitre.
#' @param title Character scalar. Plot title.
#' @param subtitle Character scalar. Defaults to the overlapping date
#'   range of the aligned data.
#' @param label_x,label_y Axis labels. Auto-generated from the source
#'   parameter types, the weighting and `output_units` when `NULL`.
#' @param weights_mode `"absolute"` (default) or `"normalised"`; see Weights.
#' @param missing Missing-data rule: `"complete"` (default), `"propagate"`,
#'   `"renormalise"` or `"legacy"`; see Missing data.
#' @param completeness `NULL` (default) or a character vector of accepted
#'   labels. If given, every source needs a `completeness` column and readings
#'   whose label is not in this set (or is `NA`) are treated as missing. Use
#'   it with data that carries such a label; no particular labels are assumed.
#' @param fit `NULL` (default), `"origin"` or `"lm"`. Draws and reports a
#'   fitted line through the cumulative points: `"origin"` is least squares
#'   through (0, 0), `"lm"` has a free intercept. Descriptive only; no
#'   significance is reported because the points are autocorrelated.
#' @param rolling_window `NULL` (default) or a whole number of timesteps. Adds
#'   a `local_slope` column to `attr(p, "data")`: the change in Y divided by
#'   the change in X over the preceding window.
#' @param markers `NULL` (default) or `Date` / `POSIXct` values at which you
#'   suspect a change. They are drawn on the curve and the gradient of each
#'   segment between them is returned in `attr(p, "diagnostics")$segments`.
#'   They are supplied by you; no change points are detected automatically.
#'
#' @return A `ggplot` object (requires the suggested package 'ggplot2'). The
#'   aligned, cumulative `data.table` used to build the plot is attached as
#'   `attr(p, "data")` (columns `dateTime`, `x_val`, `y_val`, `cum_x`, `cum_y`,
#'   the number of sources used `n_x`, `n_y`, and `local_slope` if requested).
#'   `attr(p, "diagnostics")` is a list describing the sources, the weights
#'   actually used, how many timestamps were left out and why, the overall
#'   gradient (final Y / final X), and any fitted line or marker segments.
#'
#' @note This function will be moved to the `reach.viz` package in a future
#'   release and deprecated here once that package is available.
#'
#' @export
#'
#' @examples
#' # Rainfall-gauge double-mass check in millimetres: a target gauge against
#' # the weighted mean of three reference gauges (synthetic data).
#' if (requireNamespace("ggplot2", quietly = TRUE)) {
#'   set.seed(1)
#'   days <- as.POSIXct("2022-01-01", tz = "UTC") + 86400 * (0:364)
#'   rain <- function(scale) {
#'     FlodeRainfall_Daily(
#'       readings = data.table::data.table(
#'         dateTime = days, date = as.Date(days),
#'         value = round(rexp(365, 1 / 3) * scale, 1), measure_notation = "demo"
#'       )
#'     )
#'   }
#'   target <- rain(1)
#'   refs   <- list(rain(1), rain(1.1), rain(0.9))
#'
#'   p <- double_mass_plot(
#'     x_data       = refs,
#'     y_data       = target,
#'     weights_x    = c(0.5, 0.3, 0.2),   # rescaled to sum to one
#'     weights_mode = "normalised",
#'     missing      = "complete",         # only days with all references present
#'     output_units = "mm",
#'     fit          = "origin",
#'     title        = "Target gauge against reference gauges"
#'   )
#'   p
#'   # A straight curve means a stable relationship; a change of gradient marks
#'   # where the relationship changed (not necessarily a faulty gauge).
#'   attr(p, "diagnostics")$gradient
#' }
#'
#' \dontrun{
#' # Daily flow vs weighted rainfall, as a volume (catchment area required)
#' p <- double_mass_plot(
#'   x_data             = flow_obj,
#'   y_data             = list(rain_a, rain_b),
#'   catchment_area_km2 = 120.5,
#'   weights_y          = c(0.6, 0.4),
#'   output_units       = "Ml",
#'   title              = "Flow vs weighted rainfall"
#' )
#'
#' # With PE correction applied to rainfall
#' p2 <- double_mass_plot(
#'   x_data             = flow_obj,
#'   y_data             = rain_obj,
#'   catchment_area_km2 = 120.5,
#'   pe                 = pe_daily_obj,
#'   output_units       = "Gl"
#' )
#' }
double_mass_plot <- function(x_data,
                             y_data,
                             catchment_area_km2 = NULL,
                             weights_x          = NULL,
                             weights_y          = NULL,
                             pe                 = NULL,
                             output_units       = "Ml",
                             title              = "Double-mass plot",
                             subtitle           = NULL,
                             label_x            = NULL,
                             label_y            = NULL,
                             weights_mode       = c("absolute", "normalised"),
                             missing            = c("complete", "renormalise",
                                                    "propagate", "legacy"),
                             completeness       = NULL,
                             fit                = NULL,
                             rolling_window     = NULL,
                             markers            = NULL) {

  if (!requireNamespace("ggplot2", quietly = TRUE))
    stop("double_mass_plot() requires the 'ggplot2' package. ",
         "Install it with install.packages(\"ggplot2\").", call. = FALSE)

  res <- .double_mass_data(
    x_data, y_data,
    catchment_area_km2 = catchment_area_km2,
    weights_x = weights_x, weights_y = weights_y, weights_mode = weights_mode,
    pe = pe, output_units = output_units, missing = missing,
    completeness = completeness, fit = fit, rolling_window = rolling_window,
    markers = markers
  )
  aligned <- res$data
  diag    <- res$diagnostics
  .report_exclusions(diag)

  # -- Auto labels and subtitle
  x_list <- .as_source_list(x_data, "x_data")
  y_list <- .as_source_list(y_data, "y_data")
  if (is.null(label_x)) label_x <- .axis_label(x_list, diag$output_units, diag$weights_mode)
  if (is.null(label_y)) label_y <- .axis_label(y_list, diag$output_units, diag$weights_mode)

  if (is.null(subtitle)) {
    dr      <- range(aligned$dateTime)
    subtitle <- sprintf("Data from %s to %s",
                        format(dr[1L], "%Y-%m-%d"),
                        format(dr[2L], "%Y-%m-%d"))
  }

  # Reference lines: 1:1 plus ±(final cumulative difference)
  n          <- nrow(aligned)
  final_diff <- aligned$cum_y[n] - aligned$cum_x[n]

  # -- Build plot
  p <- ggplot2::ggplot(data    = aligned,
                       mapping = ggplot2::aes(x = cum_x, y = cum_y)) +
    ggplot2::theme_bw() +
    ggplot2::geom_abline(
      intercept = c(0, final_diff, -final_diff),
      slope     = 1,
      colour    = c("#555555", "#AAAAAA", "#AAAAAA"),
      linetype  = "dashed",
      linewidth = 0.8
    ) +
    ggplot2::geom_line(colour = "#008531", linewidth = 1.25) +
    ggplot2::labs(
      title    = title,
      subtitle = subtitle,
      x        = label_x,
      y        = label_y
    ) +
    ggplot2::theme(
      plot.title    = ggplot2::element_text(face   = "bold",
                                            colour = "#008531",
                                            size   = 14),
      plot.subtitle = ggplot2::element_text(size   = 10,
                                            colour = "#555555")
    )

  # -- Optional diagnostics (only drawn when asked for)
  if (!is.null(diag$fit) && is.finite(diag$fit$slope)) {
    p <- p + ggplot2::geom_abline(
      intercept = diag$fit$intercept, slope = diag$fit$slope,
      colour = "#0066CC", linetype = "dotdash", linewidth = 0.7
    )
  }
  if (!is.null(diag$marker_rows) && nrow(diag$marker_rows) > 0L) {
    p <- p + ggplot2::geom_point(data = diag$marker_rows, colour = "#C8102E", size = 3)
  }
  if (!is.null(diag$fit) || !is.null(diag$segments) || !is.null(rolling_window)) {
    p <- p + ggplot2::labs(caption = paste0(
      "A change of gradient shows a changed relationship between the two records; ",
      "it does not by itself show that a gauge has failed."
    ))
  }

  attr(p, "data")        <- aligned
  attr(p, "diagnostics") <- diag
  p
}
