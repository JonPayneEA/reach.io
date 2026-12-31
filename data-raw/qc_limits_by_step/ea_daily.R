# ============================================================ #
# Tool:         ea_daily
# Description:  Tries the daily quality limits on the EA's own daily flow and level, for gauges
#               picked at random. Its results are in ea_daily.csv.
# Flode Module: reach.io
# Author:       Forecasting and Warning Team
# Created:      2026-12-31
# Tier:         TBC
# Inputs:       The EA Hydrology API, or the readings a run before kept
# Outputs:      summary.csv, marked.csv and gauges.csv, in a folder of their own
# Dependencies: reach.io, data.table
# ============================================================ #

# Try the daily quality limits on the EA's own daily flow and level.
#
# Restart R first, then run the whole script. It picks gauges at random, downloads ten years of
# daily readings for each, one request at a time, and counts what the checks mark. It asks nothing
# and changes none of your data. Allow about five minutes. If it stops, run it again: it keeps what
# it has downloaded.
#
# It writes, in the folder below:
#   summary.csv   for each kind of reading, how much is marked, and how much of the EA's own Suspect
#   marked.csv    every marked day, with the ten days either side
#   gauges.csv    the share marked at each gauge
#
# It needs reach.io 0.10.0 or later.

folder <- "ea_daily_test"     # where to work; made if it is not there
gauges <- 30                  # gauges for each kind of reading
from   <- "2014-10-01"
to     <- "2024-10-01"        # not included

# ------------------------------------------------------------------------------------------

library(reach.io)
library(data.table)
# The copy R has loaded, which can be older than the one installed until R restarts.
if (!"upward_spikes" %in% names(formals(promote_to_silver))) {
  stop("R has an old reach.io loaded (", getNamespaceVersion("reach.io"), "). Install 0.10.0 or ",
       "later, restart R, and run this again.")
}
message("reach.io ", getNamespaceVersion("reach.io"))
dir.create(folder, showWarnings = FALSE, recursive = TRUE)

kinds <- list("daily mean flow"     = c("flow", "mean"),
              "daily highest level" = c("level", "max"),
              "daily lowest level"  = c("level", "min"))
words <- list(flow = c("Below zero", "Ten-fold rise", "Spike", "Drop that comes back",
                       "Up and down", "Stuck low", "Stuck high", "Ten-fold spike",
                       "Drop to a stuck value"),
              level = c("Outside its range", "Spike", "Large change in a day",
                        "Stuck for ten days", "Step up or down"))

# Downloads once and keeps it. A refusal stops the script, rather than asking again and again.
kept <- function(file, get) {
  file <- file.path(folder, file)
  if (file.exists(file)) return(readRDS(file))
  Sys.sleep(1)
  got <- tryCatch(get(), error = function(e) {
    if (grepl("403|429|Forbidden", conditionMessage(e))) {
      stop("The EA's service is refusing requests. Try again another day.", call. = FALSE)
    }
    message("  left out: ", conditionMessage(e))
    NULL
  })
  if (!is.null(got)) saveRDS(got, file)
  got
}

each <- list()
near <- list()
for (kind in names(kinds)) {
  type <- kinds[[kind]][1]
  stat <- kinds[[kind]][2]
  message(kind)
  list_of <- kept(sprintf("measures_%s_%s.rds", type, stat), function() {
    m <- get_measures(type, period_name = "daily", value_type = stat)
    if (!nrow(m)) return(NULL)
    name <- m$station.label
    if (is.null(name)) name <- m$notation
    data.table(notation = as.character(m$notation),
               name = vapply(name, function(x) as.character(x)[1], ""))
  })
  if (is.null(list_of)) {
    message("  the EA lists none")
    next
  }
  set.seed(1)
  tried <- list_of[sample(.N)]
  done <- 0
  for (i in seq_len(min(nrow(tried), 2 * gauges))) {
    if (done == gauges) break
    id <- tried$notation[i]
    d <- kept(paste0(gsub("[^A-Za-z0-9]", "_", id), ".rds"),
              function() fetch_readings(id, from, to))
    # At least two years of readings, or another gauge takes its place.
    if (is.null(d) || !all(c("value", "date") %in% names(d)) || sum(is.finite(d$value)) < 730) next
    done <- done + 1
    message("  ", done, " of ", gauges, ": ", tried$name[i])
    if (is.null(d$quality)) d[, quality := NA_character_]
    d <- unique(d[order(date)], by = "date")
    d <- d[data.table(date = seq(min(date), max(date), by = "day")), on = "date"]
    bronze <- data.table(timestamp = as.POSIXct(paste(d$date, "09:00"), tz = "UTC"),
                         value = d$value, supplier_flag = d$quality, dataset_id = "test",
                         site_id = "test", data_type = if (type == "flow") "Q" else "H")
    got <- suppressMessages(promote_to_silver(bronze, tempdir(), write_output = FALSE))
    code <- got[[if (type == "flow") "qc_y_code" else "qc_h_code"]]
    code <- code[match(d$date, as.Date(got$timestamp))]
    code[is.na(code)] <- 0L
    ok <- is.finite(d$value)
    marked <- code > 0 & ok
    suspect <- d$quality %in% "Suspect" & ok
    top <- ok & d$value >= quantile(d$value, 0.99, na.rm = TRUE)
    row <- data.table(kind, gauge = tried$name[i], days = sum(ok), marked = sum(marked),
                      highest = sum(top), highest_marked = sum(marked & top),
                      ea_suspect = sum(suspect), ea_suspect_marked = sum(suspect & marked))
    each[[length(each) + 1]] <- row
    if (any(marked)) {
      show <- sort(unique(pmin(pmax(rep(which(marked), each = 21) + (-10:10), 1), nrow(d))))
      row <- data.table(kind, gauge = tried$name[i], date = d$date[show], value = d$value[show],
                        ea = d$quality[show], found = c("", words[[type]])[code[show] + 1])
      near[[length(near) + 1]] <- row
    }
  }
}
if (!length(each)) stop("No gauge had two years of daily readings.")

each <- rbindlist(each)
near <- rbindlist(near)
percent <- function(a, b) ifelse(b > 0, round(100 * a / b, 2), NA_real_)
summary_table <- each[, list(gauges = .N, days = sum(days),
                             marked_pct = percent(sum(marked), sum(days)),
                             highest_1_pct_marked = percent(sum(highest_marked), sum(highest)),
                             gauges_over_5_pct = sum(marked > 0.05 * days),
                             ea_suspect_days = sum(ea_suspect),
                             ea_suspect_marked_pct = percent(sum(ea_suspect_marked),
                                                             sum(ea_suspect))),
                      by = kind]
fwrite(summary_table, file.path(folder, "summary.csv"))
fwrite(each[order(kind, -marked / days)], file.path(folder, "gauges.csv"))
fwrite(near, file.path(folder, "marked.csv"))
print(summary_table)
if (nrow(near)) print(near[found != "", .(days = .N, gauges = uniqueN(gauge)), by = .(kind, found)])
message("Written to ", normalizePath(folder))
