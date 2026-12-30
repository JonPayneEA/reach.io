# ============================================================ #
# Tool:         qc_limits_by_step
# Description:  Tests the hourly and daily quality limits on real 15-minute records, sampled or
#               averaged, and on planted faults. Writes the tables in this folder.
# Flode Module: reach.io
# Author:       Forecasting and Warning Team
# Created:      2026-12-30
# Tier:         TBC
# Inputs:       An .rds file of 15-minute records (see README.md), and a step
# Outputs:      share_marked, candidates and planted, as one CSV each for the step
# Dependencies: reach.io, data.table
# ============================================================ #

# Rscript run.R records.rds hourly_reading|hourly_mean|daily_mean
library(data.table)
args <- commandArgs(TRUE)
records <- readRDS(args[1])
step <- args[2]
secs <- if (step == "daily_mean") 86400 else 3600
daily <- secs == 86400
io <- asNamespace("reach.io")

# ---- The series ----------------------------------------------------------------------------

# Means need nine readings in ten for a day from 09:00, and three in four for an hour. Three
# decimals, as the EA gives its daily means.
coarse <- function(d) {
  if (step == "hourly_reading") return(d[t %% 3600 == 0, .(t, value)])
  start <- if (daily) 32400 else 0
  least <- if (daily) 0.9 * 96 else 3
  d[, .(value = if (sum(is.finite(value)) >= least) round(mean(value, na.rm = TRUE), 3) else NA_real_),
    by = .(t = floor((t - start) / secs) * secs + start)]
}
# Steps that hold a fault known from the 15-minute record: a spike, dropout, ten-fold rise,
# negative flow or fast change there, or the EA's own Suspect. The step either side counts too.
known <- function(d, x, type) {
  code <- if (type == "flow") io$apply_y_digit(d$value) else io$apply_h_code(d$value)
  bad <- d$t[code %in% (if (type == "flow") c(1, 2, 3, 4, 8) else 2:3) | d$quality %in% "Suspect"]
  i <- findInterval(bad, x$t)
  hit <- seq_len(nrow(x)) %in% i[i > 0 & bad - x$t[pmax(i, 1)] < secs]
  hit | shift(hit, 1, FALSE) | shift(hit, -1, FALSE)
}
series <- lapply(records, function(group) {
  out <- lapply(group, function(d) {
    x <- coarse(d)
    x$sample <- d$sample[1]
    x
  })
  Filter(function(x) sum(is.finite(x$value)) >= 50, out)
})
faults <- lapply(c(flow = "flow", level = "level"), function(type) {
  Map(function(d, x) known(d, x, type), records[[type]][names(series[[type]])], series[[type]])
})

# ---- What each set of limits marks ---------------------------------------------------------

codes <- function(v, type, limits) {
  use <- if (type == "flow") io$apply_y_digit else io$apply_h_code
  do.call(use, c(list(v), limits[intersect(names(limits), names(formals(use)))]))
}
sets <- list(`15-minute limits` = io$.qc_limits(900), `limits for the step` = io$.qc_limits(secs))
share <- rbindlist(lapply(names(series), function(type) {
  rbindlist(lapply(names(sets), function(set) {
    each <- rbindlist(lapply(series[[type]], function(x) {
      ok <- is.finite(x$value)
      marked <- codes(x$value, type, sets[[set]]) > 0L & ok
      top <- ok & x$value >= quantile(x$value, 0.99, na.rm = TRUE)
      data.table(sample = x$sample[1], pct = 100 * mean(marked[ok]), top = 100 * mean(marked[top]))
    }))
    rbind(each, copy(each)[, sample := "both"])[, .(
      step = step, type = type, limits = set, gauge_years = .N, mean_pct = round(mean(pct), 2),
      median_pct = round(median(pct), 2), over_5_pct = sum(pct > 5),
      highest_1_pct = round(mean(top), 1)), by = sample]
  }))
}))
fwrite(share, sprintf("share_marked_%s.csv", step))

# ---- Each check on its own -----------------------------------------------------------------

candidates <- list()
try_check <- function(type, check, limit, f) {
  each <- rbindlist(Map(function(x, fault) {
    ok <- is.finite(x$value)
    marked <- f(x$value) & ok
    top <- ok & x$value >= quantile(x$value, 0.99, na.rm = TRUE)
    data.table(n = sum(ok), marked = sum(marked), fault = sum(marked & fault),
               top = sum(marked & top), n_top = sum(top))
  }, series[[type]], faults[[type]]))
  candidates[[length(candidates) + 1L]] <<- each[, .(
    step = step, type = type, check = check, limit = limit, marked = sum(marked),
    pct = signif(100 * sum(marked) / sum(n), 3), gauge_years = sum(marked > 0),
    fault_known_pct = round(100 * sum(fault) / max(1, sum(marked))),
    highest_1_pct = signif(100 * sum(top) / sum(n_top), 2))]
}
for (up in c(TRUE, FALSE)) {
  for (back in if (daily) 1:2 else c(1L, 2L, 4L)) {
    for (side in if (daily) c(3L, 5L, 8L) else c(4L, 8L, 12L)) {
      label <- sprintf("back within %d, steady %d, %s", back, side, if (up) "both ways" else "downward")
      try_check("flow", "spike", label, function(v) io$qc_spike(
        v, 0.05, 0.5, back, steady_window = side, upward_spikes = up))
      try_check("level", "spike", label, function(v) io$qc_spike(
        v, 0.1, 0, back, steady_window = side, upward_spikes = up))
    }
  }
}
for (x in c(3, 10, 20)) try_check("flow", "relative spike", x, function(v) io$qc_relative_spike(v, x))
for (x in if (daily) c(2, 4, 7, 192) else c(24, 48, 192)) {
  try_check("flow", "dropout", x, function(v) io$qc_drop(v, drop_return_window = x))
}
for (x in c(0.05, 0.1, 0.2, 0.3, 0.5)) {
  try_check("flow", "fluctuation", x, function(v) io$qc_fluctuation(v, 8L, 4L, x))
}
for (x in if (daily) c(5, 7, 10, 14, 21, 30) else c(12, 24, 48, 72, 96)) {
  try_check("flow", "truncated low", x, function(v) io$qc_truncation_low(v, x))
  try_check("flow", "truncated high", x, function(v) io$qc_truncation_high(v, x))
  try_check("level", "flat run", x, function(v) io$qc_h_flatline(v, x))
}
for (x in c(0.5, 1, 1.5, 2, 3)) {
  try_check("level", "rate of change", x, function(v) io$qc_h_rate_of_change(v, x, x))
}
for (x in if (daily) c(3, 5, 7, 10, 24) else c(6, 8, 12, 24)) {
  try_check("level", "datum shift", x, function(v) io$qc_h_datum_shift(v, as.integer(x)))
}
fwrite(rbindlist(candidates), sprintf("candidates_%s.csv", step))

# ---- Planted faults, with the limits for the step ------------------------------------------

set.seed(20261230)
planted <- list()
plant <- function(type, fault, len, change, any_reading = FALSE, n = 400L) {
  hit <- vapply(seq_len(n), function(k) {
    repeat {
      v <- series[[type]][[sample(length(series[[type]]), 1L)]]$value
      if (length(v) < 200L) next
      i <- sample(61:(length(v) - 100L), 1L)
      x <- v[(i - 60L):(i + 100L)]
      if (!anyNA(x) && (type == "level" || x[60L] > 0.12)) break
    }
    at <- 60L + seq_len(len)
    found <- codes(change(x, at), type, sets[["limits for the step"]])[at] > 0L
    if (any_reading) any(found) else mean(found)
  }, numeric(1))
  planted[[length(planted) + 1L]] <<- data.table(step = step, type = type, fault = fault,
                                                 readings = len, planted = n,
                                                 found_pct = round(100 * mean(hit)))
}
add <- function(d) function(x, at) replace(x, at, x[at] + d)
times <- function(m) function(x, at) replace(x, at, x[at] * m)
from_there <- function(d) function(x, at) x + d * (seq_along(x) >= at[1L])
swing <- function(a) function(x, at) replace(x, at, x[at] * (1 + a * rep_len(c(1, -1), length(at))))
for (len in 1:2) {
  for (d in c(-0.5, -0.25, -0.15, 0.25, 0.5)) plant("level", sprintf("spike of %+g m", d), len, add(d))
  for (m in c(0.2, 0.4, 2, 5)) plant("flow", sprintf("spike to %g times", m), len, times(m))
}
for (len in if (daily) 1:3 else c(3, 12, 36, 60)) {
  for (m in c(0, 0.15)) plant("flow", sprintf("dropout to %g times", m), len, times(m))
}
for (d in c(0.15, 0.2, 0.3, 0.5, 1)) {
  plant("level", sprintf("step of %g m", d), 1L, from_there(d), any_reading = TRUE)
}
if (!daily) for (a in c(0.1, 0.2, 0.4)) {
  plant("flow", sprintf("alternating %g either way", a), 24L, swing(a))
}
fwrite(rbindlist(planted), sprintf("planted_%s.csv", step))
