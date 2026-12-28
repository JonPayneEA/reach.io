# ============================================================ #
# Tool:         style
# Description:  What each colour means in this package's charts, on top of the Flode chart style
# Flode Module: reach.io
# Author:       Jonathan Payne
# Created:      2026-12-28
# Tier:         2
# Inputs:       Names of roles
# Outputs:      Colours
# Dependencies: reach.viz (suggested)
# ============================================================ #

# The colours come from reach.viz, and no other file here holds one: a test checks that. These
# are functions, not constants, so a change there needs no rebuild here.

.colours <- function() {
  flood <- reach.viz::flood_colours()
  c(
    # Records are measured, so they are black; a fitted curve or line is a model, so it is blue.
    record = flood[["observed"]], fitted = flood[["simulated"]],
    # A date that needs a look.
    marker = flood[["alternative"]],
    # The 1:1 line, and the fainter ones either side of it.
    guide = flood[["soft"]], guide_soft = flood[["reference"]]
  )
}

.colour <- function(which) unname(.colours()[which])

# The charts are optional extras, so what they need is only suggested.
.need_chart_packages <- function(what) {
  if (!requireNamespace("ggplot2", quietly = TRUE)) {
    stop(what, " requires the 'ggplot2' package. ",
         "Install it with install.packages(\"ggplot2\").", call. = FALSE)
  }
  if (!requireNamespace("reach.viz", quietly = TRUE)) {
    stop(what, " requires the 'reach.viz' package. ",
         "Install it with remotes::install_github(\"JonPayneEA/reach.viz\").", call. = FALSE)
  }
}
