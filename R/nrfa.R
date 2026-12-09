# ============================================================
# Tool:        NRFA Peak Flow Dataset download
# Description: Fetches the National River Flow Archive Peak Flow
#              Dataset zip over https and unpacks it into a folder
#              the caller chooses. Input/output only: the files are
#              not read, interpreted or stored by the package.
# Dependencies: httr, utils
# ============================================================

#' Download the NRFA Peak Flow Dataset
#'
#' Fetches the National River Flow Archive Peak Flow Dataset zip from an
#' `https://` address and unpacks it. The package bundles no NRFA data, so the
#' address is always given by the caller. Nothing is read or interpreted here.
#' Reading, checksum verification and use of the files belong to the package
#' that consumes them, for example `reach.hydro::read_nrfa_peak_flows()`.
#'
#' A zip with an entry that would leave the target folder (an absolute path or
#' a `..` component) is refused before anything is unpacked.
#'
#' @param url An `https://` address of the dataset zip. Other schemes are refused.
#' @param dest_dir Folder to unpack into. Created if absent. Defaults to a new
#'   folder under [tempdir()], which R deletes when the session ends.
#' @param keep_zip Keep the downloaded zip as `download.zip` in `dest_dir`.
#'   Default `FALSE`.
#' @return The folder that holds `manifest.xml`, invisibly. Pass it to a reader.
#' @examples
#' \dontrun{
#' dir <- download_nrfa_peak_flows("https://example.org/NRFAPeakFlow.zip")
#' reach.hydro::read_nrfa_peak_flows(dir)
#' }
#' @export
download_nrfa_peak_flows <- function(url, dest_dir = tempfile("reach_nrfa_"),
                                     keep_zip = FALSE) {
  if (!is.character(url) || length(url) != 1L || is.na(url)) {
    stop("`url` must be a single https address.", call. = FALSE)
  }
  if (!grepl("^https://", url)) {
    stop("Only https addresses are downloaded, not ", url, call. = FALSE)
  }
  dir.create(dest_dir, recursive = TRUE, showWarnings = FALSE)
  zip <- file.path(dest_dir, "download.zip")
  if (!isTRUE(keep_zip)) on.exit(unlink(zip), add = TRUE)

  .nrfa_fetch(url, zip)
  if (!file.exists(zip)) stop("Could not download ", url, call. = FALSE)

  entries <- utils::unzip(zip, list = TRUE)$Name
  unsafe  <- entries[grepl("(^|/)\\.\\.(/|$)", entries) | grepl("^(/|[A-Za-z]:)", entries)]
  if (length(unsafe)) {
    stop("The zip holds paths that leave its folder, such as ", unsafe[1L],
         ". It was not opened.", call. = FALSE)
  }

  out <- file.path(dest_dir, "peakflow")
  utils::unzip(zip, exdir = out)
  hit <- list.files(out, pattern = "^manifest\\.xml$", recursive = TRUE,
                    full.names = TRUE)
  if (!length(hit)) stop("No manifest.xml inside ", url, call. = FALSE)
  invisible(dirname(hit[order(nchar(hit))][1L]))
}

# Thin wrapper so tests can replace the network call.
#' @noRd
.nrfa_fetch <- function(url, dest) {
  resp <- httr::GET(url, httr::write_disk(dest, overwrite = TRUE))
  httr::stop_for_status(resp)
  invisible(dest)
}
