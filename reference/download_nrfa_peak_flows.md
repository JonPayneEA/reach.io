# Download the NRFA Peak Flow Dataset

Fetches the National River Flow Archive Peak Flow Dataset zip from an
`https://` address and unpacks it. The package bundles no NRFA data, so
the address is always given by the caller. Nothing is read or
interpreted here. Reading, checksum verification and use of the files
belong to the package that consumes them, for example
`reach.hydro::read_nrfa_peak_flows()`.

## Usage

``` r
download_nrfa_peak_flows(url, dest_dir = tempfile("reach_nrfa_"), keep_zip = FALSE)
```

## Arguments

- url:

  An `https://` address of the dataset zip. Other schemes are refused.

- dest_dir:

  Folder to unpack into. Created if absent. Defaults to a new folder
  under [`tempdir()`](https://rdrr.io/r/base/tempfile.html), which R
  deletes when the session ends.

- keep_zip:

  Keep the downloaded zip as `download.zip` in `dest_dir`. Default
  `FALSE`.

## Value

The folder that holds `manifest.xml`, invisibly. Pass it to a reader.

## Details

A zip with an entry that would leave the target folder (an absolute path
or a `..` component) is refused before anything is unpacked.

## Examples

``` r
if (FALSE) { # \dontrun{
dir <- download_nrfa_peak_flows("https://example.org/NRFAPeakFlow.zip")
reach.hydro::read_nrfa_peak_flows(dir)
} # }
```
