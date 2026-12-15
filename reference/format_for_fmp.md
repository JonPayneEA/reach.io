# Export flow time series to Flood Modeller Pro Bespoke Format 1

Writes one or more
[FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md)
or
[FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md)
objects to the four-header-row CSV format used by Flood Modeller Pro
(FMP) to assign flow boundary conditions to named 1D IED (node)
references at simulation runtime.

## Usage

``` r
format_for_fmp(
  flows,
  title = "flow_export",
  comment = "",
  gauge_ids = NULL,
  ied_refs = NULL,
  start_time = NULL,
  na_fill = NA_real_,
  out_file = NULL
)
```

## Arguments

- flows:

  A named `list` of
  [FlodeFlow_Daily](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_Daily.md)
  or
  [FlodeFlow_15min](https://jonpaynea.github.io/reach.io/reference/FlodeFlow_15min.md)
  objects, one per gauge. A single (unnamed) object is also accepted and
  wrapped automatically. List names are used to construct IED references
  when `ied_refs` is `NULL`.

- title:

  Character scalar. File title placed in Row 1. Default `"flow_export"`.

- comment:

  Character scalar. Free-text comment placed in Row 2. Default `""`
  (blank row).

- gauge_ids:

  Character vector, one element per site. WISKI gauge IDs written to
  Row 3. If `NULL` (default), Row 3 is written with blank cells.

- ied_refs:

  Character vector, one element per site. IED reference labels for
  Row 4. If `NULL` (default), derived from `names(flows)` and
  `gauge_ids` according to the rules in the Details section.

- start_time:

  `POSIXct` scalar. Timestamp used as \\t = 0\\ for the relative time
  column. If `NULL` (default), the earliest `dateTime` value across all
  `flows` is used.

- na_fill:

  Numeric scalar. Value substituted for `NA` readings in the output.
  Defaults to `NA_real_` (written as a blank CSV cell). Set to `0` if
  FMP requires non-missing values.

- out_file:

  Character scalar or `NULL`. If supplied, the formatted lines are
  written to this path (parent directories created as needed) and the
  path is returned invisibly. If `NULL` (default), a character vector of
  lines is returned invisibly — useful for inspection and testing.

## Value

If `out_file` is `NULL`, a character vector of CSV lines (invisibly). If
`out_file` is supplied, `out_file` as a character scalar (invisibly).

## Details

**File layout:**

    <title>,,                     <- Row 1: file title (first cell only)
    <comment>,,                   <- Row 2: free-text comment (first cell only)
    ,<gauge_id_1>,<gauge_id_2>    <- Row 3: blank then WISKI gauge IDs
    Time,<ied_ref_1>,<ied_ref_2>  <- Row 4: "Time" then IED references
    0.000,12.500,8.100            <- data: relative hours, flow in m³/s
    0.250,12.600,8.200

**IED reference construction (Row 4):** The column headers in Row 4 are
resolved in order of preference:

1.  `ied_refs` supplied explicitly — used as-is.

2.  `names(flows)` and `gauge_ids` both present — concatenated as
    `"<name>_<gauge_id>"` (e.g. `"Bruton_405553"`).

3.  Only `gauge_ids` supplied — gauge IDs used directly.

4.  Only `names(flows)` present — list names used directly.

5.  No metadata available — fallback labels `"site_1"`, `"site_2"`, …

**Multi-site merging:** When `flows` contains more than one object, all
time series are merged by a full outer join on `dateTime`. Sites with
different date ranges or missing timesteps produce `NA` (or `na_fill`)
in the merged output rather than silently truncating any series to the
shortest.

**Reference time (`start_time`):** The time column is hours elapsed
since `start_time`. By default this is the earliest `dateTime` value
across all input series, giving `t = 0` at the first observation.
Override `start_time` when the FMP simulation clock must start before
the data begins — for example, when supplying a warm-up period or
aligning multiple boundary files to a common origin.

**In-memory vs. file output:** Omitting `out_file` returns the formatted
lines as a character vector, which is convenient for inspection
(`cat(lines, sep = "\n")`) and unit testing without touching the file
system. Supply `out_file` to write directly to disk; parent directories
are created automatically.

Inputs are validated first (object classes and the lengths of
`gauge_ids` and `ied_refs`), so nothing is written if they are wrong.
Mixed `period_name` values across `flows` (for example daily and
15-minute) are allowed but raise a warning, because the outer join then
leaves `NA` where timesteps do not coincide.

The merge assumes each series has at most one reading per `dateTime`; a
duplicated timestamp inside one series would be matched against every
reading at that time in the others and so add rows. The merged table is
sorted by time before the relative hours are computed. A `start_time`
later than some readings gives negative hours rather than an error.

Flow values are written as supplied (the layout assumes m3/s; no unit
conversion or check is made) to three decimal places, as is the time
column. `NA` is replaced by `na_fill` before formatting, so
`na_fill = 0` appears as `0.000` while the default leaves an empty cell.
Header rows 1 and 2 are padded with empty cells so that every line has
one field for the time column plus one per site. Use
[`read_bronze()`](https://jonpaynea.github.io/reach.io/reference/read_bronze.md)
to obtain flow objects from the store, and
[`format_for_pdm()`](https://jonpaynea.github.io/reach.io/reference/format_for_pdm.md)
for PDM for PCs.

## See also

[`format_for_pdm()`](https://jonpaynea.github.io/reach.io/reference/format_for_pdm.md)
for PDM for PCs output;
[`apply_rating()`](https://jonpaynea.github.io/reach.io/reference/apply_rating.md)
to convert level data to flow before exporting.

## Examples

``` r
if (FALSE) { # \dontrun{
# Single site
lines <- format_for_fmp(
  list(Bruton = flow_obj),
  title     = "Somerset_boundaries",
  comment   = "EA operational export 2024-01-15",
  gauge_ids = "405553"
)
cat(paste(lines[1:6], collapse = "\n"))

# Multiple sites — write directly to file
format_for_fmp(
  list(Bruton = flow1, Wincanton = flow2),
  title     = "Somerset_boundaries",
  gauge_ids = c("405553", "365943"),
  out_file  = "outputs/Somerset_boundaries.csv"
)
} # }
```
