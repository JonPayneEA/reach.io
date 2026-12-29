# Read a catchment average exported from HYRAD

Reads the CSV HYRAD writes for a catchment's average rain (such as H19
radar) or evaporation (such as MOSES). The lines about the export at the
top are skipped: the data start under the headings
`Year,Month,Day,Minutes,Date,Time`, wherever those come. The file's own
heading says whether it holds rain, `rainfall(mm)`, or evaporation,
`evaporation(mmpday)`.

## Usage

``` r
read_hyrad(path, id = NULL)
```

## Arguments

- path:

  The CSV file.

- id:

  The catchment to read, where the file has an `ID` column with more
  than one.

## Value

A series object from
[`reach.utils::hydro_series()`](https://rdrr.io/pkg/reach.utils/man/hydro_series.html),
for `"rainfall"` or `"pe"`. Its readings have a `coverage` column where
the file has one for areal coverage.

## Details

**Times** are as the file has them, in GMT. HYRAD's own settings decide
whether a time is the start or the end of its step, and the file does
not say which, so nothing is shifted.

**Evaporation** is in mm a day in the file. It comes back in mm per
step, so a daily file is unchanged. A value that is missing, or below
zero, comes back as `NA`.

## See also

[`double_mass_plot()`](https://jonpaynea.github.io/reach.io/reference/double_mass_plot.md)
to set radar rain against gauges;
[`format_for_pdm()`](https://jonpaynea.github.io/reach.io/reference/format_for_pdm.md).

## Examples

``` r
file <- tempfile(fileext = ".csv")
writeLines(c("Made-up export", "Catchment: Practice Brook",
             "Year,Month,Day,Minutes,Date,Time,rainfall(mm),Areal coverage",
             "2020,1,1,0,01/01/2020,00:00,0.2,100",
             "2020,1,1,15,01/01/2020,00:15,0.4,100"), file)
read_hyrad(file)
#> <reach.utils::FlodeRainfall_15min>
#> Slots (@):
#>   @parameter      rainfall
#>   @period_name    15min
#>   @from_date      2020-01-01
#>   @to_date        2020-01-01
#>   @n_measures     1
#>   @n_rows         2
#>   @downloaded_at  2026-12-29 16:34:23 UTC
#>   @readings       data.table [2 × 5], 0 missing
#>       $dateTime                POSIXct
#>       $date                    Date
#>       $value                   numeric
#>       $measure_notation        character
#>       $coverage                numeric
```
