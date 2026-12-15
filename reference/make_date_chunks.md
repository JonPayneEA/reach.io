# Split a date range into annual chunks

Breaks a wide date range into year-by-year intervals to keep individual
synchronous API calls well within the 2,000,000-row hard limit.
Especially important for 15-minute data where a single year can be
~35,000 rows per station.

## Usage

``` r
make_date_chunks(from_date, to_date)
```

## Arguments

- from_date:

  Character. Start date in `"YYYY-MM-DD"` format.

- to_date:

  Character. End date in `"YYYY-MM-DD"` format.

## Value

A `data.table` with columns `chunk_from` and `chunk_to`, one row per
annual chunk. The final chunk's `chunk_to` is capped at `to_date`.

## Details

Chunks are anchored to `from_date`, not to calendar years: each chunk
starts on the anniversary of `from_date`, so `"2019-06-01"` gives
June-to-June chunks. Each `chunk_to` equals the next `chunk_from`;
because the API treats the start as inclusive and the end as exclusive
(see
[`fetch_readings()`](https://jonpaynea.github.io/reach.io/reference/fetch_readings.md))
the chunks tile the range with no overlap and no gap. Bounds are
returned as `"YYYY-MM-DD"` character strings ready to pass straight to
[`fetch_readings()`](https://jonpaynea.github.io/reach.io/reference/fetch_readings.md).
Pure date arithmetic: no network requests and no side effects.
[`fetch_from_hde()`](https://jonpaynea.github.io/reach.io/reference/fetch_from_hde.md)
and
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
both use it.

## Examples

``` r
make_date_chunks("2019-06-01", "2022-03-01")
#>    chunk_from   chunk_to
#>        <char>     <char>
#> 1: 2019-06-01 2020-06-01
#> 2: 2020-06-01 2021-06-01
#> 3: 2021-06-01 2022-03-01
#    chunk_from   chunk_to
# 1: 2019-06-01 2020-06-01
# 2: 2020-06-01 2021-06-01
# 3: 2021-06-01 2022-03-01
```
