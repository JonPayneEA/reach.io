# Fetch readings for a single measure (synchronous API)

Calls `/hydrology/id/measures/{measure}/readings` and returns the result
as a `data.table`. The default API cap of 100,000 rows is overridden to
the hard maximum of 2,000,000. For larger requests use
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
with `method = "batch"`.

## Usage

``` r
fetch_readings(
  measure_notation,
  from_date,
  to_date,
  limit = API_HARD_LIMIT,
  observation_type = NULL
)
```

## Arguments

- measure_notation:

  Character. Unique measure ID — the `notation` column from
  [`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md),
  e.g. `"abc123-flow-m-86400-m3s-qualified"`.

- from_date:

  Character. Start date (inclusive) in `"YYYY-MM-DD"` format.

- to_date:

  Character. End date (exclusive) in `"YYYY-MM-DD"` format.

- limit:

  Integer. Maximum rows to return. Defaults to `API_HARD_LIMIT`
  (2,000,000). Reduce for quick spot checks.

- observation_type:

  Character or `NULL`. `"Qualified"` for quality-controlled data,
  `"Measured"` for raw. `NULL` returns both.

## Value

A `data.table` of readings with columns `dateTime`, `date`, `value`,
`quality`, `completeness`, and `measure_notation`. Returns an empty
`data.table` if no readings exist for the period.

## Details

- **One request, no paging.** Exactly one HTTP request is made and its
  items are taken as they come. If the range holds more than `limit`
  rows the result is silently truncated;
  [`make_date_chunks()`](https://jonpaynea.github.io/reach.io/reference/make_date_chunks.md)
  and
  [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
  exist to keep each call below that.

- **No pacing or retries.** This function does not sleep or retry, so a
  caller looping over many measures or chunks must pause between calls
  to respect the EA fair-use request (one request at a time).

- **Errors.** An HTTP error status raises an error (via
  [`httr::stop_for_status()`](https://httr.r-lib.org/reference/stop_for_status.html));
  an empty response is not an error and returns an empty `data.table`.

- **Date bounds.** `from_date` is sent as `mineq-date` (inclusive) and
  `to_date` as `max-date` (strictly before), so adjacent ranges that
  share a boundary neither overlap nor leave a gap.

- **Types.** `date` is returned as `Date` and `dateTime` as UTC
  `POSIXct`, identically to the batch path.

- Nothing is written to disk; for Bronze output use
  [`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
  with `output = "disk"`.

## Examples

``` r
if (FALSE) { # \dontrun{
fetch_readings(
  "abc123-flow-m-86400-m3s-qualified",
  from_date = "2022-01-01",
  to_date   = "2023-01-01"
)
} # }
```
