# Find stations matching a set of identifiers

Looks up stations from the EA Hydrology API by one or more identifier
types and returns a `data.table` with **one row per measure** (time
series) available at each matched station. Multiple identifier types can
be supplied simultaneously — results are pooled and de-duplicated by
station.

## Usage

``` r
find_stations(
  names = NULL,
  wiski_ids = NULL,
  rloi_ids = NULL,
  notations = NULL,
  lat = NULL,
  long = NULL,
  dist = NULL
)
```

## Arguments

- names:

  Character vector or `NULL`. Fuzzy station name search using the API's
  `search` parameter.

- wiski_ids:

  Character vector or `NULL`. WISKI identifiers, e.g. `"SS92F014"`.

- rloi_ids:

  Character vector or `NULL`. River Levels on the Internet identifiers,
  e.g. `"5022"`.

- notations:

  Character vector or `NULL`. Station SUID/notation values, e.g.
  `"c46d1245-e34a-4ea9-8c4c-410357e80e15"`.

- lat:

  Numeric or `NULL`. Latitude for proximity search. Must be supplied
  with `long` and `dist`.

- long:

  Numeric or `NULL`. Longitude for proximity search.

- dist:

  Numeric or `NULL`. Search radius in km.

## Value

A `data.table`, one row per measure, with columns:

- `label`:

  Station name.

- `notation`:

  Station SUID.

- `wiskiID`:

  WISKI identifier (where available).

- `RLOIid`:

  River Levels on the Internet identifier (where available).

- `lat`, `long`, `easting`, `northing`:

  Coordinates.

- `riverName`:

  Associated river name (where available).

- `measure_notation`:

  Measure notation — the ID passed to the readings endpoint, e.g.
  `"<uuid>-flow-i-900-m3s-qualified"`.

- `station.notation`:

  Deprecated alias of `measure_notation` (misleading name kept for
  backwards compatibility).

- `parameter`:

  `"rainfall"`, `"flow"` or `"level"`.

- `value_type`:

  e.g. `"mean"`, `"instantaneous"`, `"total"`.

- `period`:

  `"15min"` or `"daily"`.

Returns an empty `data.table` if no stations are found.

## Details

The measure notation is parsed into `parameter`, `value_type` and
`period` columns, so a second call to
[`get_measures()`](https://jonpaynea.github.io/reach.io/reference/get_measures.md)
is not needed for the common case where you already know which stations
you want. Only rainfall, flow and level measures are returned.

- **Requests.** One request is made per name, WISKI ID, RLOIid and
  notation supplied, plus one for the proximity search, in that order.
  They run sequentially and are not paced by this function (no sleep),
  so very long identifier vectors are best batched by the caller. No
  files are written.

- **Not-found handling.** A WISKI ID, RLOIid or notation that matches no
  station gives a warning; a name or proximity search that finds nothing
  only prints a message. If nothing at all is found, or no matched
  station has a rainfall, flow or level measure, an empty `data.table`
  is returned (not an error), so callers should check
  [`nrow()`](https://rdrr.io/r/base/nrow.html).

- **Proximity search.** Used only when `lat`, `long` and `dist` are all
  supplied; if any is missing the other two are silently ignored.

- **Pooling.** Results from all identifier types are stacked and
  de-duplicated on the station notation, so a station found twice (say
  by name and by WISKI ID) appears once, with one row per measure.

- **Measure parsing.** Each measure's `measure_notation` is the final
  path component of its API URI. `parameter`, `value_type` and `period`
  are parsed from it (`"m"` becomes `"mean"`, `"i"` `"instantaneous"`,
  `"900"` `"15min"`, `"86400"` `"daily"`; other codes pass through
  unchanged). A notation that does not start with a station UUID gets a
  warning and `NA` fields, and is then dropped by the
  rainfall/flow/level filter.

- Station-level columns that are list-valued in the API response are
  collapsed to comma-separated strings.

## Examples

``` r
if (FALSE) { # \dontrun{
stns <- find_stations(wiski_ids = "SS92F014")

# One row per measure available at the station
stns[, .(label, wiskiID, parameter, period, value_type, measure_notation)]

# Other lookup methods
find_stations(names = "Thames")
find_stations(rloi_ids = c("5022", "7001"))
find_stations(notations = "c46d1245-e34a-4ea9-8c4c-410357e80e15")
find_stations(lat = 51.5, long = -1.8, dist = 10)

# Combine methods — results are pooled and de-duplicated
find_stations(wiski_ids = "SS92F014", lat = 51.5, long = -1.8, dist = 10)
} # }
```
