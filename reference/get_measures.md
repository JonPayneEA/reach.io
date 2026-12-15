# Get measure metadata from the EA Hydrology API

Fetches the full list of available measurement time series for a given
parameter type, filtered by temporal resolution and optionally by value
statistic. Returns a `data.table` that includes `station.wiskiID` and
`station` (the full station URI), which can be used to filter to
specific stations after fetching rather than making multiple per-station
API calls.

## Usage

``` r
get_measures(
  parameter = c("rainfall", "flow", "level"),
  period_name = NULL,
  value_type = NULL,
  limit = 5000
)
```

## Arguments

- parameter:

  Character. One of `"rainfall"`, `"flow"`, or `"level"`.

- period_name:

  Character or `NULL`. `"daily"` or `"15min"`. Defaults to the
  parameter's built-in default (currently `"15min"` for all three).

- value_type:

  Character or `NULL`. Value statistic filter, e.g. `"mean"`, `"min"`,
  `"max"`, `"instantaneous"`, `"total"`. `NULL` uses the parameter
  default. `"all"` skips the filter entirely.

- limit:

  Integer. Maximum number of measures to return. Default 5000.

## Value

A `data.table` of measure metadata. Key columns include `notation` (the
measure ID used in readings requests), `station` (full station URI),
`station.label`, `station.wiskiID`, `periodName`, `unitName`,
`valueType`, and `parameter`.

## Details

For the common case where you already know which stations you want,
[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md)
returns measure notations directly in its `measure_notation` column,
avoiding a second API call entirely.

A single request is made, with no paging: at most `limit` measures come
back, so for a wide query (every 15-minute rainfall gauge, say) check
the row count against `limit` before assuming the list is complete. An
empty result gives a warning and an empty `data.table`, not an error; an
HTTP error status is raised. Unlike
[`find_stations()`](https://jonpaynea.github.io/reach.io/reference/find_stations.md),
the columns are the API's own (flattened `station.*` fields,
`periodName`, `valueType`), with no parsing of the notation into
`period` / `value_type`, and the `notation` column is already the
measure ID. Only `parameter` is validated
([`match.arg()`](https://rdrr.io/r/base/match.arg.html)); `period_name`
and `value_type` go to the API as given, except that
`value_type = "all"` omits the `valueType` filter. Nothing is written to
disk.
[`download_hydrology()`](https://jonpaynea.github.io/reach.io/reference/download_hydrology.md)
calls this only when no station identifiers are supplied.

## Examples

``` r
if (FALSE) { # \dontrun{
# All daily mean flow measures
all_flow <- get_measures("flow")

# Filter to specific stations by WISKI ID after fetching
all_flow[`station.wiskiID` %in% c("SS92F014", "S11512_FW")]

# All 15-minute rainfall measures
get_measures("rainfall", period_name = "15min")

# All level statistics (min, max, instantaneous)
get_measures("level", value_type = "all")
} # }
```
