# Hourly and daily quality limits: the results

How the hourly and daily limits in `promote_to_silver()` were set, in December 2026. `DATA_CHECKS.md`
has the summary. Nothing here is installed with the package.

| File | What it holds, one for each kind of series |
|---|---|
| `share_marked_*.csv` | Share of readings marked by the 15-minute limits and by the limits for the step |
| `candidates_*.csv` | Each check on its own, at every limit tried: readings marked, and how many have a fault known from the 15-minute record |
| `planted_*.csv` | Share of planted faults found, 400 of each |
| `run.R` | Makes them all |

The kinds are `hourly_reading` (the reading on the hour), `hourly_mean` and `daily_mean` (09:00 to 09:00).

## Running it again

The records are open EA Hydrology API data. They are too big to keep here. `run.R` takes them as one
`.rds` file: a list of `flow` and `level`, each a named list of data tables, one for each gauge and
water year, with the columns

- `t`: seconds since 1970, every 900 with none skipped
- `value`: m³/s or m
- `quality`: the EA's word for the reading
- `sample`: a label for the set of gauges it came from

```
Rscript run.R records.rds daily_mean
```
