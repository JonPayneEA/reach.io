# From riskyData and mappER to the reach packages

This began as a plan for two packages, `reach.hydro` and `reach.basin`. Both are built, and some of the
work planned for them went to other packages. This note says where each piece is now. For how the
packages fit together, see `docs/package-map.md` in `flode`.

## Coming from riskyData or mappER

| Before | Now |
|---|---|
| `riskyData::loadAPI()` | `reach.io::find_stations()`, then `reach.io::download_hydrology()` |
| `riskyData::exceed()` | No direct match. `reach.hydro::peaks_over_threshold()` for flood peaks; `reach.forcing::find_events()` for storms and the flow they caused |
| `riskyData::cumsumNA()` | `reach.io::cumsum_na()` |
| `HydroImportFactory$new()` | `reach.utils::hydro_series()` |
| `$hydroYearDay()` | `as.Date(dateTime) - as.Date(water_year_bounds(water_year(dateTime))$start) + 1`, with `reach.utils` |
| `$postOrder()` | `data.table::setorder(dt, dateTime)` |
| `mappER::loadCatchment()` | `reach.basin::load_catchment()` |
| `mappER::teeSun()`, `intersectPoly()` and `gaugeProp()` | `reach.basin::thiessen_weights()` |

## Coming from the inception analysis script

`flode::inception_report()` does the whole of it from one settings file. Each step also works by itself:

| Step | Function |
|---|---|
| Season of events | `reach.viz::plot_event_season()` |
| Flow or level by water year | `reach.viz::plot_water_years()` |
| Cumulative rain by water year | `reach.viz::plot_cumulative_rain()` |
| Average annual rain | `reach.forcing::average_annual_rain()` |
| Weighted rain from several gauges | `reach.forcing::areal_rainfall()` |
| Average annual rain (SAAR) from a grid | `reach.basin::saar_at_gauges()`, `reach.basin::saar_at_areas()` |
| Weights adjusted for SAAR | `reach.basin::saar_adjusted_weights()` |
| Weights by elevation | `reach.basin::elevation_weights()` |
| Hypsometric curve | `reach.basin::plot_hypsometric_curve()` |

`saar_adjusted_weights()` keeps the weights and the SAAR factors apart, where the script gave a table of
three methods. The inception report works out the script's rescaled weights and their rainfac from them.

## The rest of the plan

| Planned | Now |
|---|---|
| One function for every kind of weight | `reach.basin::gauge_to_catchment_weights()` |
| Nested and overlapping catchments | `reach.basin::catchment_overlap_matrix()` |
| Catchment rain from radar grids | `reach.basin::extract_radar_rainfall()` |
| Catchment descriptors from national datasets | `reach.basin::extract_catchment_attrs()` |
| Readings interpolated onto a grid | `reach.basin::spatial_interpolate_readings()` |
| Gauges joined to flood warning areas | `reach.basin::assign_flood_warning_areas()` |
| Flood extent, observed and compared | `reach.basin::fetch_sentinel_extent()`, `reach.basin::compare_flood_extent()` |
| Areal reduction factor | `reach.hydro::feh_arf()` |
| QMED from descriptors | `reach.hydro::qmed_cds()`; adjust it with `qmed_urban()` and `qmed_donor_adjust()` |
| Travel times between gauges | Distances only, from `reach.basin::travel_time_matrix()`. Divide by a velocity for a time |

What is still to come in `reach.io` itself is in `UPCOMING_FEATURES.md`.
