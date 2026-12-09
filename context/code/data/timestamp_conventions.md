# Timestamp conventions

Every timestamped file we read or write for CAIRO must say what its times record: which clock, which zone, and whether a stamp marks the start or end of its interval. This note states the convention, what CAIRO assumes, and how each dataset is stored today. Known violations are tracked in Linear RDP-290 (GitHub issue #594).

CAIRO paths below are relative to the installed package (`.venv/lib/python3.*/site-packages/cairo/`), pinned at commit `09a4d7f` in `uv.lock`.

## The rule

| Kind of file                                        | Stored as                                                                   | Clock                                    | Interval       |
| --------------------------------------------------- | --------------------------------------------------------------------------- | ---------------------------------------- | -------------- |
| Raw RTO or other source data                        | tz-aware (UTC preferred)                                                    | any, as long as the zone is in the dtype | as the source  |
| Marginal-cost 8760s we write                        | tz-aware in the utility's standard zone (`standard_tz(utility)`), 8760 rows | local **standard** time (no DST)         | hour-beginning |
| ResStock hourly loads (external, read as delivered) | naive, 8760 rows                                                            | local standard time                      | hour-beginning |
| CAIRO output `billing_kwh_8760.parquet`             | tz-aware in the utility's standard zone                                     | local standard time                      | hour-beginning |

Never write a naive timestamp. A naive column carries no zone, so a reader cannot tell standard time from prevailing (DST-observing) time or UTC.

Marginal-cost 8760s written under this rule go under `s3://data.sb/switchbox/marginal_costs_v2/`, never next to the naive files under `marginal_costs/`. A directory scan of one prefix then never mixes naive and tz-aware files. Naive files under `marginal_costs/` are legacy: they stay as they are, and readers treat them as Eastern standard (CT, MD, NY and RI are the only states there).

**Why the standard zone and not UTC.** Parquet stores every tz-aware timestamp as UTC instants. The zone is a label in the schema, so an `EST` file and a `UTC` file of the same hours hold identical values. The label only decides what `dt.year()`, `dt.month()` and `dt.hour()` return before any conversion. Labelled in the utility's standard zone, those return the local year, month and hour that CAIRO, tariffs and reports use. Labelled `UTC`, a local 2025 8760 reads as 8,755 hours of 2025 and 5 of 2026, which is how monthly kWh went wrong in RDP-290. Raw source data stays UTC because only pipeline code reads it, and pipeline code always converts. Changing a label later is one `dt.convert_time_zone` call and does not change the stored values.

Each utility has two clocks:

- **Standard time** aligns data: loads, marginal costs, and bills all line up on it.
- **Prevailing time** (the IANA zone, e.g. `America/New_York`) is the clock tariff TOU windows are written in.

Each utility's zone lives on its record in `UTILITIES` (`utils/utility_codes.py`), in the `timezone` field.

## What CAIRO assumes

CAIRO does no DST handling anywhere. Its only time-zone operation is `tz_localize` in `__apply_time_zone__` (`cairo/rates_tool/loads.py:2960-2962`), which labels naive stamps without shifting them. Its config says so directly (`cairo/rates_tool/config.py:105`): "all load ignores daylight savings in the timestamp but has it built in in the load patterns".

- **TOU periods.** `_add_datetime_indicators` derives `month`, `hour`, and `day_type` from `time.dt.month`, `.dt.hour`, and `.dt.weekday` (`cairo/rates_tool/loads.py:1582-1584`). Those columns are merged against the tariff's month by hour by day-type schedule (`loads.py:1541-1545`). The same columns group tiered energy bills (`loads.py:1916`) and demand charges (`loads.py:2180`). With standard-time input, a TOU window defined in clock time is applied one hour late (in clock terms) during DST.
- **`force_tz` cannot add DST.** Localizing standard-time stamps to `America/New_York` raises a "nonexistent time" error at the spring-forward gap, because standard-time data has a 02:00 stamp on that day. Pass a fixed-offset zone (e.g. `EST`) or nothing.
- **Our billing patch.** `utils/mid/patches.py` replaces CAIRO's per-period billing with a vectorized version that reads month, hour, and weekday off the same index (`patches.py:456-458`). If any tariff in a run is tiered or combined, it falls back to CAIRO's own path (`patches.py:374-377`). Both paths read the same clock.
- **Marginal costs.** CAIRO's own Cambium loader hard-codes `EST` (`cairo/utils/marginal_costs/marginal_cost_calculator.py:47,109`). Our loaders in `utils/cairo.py` do the same: `_load_cambium_marginal_costs` (`utils/cairo.py:168`), `_load_supply_mc_column` (`:222-225`), `load_dist_and_sub_tx_marginal_costs` (`:443`), and `load_bulk_tx_marginal_costs` (`:495`).

## ResStock loads

`res_2024_amy2018_2` hourly loads, fetched with buildstock-fetch, are naive, local standard time, hour-beginning.

- **Stamps.** A building file has 8760 unique hours. `2018-03-11 02:00` (nonexistent in prevailing time) is present, and `2018-11-04 01:00` (repeated in prevailing time) appears once.
- **Behavior follows clock time.** Across 400 NY buildings, the daily shape of plug loads, hot water (electric and gas), and interior lighting shifts one hour earlier on the stamps in the week after DST starts (2018-03-11), and back after it ends (2018-11-04). The hot-water morning peak moves from 10:00 to 09:00. Occupant schedules are in prevailing time, recorded on a standard-time axis.
- **Hour-beginning.** The source 15-minute stamps are interval-ending. buildstock-fetch (1.6.7) subtracts 15 minutes, truncates to the hour, and sums (`buildstock_fetch/loadcurves.py:159-164`).
- **Year shift.** CAIRO shifts 2018 stamps to the target year so weekdays line up. For 2018 to 2025 that is two days, which maps the 2018 DST dates onto 2025's (2018-03-11 to 2025-03-09, 2018-11-04 to 2025-11-02). Other year pairs may not line up.

## Cambium

`timestamp` is Eastern Standard Time and `timestamp_local` is local standard time. Both are hour-beginning and ignore DST (`context/docs/cambium_2024.md:331`). Our loader, `_load_cambium_marginal_costs`, reads `timestamp` (`utils/cairo.py:103-168`), which is correct only for balancing areas in the Eastern zone.

## Per-dataset status

"Correct" means the file follows the rule above. Known issues are tracked in RDP-290.

| Dataset                                    | Location                                                              | Stored as         | Clock                                                             | Notes                                                                                                                                                                                                                       |
| ------------------------------------------ | --------------------------------------------------------------------- | ----------------- | ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ResStock hourly loads                      | `s3://data.sb/nrel/resstock/res_2024_amy2018_2/load_curve_hourly/`    | naive             | local standard, hour-beginning                                    | Correct. See above.                                                                                                                                                                                                         |
| Cambium                                    | `s3://data.sb/nrel/cambium/`                                          | naive             | `timestamp` EST, `timestamp_local` local standard; hour-beginning | Correct for Eastern BAs.                                                                                                                                                                                                    |
| RTO-based MC 8760s (supply, bulk Tx, dist) | `s3://data.sb/switchbox/marginal_costs/`                              | naive             | local **prevailing**                                              | Known issue. Built by stripping the zone after converting to `America/New_York` (`utils/data_prep/marginal_costs/supply_utils.py:244-259,326-330`), then localized as `EST` by the loaders, so MCs are 1 h late during DST. |
| MC 8760s written after RDP-290             | `s3://data.sb/switchbox/marginal_costs_v2/`                           | tz-aware          | utility's standard zone, hour-beginning                           | Target convention. None written yet.                                                                                                                                                                                        |
| CT distribution month-hour MC              | `s3://data.sb/switchbox/marginal_costs/`                              | naive             | local prevailing                                                  | Known issue, same as above.                                                                                                                                                                                                 |
| `zero.parquet` supply files                | `s3://data.sb/switchbox/marginal_costs/`                              | naive             | none in effect (all zeros)                                        | Built by `utils/data_prep/marginal_costs/supply/generate_zero_supply_mc.py`. Values are zero, so the clock does not matter.                                                                                                 |
| ISO-NE zone and utility loads, LMP         | `data/isone/`                                                         | tz-aware          | `America/New_York`                                                | Correct (`data/isone/hourly_demand/fetch_isone_zone_loads.py:225`).                                                                                                                                                         |
| PJM utility loads and LMP                  | `data/pjm/`                                                           | tz-aware          | derived from UTC                                                  | Correct (`data/pjm/fetch_lmp.py:286-307`).                                                                                                                                                                                  |
| NYISO zone and utility loads               | `data/nyiso/hourly_demand/`                                           | tz-aware          | `America/New_York`                                                | Known issue. Parsed with `ambiguous="earliest"` (`fetch_nyiso_zone_loads.py:141-155`), so the repeated fall-back hour is stamped twice as EDT, and the two rows are summed in utility aggregation.                          |
| NYISO RT LBMP                              | `data/nyiso/lbmp/`                                                    | tz-aware          | `America/New_York`                                                | Known issue. Stamps are 5-minute interval-**ending**, despite the column name `interval_start_est` (`convert_lbmp_zonal_zips_to_parquet.py:83-100`).                                                                        |
| EIA-930 zone loads                         | `data/eia/hourly_loads/`                                              | tz-aware          | converted from UTC to the configured local zone                   | Known issue, no current consumer. EIA `period` is hour-ending, so stamps are 1 h late (`fetch_zone_loads_parquet.py:328-338`).                                                                                              |
| OCC-863 Attachment 4 rate-class loads      | `data/eversource/occ863/`                                             | naive             | local prevailing                                                  | Known issue, no current consumer.                                                                                                                                                                                           |
| CAIRO `billing_kwh_8760.parquet`           | run output dir under `s3://data.sb/switchbox/cairo/outputs/hp_rates/` | naive             | **UTC**                                                           | Known issue. `prepare_billing_kwh` takes `.values` of an `EST`-aware index, which yields UTC (`utils/mid/patches.py:264-265`).                                                                                              |
| Master bills                               | `.../hp_rates/<state>/all_utilities/<batch>/`                         | `month` strings   | bills on EST months; `elec_grid_kwh` on UTC months                | Known issue. `elec_grid_kwh` is summed by month from `billing_kwh_8760` (`utils/post/build_master_bills_prefect.py:302-320`), so month edges differ by 5 h from the bills.                                                  |
| Tariffs (URDB JSON)                        | `rate_design/hp_rates/<state>/config/tariffs/`                        | rules, not stamps | clock (prevailing) time                                           | TOU schedules are month by hour by weekday/weekend grids in clock time.                                                                                                                                                     |

## Batches run before the fixes

Batches run before the RDP-290 fixes bill TOU on standard time and use marginal costs that are one hour late during DST. They are not regenerated. Compare them with later batches with that in mind.
