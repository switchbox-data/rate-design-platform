# NY bulk transmission marginal costs

How NY bulk transmission marginal costs are derived and applied with
`constraint_group` and locality-based terminology.

## Derivation script

`data/nyiso/transmission/derive_tx_values.py`

CLI:
`--path-projects-csv <input> --path-output-csv <output> [--path-constraint-groups-csv <output>]`

Outputs:

- `s3://data.sb/nyiso/bulk_tx/ny_bulk_tx_values.csv`
  - columns: `gen_capacity_zone`, `v_avg_kw_yr`
- `s3://data.sb/nyiso/bulk_tx/ny_bulk_tx_constraint_groups.csv`
  - columns: `nested_localities_str`, `constraint_group`, `v_constraint_group_kw_yr`, `tightest_nested_locality`, `paying_localities`

## Input schema

`data/nyiso/transmission/csv/ny_bulk_tx_projects.csv`

Key columns:

- `scenario`
- `project`
- `receiving_localities` (pipe-delimited nested locality tokens)
- `annual_benefit_m_yr`
- `delta_mw`
- `exclude`

## Locality model

Nested localities (overlapping, canonical NYISO zone names):

- `NYCA = WEST, GENESE, CENTRAL, NORTH, MHK_VL, CAPITL, HUD_VL, MILLWD, DUNWOD, N.Y.C., LONGIL`
- `LHV = HUD_VL, MILLWD, DUNWOD, N.Y.C.`
- `NYC = N.Y.C.`
- `LI = LONGIL`

Paying localities (disjoint):

- `ROS` (WEST through CAPITL)
- `LHV` (HUD_VL through N.Y.C.)
- `NYC` (N.Y.C.)
- `LI` (LONGIL)

Mapping from nested-locality sets to paying-locality sets is implemented in
`NESTED_TO_PAYING_LOCALITIES`.

### Why benefits are assigned to receiving load, not the line

The NYISO AC Transmission, Addendum, and LI Export studies report annual
benefits at **interfaces** (e.g. UPNY-ConEd), i.e. corridor-level increments
of transfer capability, not zone-level costs. We assign each project's value to
the load whose customers benefit from that capability (`receiving_localities`),
not to where the line physically sits. This is the same principle as ICAP: a
locality capacity price reflects the value of serving load in that locality.
A project that expands transfer across UPNY-ConEd lets downstate load reach
cheaper upstate generation, so its value lands on the downstate localities.
Multi-locality utilities (e.g. ConEd: NYC + LHV) blend locality values by the
zone mapping's `capacity_weight`, exactly as for generation capacity.

ROS is the exception. The NYISO export-oriented studies show net-negative
incremental benefit for upstate zones (A–F), because those projects are built to
move power downstate. So ROS-paying values come from NiMo's MCOS bulk
transmission projects (≥230 kV, scenario `NiMo MCOS (Bulk TX)` →
`nimo_mcos`), using undiluted `$/kW-yr` per project MW, the same treatment as
generation capacity MC. ROS and the downstate localities therefore come from
different sources (utility infrastructure LRMC vs NYISO interface benefits) and
are not strictly ordered relative to each other.

## Derivation stages

1. `prepare_projects_for_derivation`
   - validate required columns
   - drop `exclude=True`
   - drop invalid `delta_mw`
   - map `scenario -> constraint_group`
   - canonicalize `receiving_localities -> nested_localities_str`
2. `collapse_scenario_variants`
   - average scenario variants per `(project, delta_mw, nested_localities_str, constraint_group)`
3. `compute_constraint_group_secant_vavg`
   - cumulative secant calculation per `(nested_localities_str, constraint_group)`
4. `annotate_constraint_group_paying_localities`
   - add `paying_localities`
5. `assign_constraint_groups_to_paying_localities` + `compute_paying_locality_vavg`
   - aggregate `v_avg_kw_yr` for `ROS/LHV/NYC/LI`

## Generation script

`utils/data_prep/marginal_costs/run_allocation.py`, with the NY `bulk_tx` block in `rate_design/hp_rates/ny/config/marginal_costs/allocation.yaml`. The constraint-group and zone-load readers are `nyiso_scr_components` in `utils/data_prep/marginal_costs/inputs/nyiso.py`.

CLI:
`--config <allocation.yaml> --component bulk_tx --utility <name> --year <YYYY> [--load-year <YYYY>] [--upload]`

High-level flow:

1. Load `ny_bulk_tx_constraint_groups.csv`.
2. Average `v_constraint_group_kw_yr` over the constraint groups that list each paying locality (`ROS`, `LHV`, `NYC`, `LI`) to get one `$/kW-yr` per paying locality (`compute_paying_locality_costs`).
3. Read the utility's ICAP rows from the zone mapping (`icap_locality`, `gen_capacity_zone`, `capacity_weight`). Map each `icap_locality` to a nested locality (`NYCA`, `GHIJ` → `LHV`, `NYC`, `LI`).
4. Build a load profile for each of those nested localities by summing NYISO zone loads (`s3://data.sb/nyiso/hourly_demand/zones/`).
5. For each ICAP row, allocate the paying locality's `$/kW-yr` × `capacity_weight` onto that row's nested-locality load with seasonal SCR exceedance (`seasonal_scr_exceedance` in `methods/seasonal_scr_exceedance.py`; see [seasonal_scr_exceedance_allocation.md](../../methods/marginal_costs/seasonal_scr_exceedance_allocation.md)), and sum the rows into one utility signal. `inputs/nyiso.py` chooses the scalar and the load; the formula lives in the method script. When `--load-year` differs from `--year`, the loader remaps the load onto the output year before that call, and the runner then aligns the result to the Cairo 8760.
6. Save 8760 output to:
   `s3://data.sb/switchbox/marginal_costs/ny/bulk_tx/utility={utility}/year={year}/data.parquet`

## Load year / output year separation

The `--year` argument controls the output year (partition key, output timestamps). The `--load-year` argument controls which year's NYISO zone loads are used for SCR peak identification. When they differ, the loader remaps load timestamps from load_year to year via `dt.offset_by()` before allocation.

### Justfile control

`BULK_TX_LOAD_YEAR` in `rate_design/hp_rates/ny/state.env` controls the load year for bulk TX MC generation. The NY Justfile reads it via `env_var('BULK_TX_LOAD_YEAR')` and passes it as `--load-year` to `run_allocation.py`. Each MC pipeline (supply energy, supply capacity, bulk TX, dist/sub-TX) has its own load year variable in `state.env`.
