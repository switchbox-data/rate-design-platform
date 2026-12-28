# ResStock `_sb` release pipeline: `data/resstock/main.py`

This document describes the unified Python pipeline (`data/resstock/main.py`) for preparing a Switchbox `_sb` ResStock release from the standard NREL release. This script consolidates what was previously a multi-step Justfile workflow into a single orchestrated pipeline with built-in provenance tracking.

The `resstock-sb-release` skill is the procedure. This file is the step reference and the constants. The legacy per-step Justfile recipes are in `resstock_data_preparation_run_order.md`.

---

## Relationship to the Justfile workflow

| Justfile step              | `main.py` equivalent                  | Status      |
| -------------------------- | ------------------------------------- | ----------- |
| 1. Fetch                   | Step 1a: fetch via bsf                | Implemented |
| 2. Prepare metadata        | Step 2a: `_modify_metadata`           | Implemented |
| 3. Utility assignment      | Step 2b: `_assign_utility`            | Implemented |
| 4. Copy standard -> `_sb`  | Step 1b: clone                        | Implemented |
| 5. Approximate non-HP load | Step 2c-i: `_approximate_non_hp_load` | Implemented |
| 6. Adjust MF electricity   | Step 2c-ii: `_adjust_mf_electricity`  | Implemented |
| 7. Sync `_sb` to EBS       | N/A (pipeline writes directly to EBS) | N/A         |
| 8. Aggregate load curves   | Step 2d: `_add_aggregate_loads`       | Implemented |
| 9. Upload aggregated to S3 | Step 2d: `_add_aggregate_loads`       | Implemented |
| Upload raw + `_sb` to S3   | Step 3: `_upload`                     | Implemented |
| Real-world checks          | Step 4: `run_post_pipeline_checks`    | Implemented |

---

## Invocation

```bash
uv run python -m data.resstock.main --state <STATE> [options]
```

Release-level defaults are loaded from `data/resstock/config.yaml`. State-specific settings (FIPS code, per-state flags, and utility assignment config) are loaded from `data/resstock/state_configs.yaml`. Utility assignment parameters (CRS, PUMA vintage, polygon filenames, excluded gas utilities) are nested under each state's `utility_assignment` key.

### Key CLI arguments

| Argument                       | Default                                        | Description                                                                         |
| ------------------------------ | ---------------------------------------------- | ----------------------------------------------------------------------------------- |
| `--state`                      | (required)                                     | One or more 2-letter state codes                                                    |
| `--upgrade-ids`                | state's `upgrade_ids`, else `0`–`5`            | Upgrade IDs to download. Omitted: `state_configs.yaml`, then `config.yaml`          |
| `--file-types`                 | `metadata load_curve_hourly load_curve_annual` | File types to fetch from NREL                                                       |
| `--sample`                     | `0` (all)                                      | Number of buildings to download (0 = full population)                               |
| `--identify-hp-customers`      | `True`                                         | Add `postprocess_group.has_hp`                                                      |
| `--identify-heating-type`      | `True`                                         | Add heating-type columns                                                            |
| `--identify-natgas-connection` | `True`                                         | Add `has_natgas_connection`                                                         |
| `--add-vulnerability-columns`  | per-state from `state_configs.yaml`            | Add LMI columns; defaults True for NY, False for RI. Pass True/False to override.   |
| `--approximate-non-hp-load`    | `True`                                         | Run k-nearest-neighbor HVAC substitution for each upgrade in `approx_upgrade_ids`   |
| `--adjust-mf-electricity`      | `True`                                         | Apply MF non-HVAC electricity adjustment (`mf_adj_upgrade_ids`: 00, 01, 02)         |
| `--adjust-gas-usage`           | `True`                                         | Step 2c-iii: scale hourly gas of all requested upgrades by one statewide factor     |
| `--gas-usage-eia-year`         | `2018`                                         | EIA-176 year for the gas factor (res. sales + transport ÷ weighted u00 ResStock)    |
| `--assign-utility`             | `True`                                         | Assign utilities for states with `utility_assignment` in `state_configs.yaml`       |
| `--electric-poly-filename`     | from `state_configs.yaml`                      | Electric utility polygon CSV; overrides config default                              |
| `--gas-poly-filename`          | from `state_configs.yaml`                      | Gas utility polygon CSV; overrides config default                                   |
| `--path-s3-gis-dir`            | `s3://data.sb/gis/utility_boundaries/`         | S3 directory for NY utility polygon CSVs                                            |
| `--add-monthly-loads`          | `True`                                         | Aggregate hourly → monthly and upload (needs `load_curve_hourly` in `--file-types`) |
| `--add-annual-loads`           | `True`                                         | Aggregate hourly → annual and upload (needs `load_curve_hourly` in `--file-types`)  |
| `--real-world-checks`          | `True`                                         | Step 4: compare upgrade-00 stock to EIA-861, EIA-176, ACS PUMS; warn only           |
| `--real-world-eia-year`        | AMY year in the release name                   | EIA-861 / EIA-176 year for step 4 (required for TMY releases)                       |
| `--path-s3-eia861-dir`         | `s3://data.sb/eia/861/electric_utility_stats`  | EIA-861 utility stats root for step 4                                               |
| `--notify`                     | `True` (`False` with `--sample`)               | Post the run outcome to Slack (`SLACK_WEBHOOK_URL` in `.env`); never fails the run  |
| `--aggregation-workers`        | `50`                                           | Parallel worker count for load curve aggregation                                    |
| `--path-output-dir`            | `/ebs/data/nrel/resstock`                      | Local EBS output root                                                               |
| `--path-s3-dir`                | `s3://data.sb/nrel/resstock`                   | S3 mirror root                                                                      |

### Example invocations

Full NY run. NY and RI default to upgrades `0` and `2` from `state_configs.yaml`. A state with no `upgrade_ids` list, including MD and CT, uses `0` through `5` from `config.yaml`.

```bash
uv run python -m data.resstock.main --state NY
```

MD sample run (10 buildings):

```bash
uv run python -m data.resstock.main \
  --state MD \
  --upgrade-ids 0 2 \
  --file-types metadata load_curve_hourly load_curve_annual \
  --sample 10
```

The `--add-vulnerability-columns` flag is not needed here — it defaults to the per-state value from `state_configs.yaml` (states without an entry default to `False`).

---

## Constants and configuration

### `data/resstock/config.yaml`

Default values for the pipeline. Anything passed as a CLI argument overrides these.

```yaml
resstock:
  release_year: 2024
  weather_file: amy2018
  release_version: 2
  upgrade_ids: ["0", "1", "2", "3", "4", "5"]
  file_types: [metadata, load_curve_hourly, load_curve_annual]
paths:
  output_dir: /ebs/data/nrel/resstock
  s3_dir: s3://data.sb/nrel/resstock
  s3_pums_dir: s3://data.sb/census/pums
  s3_eia861_dir: s3://data.sb/eia/861/electric_utility_stats
pums:
  survey: acs5
  year: "2021"
real_world_checks:
  tolerances: { ... } # see step 4
  ignore: []
```

### `data/resstock/state_configs.yaml`

Per-state configuration. Top-level keys are 2-letter state codes. Each entry has top-level fields (`state_fips`, `add_vulnerability_columns`) and a `utility_assignment` sub-key that specifies the state's assignment module and kwargs.

```yaml
NY:
  state_fips: "36"
  add_vulnerability_columns: true
  utility_assignment:
    module: data.resstock.utility_assignment.assign_utility_ny
    kwargs:
      state_crs: 2260
      puma_year: 2019
      electric_poly_filename: ny_electric_utilities_20260309.csv
      gas_poly_filename: ny_gas_utilities_20260309.csv
      excluded_gas_utilities: [bath, chautauqua, corning, fillmore, reserve, stlaw]
RI:
  state_fips: "44"
  add_vulnerability_columns: false
  utility_assignment:
    module: data.resstock.utility_assignment.assign_utility_ri
```

**`SUPPORTED_UTILITY_STATES` is derived from this file:** Any state whose config entry contains a `utility_assignment` key is automatically included in `SUPPORTED_UTILITY_STATES`. Adding `utility_assignment:` with a `module` is sufficient — no hardcoded set or `if`-branch needs updating.

**Dynamic dispatch:** `assign_utility.py` uses `importlib.import_module()` to load the module at `utility_assignment.module`, merges `utility_assignment.kwargs` with any CLI overrides (`--electric-poly-filename`, `--gas-poly-filename`, `--path-s3-gis-dir`), and calls `mod.assign_utility(metadata, **kwargs)`. Each state module is responsible for its own data loading and assignment logic.

### `SB_CLONE_EXCLUDED_FILE_TYPES` (module-level constant in `constants.py`)

```python
SB_CLONE_EXCLUDED_FILE_TYPES: frozenset[str] = frozenset({"load_curve_annual"})
```

File types that are fetched for the raw NREL release but **never copied to `_sb`**, never uploaded under the `_sb` prefix, and never validated against `_sb`. Currently contains only `load_curve_annual`.

**Why `load_curve_annual` is excluded (today):** The `_sb` release modifies `load_curve_hourly` in place (non-HP approximation, MF electricity adjustment). Copying unmodified NREL annual into `_sb` would disagree with those hourly edits. Sub-annual aggregation already in the pipeline is `load_curve_monthly` (step 2d).

**Status of `_sb` annual:** Produced in pipeline step 2d (`_add_aggregate_loads`) when `--add-annual-loads True`: one hourly read → annual row; consolidated annual joined to raw params. Details in **`resstock_sb_annual_load_curves.md`**. Raw `load_curve_annual` remains in `SB_CLONE_EXCLUDED_FILE_TYPES` so **clone** never copies NREL annual onto `_sb`; the generated file is uploaded from the aggregation step and expected by the manifest when `add_aggregate_loads` has run.

**How `_sb` annual stays consistent:**

1. Fetch hourly with **buildstock-fetch ≥ 1.6.6**.
2. After hourly modifications (after step 2c-ii), run step 2d with `--add-monthly-loads True --add-annual-loads True` (both default True).
3. Keep `_modify_metadata` reading `load_curve_annual` from `path_raw` for `identify_natgas_connection`.
4. Do not remove `load_curve_annual` from `SB_CLONE_EXCLUDED_FILE_TYPES` unless clone logic is changed to skip overwriting generated annual.

### `data/resstock/constants.py`

Shared constants **and** a CLI for Justfile config access:

**Path constants:**

| Constant             | Value                              | Purpose             |
| -------------------- | ---------------------------------- | ------------------- |
| `CONFIG_PATH`        | `data/resstock/config.yaml`        | Pipeline config     |
| `STATE_CONFIGS_PATH` | `data/resstock/state_configs.yaml` | Per-state config    |
| `PATH_EBS_PARQUET`   | `/ebs/data/nrel/resstock`          | Local EBS data root |

**Column-name constants** (used for schema validation after each metadata transform):

| Constant                 | Columns                                                                                                                                                      | Set by                       |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------- |
| `HP_CUSTOMERS_COLS`      | `postprocess_group.has_hp`                                                                                                                                   | `identify_hp_customers`      |
| `HEATING_TYPE_COLS`      | `postprocess_group.heating_type`, `postprocess_group.heating_type_v2`, `heats_with_electricity`, `heats_with_natgas`, `heats_with_oil`, `heats_with_propane` | `identify_heating_type`      |
| `NATGAS_CONNECTION_COLS` | `has_natgas_connection`                                                                                                                                      | `identify_natgas_connection` |
| `VULNERABILITY_COLS`     | `has_child_under_6`, `has_person_over_60`, `has_disabled_person`, `is_vulnerable`                                                                            | `add_vulnerability_columns`  |

**CLI for Justfile config access:**

`constants.py` doubles as a CLI tool (`uv run python -m data.resstock.constants <key>`) so Justfiles can read config values without inline Python. Supported key formats:

- **config.yaml dotted paths:** `resstock.release_year`, `paths.s3_dir`, `pums.survey`
- **Derived keys:** `resstock_release`, `resstock_release_sb`, `upgrade_ids_padded`
- **Module constants:** `path_ebs_parquet`
- **state_configs.yaml paths:** prefix with `state_config.`, e.g. `state_config.NY.utility_assignment.kwargs.electric_poly_filename`

The `data/resstock/Justfile` and the state-specific Justfiles (`rate_design/hp_rates/{ny,ri}/Justfile`) both use this CLI to read their config variables.

### bsf sampling behavior (important for understanding `--sample` mode)

When `--sample N` is active, bsf downloads the full NREL source file for each file type but **filters it to only the N sampled building IDs** before writing to disk. This affects both `metadata.parquet` and `load_curve_annual`. The bsf bundled index (`METADATA_DIR`, shipped with the package) has all building IDs for every release but only contains `bldg_id`, `county`, and `puma` — not the `in.weather_file_city` column needed for weather-station grouping.

Because there is no reliable, release-independent way to obtain the full-population metadata with all columns in sample mode, the pipeline accepts this limitation: the neighbor search is restricted to the locally downloaded buildings. A warning is printed. `--sample` is a development/testing feature; production runs should always use `--sample 0` (the default).

---

## Pipeline step-by-step

### Naming conventions

The pipeline derives two release names from the CLI arguments:

- **Raw release** (`release`): e.g., `res_2024_amy2018_2` — the standard NREL release, unmodified.
- **`_sb` release** (`release_sb`): e.g., `res_2024_amy2018_2_sb` — the Switchbox-modified release.

Local paths:

- `path_raw` = `<path_output_dir>/<release>` — raw files on EBS.
- `path_sb` = `<path_output_dir>/<release_sb>` — modified files on EBS.

S3 paths:

- `s3_base_raw` = `<path_s3_dir>/<release>` — raw files on S3.
- `s3_base_sb` = `<path_s3_dir>/<release_sb>` — modified files on S3.

### `sb_file_types`

Computed at the top of `main()`:

```python
sb_file_types = [ft for ft in args.file_types if ft not in SB_CLONE_EXCLUDED_FILE_TYPES]
```

This list drives the clone, clone validation, `_sb` upload, and `_sb` S3 validation. With current defaults, `sb_file_types` = `["metadata", "load_curve_hourly"]`.

### Manifest and warnings

A run record is created immediately via `new_run_record` from `data/resstock/manifest.py`. This captures the git commit, branch, CLI arguments, and all flags. The record is updated after each step via `record_step` and `upsert_run`, providing a persistent audit trail in `manifest.yaml` (one per release directory, synced to S3).

If any file type in `--file-types` is in `SB_CLONE_EXCLUDED_FILE_TYPES`, a warning is printed to stdout and recorded in the run record under a `warnings` key. This ensures the user is aware that `load_curve_annual` (or any future excluded type) is not part of the `_sb` clone.

### Crash recording

When a pipeline run is killed by an uncatchable signal (e.g. OOM killer → SIGKILL → exit code 137), Python's `except` block never runs, so `fail_run` is never called and the manifest entry is left at `status: in_progress`. Three layers ensure these crashes are recorded:

1. **Justfile wrapper (immediate, with exit code).** The `run-pipeline` recipe captures the pipeline's exit code. On any non-zero exit it calls `uv run python -m data.resstock.manifest --mark-crashed --exit-code <N>`, which retroactively marks the stale `in_progress` run as `status: crashed` with the actual exit code and a human-readable reason (e.g. `SIGKILL (likely OOM killer)` for code 137). This fires immediately after the crash — no waiting for the next run.

2. **Manual CLI.** After noticing a crash (e.g. when not using the Justfile), run:

   ```bash
   uv run python -m data.resstock.manifest --mark-crashed
   uv run python -m data.resstock.manifest --mark-crashed --exit-code 137
   # Or via Justfile:
   just -f data/resstock/Justfile mark-crashed
   just -f data/resstock/Justfile mark-crashed --exit-code 137
   ```

3. **Startup safety net.** At the start of every new run (step 0), `main.py` calls `mark_crashed_runs` on both `path_raw` and `path_sb` as a fallback — catches any stale runs left by direct `python -m data.resstock.main` invocation without the Justfile wrapper.

A crashed manifest entry looks like:

```yaml
status: crashed
crashed_at: '2026-06-03T21:00:00+00:00'
exit_code: 137
error: 'Process exited with code 137: SIGKILL (likely OOM killer).'
```

### Step 1a: Fetch raw ResStock data

Calls `fetch_resstock_data.run()` (which wraps `bsf`) to download all requested file types, states, and upgrade IDs from NREL to `path_raw`. This includes `load_curve_annual` — it is needed by `identify_natgas_connection` in step 2a.

When `--sample N` is passed, `bsf` downloads only N load curve files per state/upgrade but downloads the full metadata parquet (it's a single file).

Validation: `validate_local_files` checks that every `(file_type, state, upgrade)` directory has at least one `.parquet` file.

### Step 1b: Clone raw release to `_sb`

Copies files from `path_raw` to `path_sb`, iterating over `sb_file_types` (not `args.file_types`). This means `load_curve_annual` is never copied to `_sb`.

A fresh `manifest.yaml` is written to `path_sb` with an empty `runs` list.

Validation: `validate_local_files` checks `path_sb` against `sb_file_types` only.

### Step 2a: Modify metadata

Iterates over all `(state, upgrade)` combinations. For each:

1. Reads `metadata.parquet` (the raw NREL metadata) from `path_sb`.
2. Applies `_modify_metadata`, which chains four transforms in dependency order:
   - **`identify_hp_customers`** — adds `postprocess_group.has_hp`.
   - **`identify_heating_type`** — adds `postprocess_group.heating_type`, `heats_with_*` flags. Requires `has_hp`.
   - **`identify_natgas_connection`** — adds `has_natgas_connection`. **Reads `load_curve_annual` from `path_raw` (the raw release), not from `path_sb`.** This is correct because `load_curve_annual` is never copied to `_sb`, and the raw annual data is the appropriate baseline for this identification. For buildings whose HVAC is later approximated (step 2c-i), `has_natgas_connection` is re-derived from the modified `load_curve_hourly`.
   - **`add_vulnerability_columns`** — adds LMI columns. Per-state default from `state_configs.yaml` (True for NY, False for RI). CLI `--add-vulnerability-columns True/False` overrides for all states.
3. Validates output schema for each active transform.
4. Writes the result to `metadata-sb.parquet` in `path_sb`.

**Important: `path_raw` vs `path_sb` in `_modify_metadata`.** The `path_raw` parameter is used exclusively for `load_curve_annual` in `identify_natgas_connection`. All metadata I/O (read `metadata.parquet`, write `metadata-sb.parquet`) is done on `path_sb` by the caller. If a future transform needs to read load curve data that should reflect `_sb` modifications, it must be placed after the relevant modification step and read from `path_sb`.

### Step 2b: Assign utilities

Runs only when `--assign-utility True` and `metadata` is in `--file-types`.

Logic is in `_assign_utility()`. For each state:

1. Reads upgrade-00 `metadata-sb.parquet` from `path_sb` (utility assignment is per-state, not per-upgrade).
2. Calls `assign_utility(state, metadata, ...)` from `data/resstock/utility_assignment/assign_utility.py`, which:
   - Reads the state's `utility_assignment.module` and `utility_assignment.kwargs` from `state_configs.yaml`.
   - Merges CLI overrides (`--electric-poly-filename`, `--gas-poly-filename`, `--path-s3-gis-dir`) into kwargs.
   - Dynamically imports the module and calls `mod.assign_utility(metadata, **kwargs)`.
   - The state module handles all data loading and assignment logic internally.
   - If filenames are present (e.g. NY): loads electric and gas polygon CSVs from `--path-s3-gis-dir`, fetches Census PUMA shapefiles via pygris, and calls `assign_utility_ny`.
3. **Writes only `bldg_id`, `sb.electric_utility`, and `sb.gas_utility`** to `path_sb/metadata_utility/state=<s>/utility_assignment.parquet`.
4. Immediately uploads the file to S3 via `aws s3 cp`.

**Pre-flight validation:** `validate_utility_assignment_args()` (called in step 0) checks that the utility-assignment upgrade is in `--upgrade-ids` and that all requested states are in `SUPPORTED_UTILITY_STATES`. Unsupported states or missing upgrades halt the pipeline before any data is fetched.

### Step 2c-i: Approximate non-HP load

Runs only when all three conditions are met:

- `--approximate-non-hp-load True`
- at least one of `approx_upgrade_ids` (from `data/resstock/config.yaml`; currently `01` and `02`) is in `--upgrade-ids`
- `load_curve_hourly` is in `--file-types`

Logic is in `_approximate_non_hp_load()`. For each (state, upgrade) pair in the intersection of `--upgrade-ids` and `approx_upgrade_ids`:

1. **Identify targets.** Reads `metadata-sb.parquet` from `path_sb` (which already has `has_hp` and `heats_with_*` columns from step 2a). Finds non-HP multifamily buildings and non-HP "other fuel type" buildings via `_identify_non_hp_mf` and `_identify_other_fuel_types`.

2. **Restrict targets when sampling.** When `--sample > 0`, enumerates actual `.parquet` files in the local `load_curve_hourly` directory and restricts targets to only those `bldg_id`s with locally available files.

3. **Determine neighbor pool.** When sampling, the full state metadata and load curves are read from S3 (`path_s3_dir/<release>/`) so the neighbor search considers the entire population, not just the sampled subset. When not sampling, the local files are the full population.

4. **Find k nearest neighbors.** `_find_nearest_neighbors` (from `data/resstock/load_curve/approximate_non_hp_load.py`) groups buildings by weather station and, for each target, finds the 15 closest HP buildings by heating-load RMSE. Internally parallelized: loads target heating curves from local disk, loads neighbor heating curves from the neighbor directory (local or S3) in parallel via `ThreadPoolExecutor(max_workers=256)`.

5. **Cache chosen neighbors (sample mode only).** After the RMSE search identifies the k=15 best neighbors per target, if neighbors were read from S3, their full parquets are downloaded to a temporary directory (`tempfile.mkdtemp`) via `_cache_s3_parquets` (parallel, up to 64 threads). This avoids re-reading them from S3 in the next step. The cache is cleaned up in a `finally` block.

6. **Replace HVAC columns.** `update_load_curve_hourly` (from `data/resstock/load_curve/approximate_non_hp_load.py`) processes each target building in parallel. For each target, loads the original parquet from local disk, loads the k neighbor parquets (from cache or local disk), replaces HVAC-related columns (heating/cooling load, electricity, natural gas, fuel oil, propane, and their totals) with the neighbor average, and writes the modified parquet back to `path_sb`. Also determines whether each building uses natural gas after the swap.

7. **Update metadata.** `update_non_hp_metadata` marks approximated buildings as HP in `metadata-sb.parquet`: sets `postprocess_group.has_hp = True`, `heats_with_electricity = True`, other fuel flags to `False`, assigns HP HVAC labels, adds `approximated_hp_load = True`, and updates `has_natgas_connection` based on the post-swap hourly data.

   The metadata is materialized with `.collect()` and written with `.write_parquet()` (not `.sink_parquet()`) because the scan source and output target are the same file.

### Step 2c-ii: Adjust MF electricity

Runs only when `--adjust-mf-electricity True` and at least one of `mf_adj_upgrade_ids` (from `data/resstock/config.yaml`; currently `00`, `01`, and `02`) is in `--upgrade-ids` and `load_curve_hourly` is in `--file-types`.

Logic is in `_adjust_mf_electricity()`. For each (state, upgrade) pair in the intersection of `--upgrade-ids` and `mf_adj_upgrade_ids`:

1. Reads `metadata-sb.parquet` from `path_sb` and `load_curve_annual` from `path_raw`.
2. Computes MF/SF non-HVAC electricity ratios (mean kWh/sqft) via `_get_non_hvac_mf_to_sf_ratios`.
3. For each unadjusted multifamily building, scales hourly non-HVAC consumption and intensity columns by dividing by the MF/SF ratio, recomputes totals, net and site energy, and writes back.
4. Marks adjusted buildings with `mf_non_hvac_electricity_adjusted = True` in `metadata-sb.parquet`.

In sample mode, a warning is printed that ratios are derived from the sampled buildings only. If the sample has no MF buildings, the step is skipped; if fewer than 2 SF buildings, ratios default to 1.0.

### Net and site-energy columns

ResStock calculates three columns from others, and its hourly and annual files follow these formulas exactly (PV is negative, and `electricity.total` excludes it):

- `electricity.net` = `electricity.total` + `electricity.pv`
- `site_energy.total` = `electricity.total` + `natural_gas.total` + `fuel_oil.total` + `propane.total`
- `site_energy.net` = `site_energy.total` + `electricity.pv`

Every step that changes hourly loads (the non-HP approximation, the MF adjustment, the gas scaling and the ACH50 infiltration correction) calls `recompute_net_and_site_energy` from `data/resstock/load_curve/derived_columns.py` before it writes. A new step must do the same. It starts from the fuel totals, not the end uses, because hourly end uses miss the published total by up to about 31 kWh per year.

`just -f data/resstock/Justfile check-derived-columns <RELEASE> <STATE> "<UPGRADE_IDS>"` checks the hourly, monthly and annual files of a release on EBS. `repair-derived-columns` fixes a release built before the steps did this. It rewrites those files in place: it recalculates the three columns and removes the emissions columns. It reads each new file back and keeps the old one if any other column differs, so fuel totals, PV and end uses stay exactly as they were. Upload the repaired directories afterwards.

### Step 2c-iv: Drop emissions columns

Runs when any load adjustment ran. `_drop_emissions_columns()` removes the 20 `out.total.lrmer_*.co2e_kg` columns from every hourly file of the requested upgrades, because they hold NREL's emissions for the original loads. It covers buildings no step changed, since files with different columns can't be read in one scan. The raw release keeps the columns.

### Step 2d: Aggregate load curves

**Function:** `_add_aggregate_loads`

**Gate condition:** `(args.add_monthly_loads or args.add_annual_loads) and "load_curve_hourly" in args.file_types`

Aggregates modified `_sb` hourly into **monthly** and/or **annual** load curves and uploads produced outputs to S3. Runs after all hourly modifications (steps 2c-i, 2c-ii) so outputs reflect non-HP approximation and MF electricity adjustment. See **`resstock_sb_annual_load_curves.md`**.

**Logic:**

1. Loads bsf column aggregation rules via `load_bsf_aggregation_map(release)` (raw release name, e.g. `res_2024_amy2018_2`). CSV in `buildstock_fetch.constants.LOAD_CURVE_COLUMN_AGGREGATION`.
2. For each (state, upgrade), calls `process_upgrade(..., add_monthly=True/False, add_annual=True/False)`, which for each building (ThreadPool, `--aggregation-workers` default 50):
   - Reads the hourly parquet **once**
   - If `add_monthly`: writes one monthly parquet (`group_by month`, full bsf sum/mean/first rules)
   - If `add_annual`: returns one annual row (same rules, subset: energy consumption + energy_delivered only)
   - After the pool (when `add_annual`): concat annual rows, join raw annual params from `path_raw`, write one consolidated `_sb` annual parquet
3. After all upgrades for a state, syncs whichever of `load_curve_monthly/state=<s>/` and `load_curve_annual/state=<s>/` were produced to S3.
4. Returns `"state=<s> upgrade=<uid>"` labels for the manifest. Step name: `add_aggregate_loads`; `_STEP_FILE_TYPES` maps it to both `load_curve_monthly` and `load_curve_annual` (also maps individual `add_monthly_loads`/`add_annual_loads` names for legacy/future use).

**Important:** Neither monthly nor generated annual is in `sb_file_types` used by the final `_upload` of cloned types. Both are uploaded exclusively by `_add_aggregate_loads`. Raw `load_curve_annual` stays in `SB_CLONE_EXCLUDED_FILE_TYPES` so clone does not overwrite generated annual.

**Sample mode:** When `--sample N` is active, only N hourly files exist; the step writes N monthly files and/or an N-row annual file. A `NOTE` is printed but the step is not skipped.

### Step 3: Upload to S3

Uploads both releases to S3 via `aws s3 sync`:

- **Raw release**: all `args.file_types` (including raw `load_curve_annual`).
- **`_sb` release**: `sb_file_types` (excludes raw annual from clone set). Generated monthly/annual were already uploaded in step 2d.

Validation: `validate_s3_objects` spot-checks up to 5 S3 objects per `(file_type, state, upgrade)`. The `_sb` validation uses `sb_file_types` (plus integrity expects step-produced monthly/annual when `add_aggregate_loads` ran).
Manifests are uploaded separately via `_upload_manifest`.

### Step 4: Real-world checks

`data/resstock/validations/real_world_checks.py`, called as `run_post_pipeline_checks` after the S3 upload validation and before `finish_run`. It reads the upgrade-00 files just written to EBS and compares them to real-world data. It **only warns**: any failure (missing file, PUDL unreachable) becomes a `skipped` result, and the step never fails the run. Because the data is already on S3, it cannot block an upload. Skipped when `--sample` is set or upgrade 00 isn't in `--upgrade-ids`.

| Check                                   | Benchmark                         | Notes                                                                                                                                                                                                                                                             |
| --------------------------------------- | --------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Electric customers, statewide + utility | EIA-861 residential customers     | EIA rows matched by `utility_code`, else `utility_id_eia` via `utils/utility_codes.py`; unmatched rows (competitive suppliers) are dropped. Includes vacant dwellings                                                                                             |
| Electricity, customer-normalized        | EIA-861 residential sales         | `_sb` is held to the tolerance; raw is reported for context. `electric_kwh_sb_drift` warns if `_sb` sits further from EIA than raw                                                                                                                                |
| Gas kWh, statewide                      | EIA-176 sales + transport         | Tight tolerance when the `_sb` manifest's last hourly-gas write for the state was `adjust_gas_usage`, loose when it was a `clone` of `load_curve_hourly`. Falls back to comparing `_sb` vs raw gas if the manifest has neither. Never divided by a customer count |
| Gas share, per gas utility              | EIA-176 by operator               | Each utility's share of mapped-utility gas use, absolute (`_pp`) and relative (`_rel`). Needs `eia176_operator_ids` in `utils/utility_codes.py` (CT today)                                                                                                        |
| Gas meters, statewide + utility         | EIA-176 consumers                 | `estimate_gas_meters` turns dwellings into a min/max meter band using shared gas heating / hot water, units per building, and in-unit gas end uses (master metering)                                                                                              |
| HP approximation share + unclassified   | Internal                          | Upgrades in `approx_upgrade_ids`; warns above `hp_approx_max_share_pct` or if any approximated building matches neither targeting rule                                                                                                                            |
| Heating fuel                            | ACS PUMS housing (occupied units) | Both sides occupied only (ResStock `in.vacancy_status`; ACS `VACS` blank and `NP > 0`). Absolute and relative share checks per category                                                                                                                           |
| Building type, year built               | ACS PUMS housing (all units)      | Occupied and vacant units on both sides. Absolute and relative share checks per category. Unrecognized or empty ResStock `in.vintage` is dropped, not assigned to 2010+                                                                                           |
| Master-metered share of gas households  | ACS `GASFP = 1` (gas in rent)     | Occupied units. Compared to the ResStock min/max master-metered share from the meter estimate                                                                                                                                                                     |

Tolerances live in `config.yaml` under `real_world_checks.tolerances`; per-state overrides and an `ignore` list (`"<check>"` or `"<check>:<scope>"`) go under `real_world_checks` in `state_configs.yaml`. Per-utility checks are skipped for utilities with zero EIA residential customers.

**Sampling-noise tolerance.** Each ResStock building stands in for about 252 dwellings, so a total or share computed from `n` sample buildings has a relative standard error of about `1/sqrt(n)`. Checks on a slice of the sample (per-utility electricity, gas meters, and gas shares, and every ACS category share) use `max(tolerance, z / sqrt(n))`, with `z = sampling_noise_z` (default 2). Percentage-point tolerances scale that by the benchmark share. A widened tolerance is noted on the result, and `n_buildings` is written to the report.

**Absolute and relative share checks.** A fixed points tolerance is loose for small categories (a 3% category can double inside ±5 pp) and tight for large ones, so each share gets both a `_pp` check and a `_rel` check. The relative ACS check is skipped for categories below `acs_share_min_pct` of ACS.

**Vacant dwellings.** The electric customer counts include vacant ResStock dwellings (about 10% of the stock), since EIA-861 counts billed accounts and most vacant units keep one (seasonal homes, units for rent or sale). The ACS checks drop vacant units only where ACS does: heating fuel and gas payment are asked of households, while building type and year built are recorded for every unit.

**Whether `_sb` gas is scaled.** The statewide gas kWh check's tight (1%) vs loose (15%) tolerance follows the files on disk, not this run's `--adjust-gas-usage` flag. `gas_scaled_from_manifest` walks the `_sb` manifest newest-first: an `adjust_gas_usage` step with this state in `scale_factors` means scaled; a later `clone` of `load_curve_hourly` for this state overwrites hourly with raw and means unscaled. A metadata-only run does not change the answer. If the manifest has neither event, the check infers from whether `_sb` annual gas differs from raw.

**Missing EIA-176 heat content.** Some operators file the EIA-176 disposition schedule but leave delivered-gas heat content blank (24 of 1,290 with residential deliveries in 2018; up to 7% of a state's residential volume in SC). `data.eia.utils.load_eia176_residential_by_operator`, shared by the gas scaler and these checks, fills them with the state median (heat content barely varies: 2018 median 1.031 MMBtu/Mcf) and flags them; the scaler prints a warning and the statewide gas check notes them.

Each warning names the reports2 notebook section (`reports/templates/data_prep/investigate_resstock.qmd`, with a `#sec-...` anchor) that shows the full comparison. Results go to the manifest step `real_world_checks` (counts, report paths, and every warned result), warnings are appended to the run's `warnings` and reprinted before "Pipeline complete.", and a full YAML report is written to `path_sb/real_world_checks_<STATE>_<ts>.yaml`.

Run the same checks on an existing release with `just -f data/resstock/Justfile check-real-world <STATE> [--location s3]`.

### Finalization

On success, the run record is marked `completed` and written to both manifests. On failure caught by Python (e.g. `RuntimeError`, `ValueError`), the run is marked `failed` with the error message, written to whichever manifest directories exist, and the process exits with code 1. On ungraceful termination (e.g. OOM kill), the crash recording system (see above) marks the run as `crashed` with the actual exit code.

### Slack notifications

`data/resstock/notify.py` posts one message per run outcome to the Slack incoming webhook in `SLACK_WEBHOOK_URL` (from the environment or the project `.env`):

- **Completed**: posted after the manifest upload. Lists the real-world check counts per state, up to 10 warnings with their notebook sections, and the report paths. The icon is a warning sign when any check warned. Clean runs post too, so a missing message means the run never finished.
- **Failed**: posted from the `except` block for any handled exception, including pre-flight validations. Gives the error, the last completed step, and the command.
- **Crashed**: posted by `mark_crashed_runs` callers: the `run-pipeline` Justfile wrapper (via `manifest --mark-crashed --exit-code N`, right after the process dies) or, without the wrapper, the next run's startup. Runs are de-duplicated by `run_id` across the raw and `_sb` manifests.

Each run records its `notify` setting in the manifest (`--notify`; default true except for `--sample` runs), and crash messages honor the crashed run's own setting. Posting is best-effort: a missing URL or Slack error prints one `NOTE` line and nothing else. Test the webhook with `just -f data/resstock/Justfile notify-test`, or preview a real-world summary with `check-real-world <STATE> --notify`.

---

## File types in `_sb` releases

### Currently included

| File type            | Source                                                                                 | Notes                                                             |
| -------------------- | -------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| `metadata`           | Cloned from raw, then modified in place (`metadata-sb.parquet`)                        | Contains all SB-specific columns                                  |
| `load_curve_hourly`  | Cloned from raw, then modified in place by approximation and MF electricity adjustment | One parquet per building                                          |
| `metadata_utility`   | Generated by `_assign_utility` (step 2b), uploaded to S3 immediately                   | Contains only `bldg_id`, `sb.electric_utility`, `sb.gas_utility`  |
| `load_curve_monthly` | Derived by `_add_aggregate_loads` (step 2d) from the modified `load_curve_hourly`      | One parquet per building; synced to S3 per state after generation |

### Currently excluded

| File type           | Reason                                                                                                 | Path to inclusion                                                                               |
| ------------------- | ------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------- |
| `load_curve_annual` | Not cloned from raw; generated from modified hourly in `_add_aggregate_loads` (with `add_annual=True`) | See `resstock_sb_annual_load_curves.md`; stays in `SB_CLONE_EXCLUDED_FILE_TYPES` for clone only |

---

## Data flow and which release provides what

Understanding which release provides data to which step is critical for correctness:

| Data                               | Read from                                                  | Written to              | Step                              |
| ---------------------------------- | ---------------------------------------------------------- | ----------------------- | --------------------------------- |
| `metadata.parquet` (raw NREL)      | `path_raw` via clone                                       | `path_sb`               | 1b                                |
| `load_curve_hourly` (raw NREL)     | `path_raw` via clone                                       | `path_sb`               | 1b                                |
| `load_curve_annual` (raw NREL)     | `path_raw` (read directly, never cloned to `_sb`)          | N/A                     | 2a (`identify_natgas_connection`) |
| `metadata-sb.parquet`              | `path_sb`                                                  | `path_sb`               | 2a, 2b, 2c-i, 2c-ii               |
| `load_curve_hourly` (modified)     | `path_sb`                                                  | `path_sb` (overwritten) | 2c-i, 2c-ii                       |
| `load_curve_annual` (ratios)       | `path_raw`                                                 | N/A                     | 2c-ii                             |
| Neighbor load curves (sample mode) | `path_sb` (same as targets — limited to sampled buildings) | N/A                     | 2c-i                              |
| `utility_assignment.parquet`       | `path_sb/metadata_utility/state=<s>/`                      | `path_sb` + S3          | 2b                                |
| `load_curve_monthly` (derived)     | `path_sb/load_curve_hourly/` (modified)                    | `path_sb` + S3          | 2d                                |

---

## Sample mode (`--sample N`)

When `--sample N` is passed (N > 0):

- **bsf** downloads the full NREL parquet for metadata and `load_curve_annual`, but **filters both to only the N sampled building IDs** before writing to disk. The local `metadata.parquet` and `load_curve_annual` will each have only N rows. Load curves (`load_curve_hourly`) are downloaded as individual per-building files, so only N files are present.
- **Neighbor search is limited to the sampled buildings.** A warning is printed. There is no release-independent way to obtain the full-population metadata with all needed columns (e.g. `in.weather_file_city`) in sample mode — bsf filters every file type, the bsf bundled index lacks `in.*` columns, and NREL OEDI URL patterns change across releases. This limitation is acceptable because `--sample` is a development/testing feature; production runs should always use `--sample 0`.
- **Target identification** (step 2c-i) restricts non-HP targets to only buildings with locally available load curve files.
- **All I/O is local** — no S3 reads for neighbor curves, no temp caching. This makes sample-mode runs fast and simple.

---

## Supporting modules

| Module                                                  | Purpose                                                                                                                 |
| ------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `data/resstock/config.yaml`                             | Pipeline defaults (release, paths, file types, PUMS)                                                                    |
| `data/resstock/constants.py`                            | Path constants, column-name constants, CLI for Justfile config access                                                   |
| `data/resstock/manifest.py`                             | Provenance: run records, YAML I/O, crash recording (`mark_crashed_runs`), status CLI (`--mark-crashed`)                 |
| `data/resstock/validations/preflight.py`                | Pre-flight and post-step validation that halts the run (local files, S3 objects, metadata schema, utility assignment)   |
| `data/resstock/notify.py`                               | Slack notifications for completed, failed, and crashed runs (`SLACK_WEBHOOK_URL`)                                       |
| `data/resstock/validations/real_world_checks.py`        | Step 4: advisory comparison to EIA-861, EIA-176, ACS PUMS; also `check-real-world` CLI                                  |
| `data/resstock/nrel/fetch_resstock_data.py`             | bsf wrapper                                                                                                             |
| `data/resstock/nrel/copy_resstock_data.py`              | Directory copy utility (`copy_dir`)                                                                                     |
| `data/resstock/metadata/identify_hp_customers.py`       | Adds `postprocess_group.has_hp`                                                                                         |
| `data/resstock/metadata/identify_heating_type.py`       | Adds heating-type and fuel-flag columns                                                                                 |
| `data/resstock/metadata/identify_natgas_connection.py`  | Adds `has_natgas_connection` from `load_curve_annual`                                                                   |
| `data/resstock/metadata/add_vulnerability_columns.py`   | Adds LMI vulnerability columns from PUMS                                                                                |
| `data/resstock/load_curve/approximate_non_hp_load.py`   | Core approximation: neighbor search, HVAC replacement, metadata update                                                  |
| `data/resstock/load_curve/adjust_mf_electricity.py`     | MF non-HVAC electricity scaling, per-building hourly adjustment                                                         |
| `data/resstock/state_configs.yaml`                      | Per-state config: FIPS, flags; `utility_assignment` sub-key with CRS, polygon filenames, excluded gas utilities         |
| `utils/data_prep/resstock/utility_assignment/utils.py`  | State-generic GIS helpers: PUMA overlap, probability tables, sampling, diagnostics                                      |
| `data/resstock/utility_assignment/assign_utility.py`    | Dynamic dispatch facade; imports state module from `state_configs.yaml` via `importlib`                                 |
| `data/resstock/utility_assignment/assign_utility_ny.py` | NY-specific thin wrapper: builds name map, passes excluded gas utilities to generic `create_hh_utilities` in `utils.py` |
| `data/resstock/utility_assignment/assign_utility_ri.py` | Deterministic utility assignment for RI (single utility)                                                                |
| `data/resstock/load_curve/aggregate_loads.py`           | Hourly-to-monthly/annual aggregation; called by `_add_aggregate_loads` (step 2d)                                        |
| `data/resstock/load_curve/derived_columns.py`           | Net, site-energy and emissions columns of adjusted loads; check and repair CLI                                          |

---

## Known limitations and TODO items

1. **`load_curve_annual` on `_sb`:** Not cloned from raw. Generated with monthly in step 2d from modified hourly. See `SB_CLONE_EXCLUDED_FILE_TYPES` and **`resstock_sb_annual_load_curves.md`**.

2. **`has_natgas_connection` has two sources of truth**: For non-approximated buildings, it comes from `load_curve_annual` in the raw release (step 2a). For approximated buildings, it is re-derived from the modified `load_curve_hourly` in `_sb` (step 2c-i). This is correct behavior but worth understanding when debugging metadata values.

3. **k and include_cooling are hardcoded**: `_approximate_non_hp_load` uses `k=15` and `include_cooling=False`. These should eventually become CLI arguments if they need to vary.

4. **Utility assignment is state-gated**: `SUPPORTED_UTILITY_STATES` is derived dynamically from `data/resstock/state_configs.yaml` — any state whose config entry contains a `utility_assignment` key is included (currently NY, MD, RI). Adding a new state requires: (a) adding a `utility_assignment` section to the state's entry in `state_configs.yaml` with `module` (and `kwargs` for GIS-based states), and (b) creating the state module with an `assign_utility(metadata, **kwargs)` entry point. No changes to `assign_utility.py` are needed. See `context/code/data/utility_assignment_resstock.md § Adding a new state`.

5. **Monthly loads in sample mode produce N files**: When `--sample N` is active, only N hourly parquets exist locally, so only N monthly parquets are generated. This is expected — sample mode is for development/testing only.
