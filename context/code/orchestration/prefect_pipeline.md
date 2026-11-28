# Prefect pipeline for hp_rates

Architecture of the current batch runner: quartet kinds, concurrency, YAML fields, and path templates. To launch, resume, or read a batch, use the `run-hp-rates` skill. Do not treat this file as the run procedure.

## Vocabulary

- **Scenario** — one rate design to evaluate (`default`, `hp_seasonal_percustomer_passthrough`, …), declared with a `quartet` kind in the pipeline YAML.
- **Variant** — the cost scope of one CAIRO run: `delivery` (`billing_kwh=True`) or `supply` (`billing_kwh=False`).
- **Stage** — orchestration slot: `precalc` (upgrade 00) then `calibrated` (upgrade 02). For `single_rate` / multi-rate quartets, precalc is CAIRO `run_type: precalc` (solves tariffs) and calibrated is `run_type: default` (bills the promoted `*_calibrated.json`). For `single_rate_uncalibrated`, **both** stages are `run_type: default` and bill the posted tariff; the large-number RR YAML is used so CAIRO does not error on revenue sufficiency.
- **Run** — one CAIRO invocation = one (stage, variant) pair. Identified by a canonical run name.
- **Quartet** — the four runs that fully evaluate one scenario: 2 stages × 2 variants.
- **Tariff promotion seam** — the handoff joining precalc → calibrated: precalc outputs' `tariff_final_config.json` → `*_calibrated.json` files written to config dir. Skipped for `single_rate_uncalibrated`.

### Quartet kinds

| quartet                    | precalc | calibrated | subgroups | description                                                                                                                                                            |
| -------------------------- | ------- | ---------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `single_rate`              | single  | single     | no        | Calibrate one tariff on up00, evaluate on up02                                                                                                                         |
| `single_rate_uncalibrated` | single  | single     | no        | Bill a posted tariff unchanged (`run_type: default` both stages, large-number RR so CAIRO does not error)                                                              |
| `multi_rate_collapsed`     | multi   | single     | yes       | Calibrate per-subgroup, promote one to calibrated stage                                                                                                                |
| `multi_rate_preserved`     | multi   | multi      | yes       | Keep all subgroup tariffs through calibrated stage                                                                                                                     |
| `multi_rate_fixed`         | multi   | single     | yes       | Copy already-built tariffs (no redesign); subclass RR from a candidate-tariff run. See [`multi_rate_fixed_candidate_tariff.md`](multi_rate_fixed_candidate_tariff.md). |

## Files

| File                                                                    | Purpose                                                       |
| ----------------------------------------------------------------------- | ------------------------------------------------------------- |
| `rate_design/hp_rates/run_pipeline.py`                                  | Prefect flows, tasks, CLI (~760 lines)                        |
| `rate_design/hp_rates/pipeline_config.py`                               | PipelineConfig, ScenarioConfig, YAML loader, naming functions |
| `rate_design/hp_rates/pipeline_derive.py`                               | Structure handler registry (seasonal, flat, + future TOU)     |
| `rate_design/hp_rates/{state}/config/scenarios/pipeline_{utility}.yaml` | Per-utility pipeline config                                   |

## Architecture

```
run_batch @flow (master)
  ├─ preflight @flow
  │    ├─ validate inputs (FUSE mount, MC paths, ResStock, RR YAMLs, tariff JSONs)
  │    ├─ generate scenarios YAML (pipeline YAML → per-run format for run_scenario.py)
  │    └─ generate electric tariff maps (write_tariff_maps_from_scenario)
  ├─ independent scenarios (no depends_on, not multi_rate_fixed):
       │    └─ run_quartet @flow
       │         ├─ precalc: cairo_run(delivery) → cairo_run(supply)
       │         ├─ tariff promotion seam (skipped for single_rate_uncalibrated)
       │         └─ calibrated: cairo_run(delivery) → cairo_run(supply)
       ├─ dependent scenarios (collapsed/preserved; one depends_on parent):
       │    ├─ check_dependency (verify that parent's quartet completed)
       │    ├─ derive_tariffs (compute subclass RR + dispatch tariff creation by structure)
       │    └─ run_quartet @flow
       └─ multi_rate_fixed (depends_on is a list of prerequisite scenarios):
            ├─ check_dependency for each name in depends_on
            ├─ compute_candidate_tariff_rr_for_fixed
            ├─ prepare_fixed_tariffs (relabel-copy; or use tariff_json_path)
            └─ run_quartet @flow
```

- `cairo_run` is the atomic `@task`: shells out to `run_scenario.py` as a subprocess for full memory isolation.
- `run_quartet` is a `@flow` with `ThreadPoolTaskRunner(max_workers=2)`. Whether each stage's delivery + supply pair actually overlaps is controlled by `concurrent_variants` (see below); the arrows above show the default sequential mode.
- `derive_tariffs` dispatches to `pipeline_derive.py` handlers (no if-chains in the pipeline). Seasonal/flat HP rates use that path.
- `multi_rate_fixed` is a third dispatch: copy already-built tariffs and a candidate-tariff subclass RR, then CAIRO. See [`multi_rate_fixed_candidate_tariff.md`](multi_rate_fixed_candidate_tariff.md).

## Canonical run naming

Format: `{state}_{utility}_{scenario_name}_{stage}_{variant}`

Example: `md_bge_default_precalc_delivery`

The run name identifies (state, utility, scenario, stage, variant) — it is batch-independent. The batch is already encoded in the output directory path. This name is passed as `--run-num` to `run_scenario.py` and used as the key in the run index.

## CAIRO invocation: subprocess model

CAIRO is invoked via `subprocess.run()`, not in-process. Rationale:

- CAIRO + Dask + pandas consume several GB per run
- Python's allocator does not return memory to the OS after large allocations
- Running in-process caused OOM on larger utilities when multiple runs accumulated
- Subprocess gives full memory isolation — each run starts and finishes clean

The subprocess calls: `python -m rate_design.hp_rates.run_scenario --state {state} --scenario-config {yaml} --run-num {canonical_name} [--billing-kwh]`

## Concurrency gating: threading.Semaphore

A module-level `threading.Semaphore` (initialized by `run_batch` from `max_concurrent_cairo_runs`) gates how many CAIRO subprocesses run simultaneously. This replaced Prefect's Global Concurrency Limit for simplicity:

- No external state to manage (no `prefect gcl create`)
- Works identically for local and server-backed runs
- The semaphore lives in the Prefect worker process; `cairo_run` tasks execute in the same process via `ThreadPoolTaskRunner` and acquire the semaphore before `subprocess.run()`

Size constraint: `max_concurrent_cairo_runs × process_workers ≤ available cores/memory`.

The semaphore is a batch-wide backstop, deliberately kept independent of `concurrent_variants`. With `concurrent_variants: false` it is a no-op — `run_batch` iterates scenarios sequentially and each quartet gates its own delivery/supply pair, so only one subprocess is ever in flight — but it still bounds things once concurrent scenario fan-out lands (see Deferred).

### `concurrent_variants`: sequential vs. concurrent delivery/supply

`concurrent_variants` (pipeline YAML, default `false`) decides whether each stage's delivery and supply runs overlap. It is the main lever for trading throughput against peak memory.

**Sequential (default).** Only one CAIRO subprocess is alive at a time, so no `--num-workers` override is passed and `run_scenario.py` applies its own `min(process_workers, os.cpu_count())` — the run gets the whole box. This is the safe default: memory, not CPU, is the binding constraint, and each CAIRO _parent_ process loads the full hourly load set for the utility before dispatching to Dask. Overlapping two runs means two of those parents resident at once, which is what OOM-killed runs on a 4-vCPU/15 GiB instance with no swap.

**Concurrent.** Both subprocesses run at once, so each gets half the effective worker count via `--num-workers`:

```python
num_workers = max(1, min(process_workers, os.cpu_count() or 1) // 2) if concurrent else None
```

**Halving `process_workers` alone is not sufficient** — it must be halved _after_ clamping to `os.cpu_count()`. On a 4-vCPU instance with `process_workers=8`, a single run already clamps to `min(8, 4) = 4`; halving `process_workers` itself (8 → 4) produces the same value (4) and changes nothing, so two concurrent subprocesses still spawn 4 Dask workers each (8 total on 4 cores) and still OOM. Halving the already-clamped value instead (`min(8, 4) // 2 = 2`) keeps the pair within the box's actual core count.

Note that even the correctly halved count is not always enough: multi-rate scenarios evaluate more tariffs per run and OOM'd at 2 workers each on a 4-vCPU box where the single-rate scenario survived. If a run OOMs in sequential mode too, lower `process_workers` in the YAML — no code change needed.

`--num-workers` fully overrides `process_workers` for that subprocess — `run_scenario.py`'s `run()` uses the CLI value as-is when provided, without re-clamping it against `os.cpu_count()`. The halving only covers the delivery/supply pair within one quartet; it does not account for multiple scenarios or quartets running concurrently (see Deferred).

### How the sequential gate works

`_run_stage` submits delivery, and in sequential mode calls `d_future.wait()` before submitting supply:

```python
d_future = cairo_run.submit(delivery_name, ..., num_workers=num_workers)
if not concurrent:
    d_future.wait()
s_future = cairo_run.submit(supply_name, ..., num_workers=num_workers)
return d_future.result(), s_future.result()
```

`PrefectFuture.wait()` blocks until the task reaches a final state and **does not raise** — failures surface at `.result()`. Two consequences, both intentional:

- A delivery failure still lets supply run and record its run index, so a re-run only redoes delivery. This matches the pre-toggle behavior.
- The gate lives in the flow thread, so the supply task is not created until delivery finishes — it does not sit in `Running` while idle.

**Why not `wait_for=[d_future]`?** Two reasons. It raises `UpstreamTaskError` when the upstream is not `COMPLETED`, so a delivery failure would skip supply entirely and forfeit that partial progress. And it resolves the dependency _inside_ the downstream task run, so the supply task is created immediately and occupies one of the two `ThreadPoolTaskRunner` slots while doing nothing.

## Run index (resume mechanism)

On successful completion, `run_scenario.py` writes a one-line file:

```
{batch_dir}/.runs/{canonical_run_name}.path
```

containing the absolute path to the timestamped output directory. This enables:

- **Resume**: `cairo_run` checks for the index file before launching. If present, the run is skipped.
- **Cross-invocation state**: no Prefect result cache needed; the filesystem is the source of truth.
- **Output discovery**: `derive_tariffs` and `check_dependency` read index files to locate predecessor outputs.

## Tariff derivation: handler dispatch

`pipeline_derive.py` implements a registry pattern:

```python
STRUCTURE_HANDLERS: dict[str, StructureHandler] = {
    "seasonal": _handle_seasonal,
    "flat": _handle_flat,
}
```

Each handler receives a `DeriveContext` dataclass with all inputs (run_dir, base tariff, stem, winter_months from periods.yaml, etc.) and produces a tariff JSON. Adding a new structure (e.g. TOU) means writing one handler function and adding one entry to the dict — no pipeline changes needed.

The `base` structure is handled directly in the pipeline (copy + relabel) since it's not a derivation.

## ICOS tariff derivation

Scenarios with `derive_method: icos` bypass the BAT-based `derive_tariffs` path entirely. Instead, `derive_icos_tariffs()` (from `utils/mid/derive_icos_tariff.py`) computes a delivery rate that zeroes the weighted-average overpayment for the target population directly from CAIRO outputs.

The dispatch lives in `run_pipeline.py`'s dependent-scenario loop:

```python
if scenario.derive_method is not None:
    derive_icos_tariffs(config, scenario, dep_outputs)
else:
    derive_tariffs(config, scenario, dep_precalc)
```

### ICOS config fields

| Field           | Type           | Purpose                                                                                                   |
| --------------- | -------------- | --------------------------------------------------------------------------------------------------------- |
| `derive_method` | `str \| None`  | `"icos"` triggers ICOS derivation. When `None`, the standard `derive_tariffs` path is used.               |
| `structure`     | `str \| None`  | `"flat"` or `"seasonal"`. Determines whether a single volumetric rate or a winter/summer pair is derived. |
| `icos`          | `dict \| None` | ICOS-specific parameters: `heating_types: list[str]` (e.g. `[natgas, delivered_fuels]`).                  |

### Data flow

1. The parent scenario's delivery runs (precalc + calibrated) provide per-building economic burden and annual kWh.
2. `customer_metadata.csv` from the precalc run filters to the target population.
3. Weighted-average delta-MC, kWh-before, and kWh-after are computed over that population.
4. The ICOS formula produces the new delivery rate(s).
5. A supply component (base supply avg − base delivery avg) is added to each period.
6. Delivery + supply URDB JSONs are written to the tariff directory.

See [`context/methods/tou_and_rates/icos_tariff_derivation.md`](../../methods/tou_and_rates/icos_tariff_derivation.md) for the full mathematical derivation.

## Pipeline YAML structure

```yaml
state: md
utility: bge
year: 2025
output_base: /data.sb/switchbox/cairo/outputs/hp_rates
process_workers: 8
max_concurrent_cairo_runs: 2
concurrent_variants: false
resstock:
  base: /ebs/data/nrel/resstock/res_2024_amy2018_2_sb
  upgrade_precalc: "00"
  upgrade_calibrated: "02"
marginal_costs:
  # Copy each key from the latest entry of the manifest.yaml beside that file.
  # Key patterns: context/code/marginal_costs/mc_provenance_manifest.md.
  # The two below are what the current MD recipes record on a fresh run
  # (dist: hive load base s3://data.sb/pjm/..., so load_source is pjm_utility,
  # n_hours=100 in md allocation.yaml, target dollar year defaults to --year; bulk tx:
  # n_hours=150 in md allocation.yaml).
  dist_and_sub_tx:
    path: s3://data.sb/switchbox/marginal_costs/md/dist_and_sub_tx/utility=bge/year=2025/data.parquet
    key: pop_pjm_utility_100h_load2025_2025usd
  bulk_tx:
    path: s3://data.sb/switchbox/marginal_costs/md/bulk_tx/utility=bge/year=2025/data.parquet
    key: pjm_nits_pcaf_150h_load2025
  # Supply energy, capacity, and ancillary generators do not write a manifest
  # yet, so these stay bare paths. Add a key the same way once they do.
  supply_energy: s3://data.sb/switchbox/marginal_costs/md/supply/energy/utility=bge/year=2025/data.parquet
  supply_capacity: s3://data.sb/switchbox/marginal_costs/md/supply/capacity/utility=bge/year=2025/data.parquet
  # supply_ancillary omitted
revenue_requirement:
  single_rate: rev_requirement/bge_rate_case_test_year.yaml
  single_rate_calibrated: rev_requirement/bge_large_number_rate_case_test_year.yaml
  single_rate_uncalibrated: rev_requirement/bge_large_number_rate_case_test_year.yaml
  multi_rate_calibrated: rev_requirement/bge_large_number_rate_case_test_year.yaml
scenarios:
  default:
    quartet: single_rate
    tariff_base: default
  hp_seasonal_percustomer_passthrough:
    quartet: multi_rate_collapsed
    depends_on: default
    promote: hp
    residual_allocation:
      delivery: percustomer
      supply: passthrough
      subclass_config:
        group_col: has_hp
        subgroups:
          hp:   { values: ["true"],  structure: seasonal }
        non-hp: { values: ["false"], structure: base }
bill_change_baseline:
  scenario: default
  stage: precalc
```

### Key config fields

- `marginal_costs.<name>.key` — the manifest key the file must carry. Preflight stops the batch when the file is missing, has no `manifest.yaml` entry, its latest entry's key differs, or its sha256 differs from that entry. Copy the key from the latest entry; do not reconstruct it by hand if a manifest already exists. A bare path is accepted and only logs a warning. When `supply_energy` or `supply_capacity` declares a key and points at `data.parquet`, delivery runs read the `zero.parquet` beside it, so that file must carry `zero`. For each verified file, preflight also warns (without stopping) when the commit that generated it is not in this checkout's history, i.e. it was built by code from another, unmerged branch. Each run's `marginal_costs_used.json` records the run's own commit and the full manifest entry for the bytes it read. Uploading a new MC 8760 requires a clean, pushed commit and pushes an `mc/<sha12>` tag. See [mc_provenance_manifest.md](../marginal_costs/mc_provenance_manifest.md).
- `output_base` — root S3/FUSE path for outputs; batch dir = `{output_base}/{state}/{utility}/{batch}`
- `tariff_base` — explicit stem component for single-rate tariff filenames (required for `single_rate` and `single_rate_uncalibrated`)
- `revenue_requirement.single_rate_uncalibrated` — required when a `single_rate_uncalibrated` scenario is declared. The large-number RR YAML used for both stages of that quartet (do not reuse `single_rate_calibrated` implicitly).
- `periods_yaml` — utility periods config (winter months); defaults to `periods/{utility}.yaml`
- `depends_on` — prerequisite scenario name(s). YAML accepts a string or a list. Collapsed/preserved quartets take one name (the parent whose outputs feed `derive_tariffs`); `multi_rate_fixed` takes the list of scenarios that must finish before prep.
- `promote` — which subgroup's calibrated tariff to promote for `multi_rate_collapsed`
- `bat_allocation_scenario` — for `multi_rate_fixed` with a derived RR: the prerequisite scenario (usually `default`) whose precalc outputs supply the BAT-based allocation methods. Must be in `depends_on`
- `bill_change_baseline` — the one `(scenario, stage)` every run's bills are compared against. Read only by post-processing, so the pipeline runs without it; the master-table builders raise if it is missing. It is a single stage, not a quartet: usually `default` + `precalc`, i.e. today's rates on the pre-upgrade population.

## Running a batch

To launch, resume, build master tables, or read BAT versus bills, use the `run-hp-rates` skill (`.agents/skills/run-hp-rates/`). LMI column flags and participation rates are in `lmi_master_bills_workflow.md` and the state `run-with-lmi` recipe. This file is the architecture: quartet kinds, concurrency, YAML fields, and the path templates below.

## Derived path anatomy

Every path the pipeline constructs is listed below with its template, source components, and a concrete BGE example.

### Batch output directory

```
{output_base}/{state}/{utility}/{batch}
```

| Component     | Source                                        | Example                                     |
| ------------- | --------------------------------------------- | ------------------------------------------- |
| `output_base` | `PipelineConfig.output_base` (YAML top-level) | `/data.sb/switchbox/cairo/outputs/hp_rates` |
| `state`       | `PipelineConfig.state`                        | `md`                                        |
| `utility`     | `PipelineConfig.utility`                      | `bge`                                       |
| `batch`       | CLI `--batch`                                 | `md_20260728`                               |

Example: `/data.sb/switchbox/cairo/outputs/hp_rates/md/bge/md_20260728`

### Canonical run name

```
{state}_{utility}_{scenario_name}_{stage}_{variant}
```

| Component       | Source                        | Example                               |
| --------------- | ----------------------------- | ------------------------------------- |
| `state`         | `PipelineConfig.state`        | `md`                                  |
| `utility`       | `PipelineConfig.utility`      | `bge`                                 |
| `scenario_name` | scenario key in pipeline YAML | `hp_seasonal_percustomer_passthrough` |
| `stage`         | quartet position              | `precalc` or `calibrated`             |
| `variant`       | cost scope                    | `delivery` or `supply`                |

The run name is batch-independent — the batch is already in the directory path.

Example: `md_bge_hp_seasonal_percustomer_passthrough_precalc_delivery`

### Run index file

```
{batch_dir}/.runs/{canonical_run_name}.path
```

Example: `/data.sb/.../md_20260728/.runs/md_20260728_default_precalc_delivery.path`

### Run output directory (CAIRO writes here)

```
{batch_dir}/{canonical_run_name}
```

Example: `/data.sb/.../md_20260728/md_20260728_default_precalc_delivery`

(The actual timestamped subdir is written by CAIRO; the run index file records its absolute path.)

### Tariff JSON stem

**Single-rate:**

```
{utility}_{tariff_base}[_supply][_calibrated]
```

| Component     | Source                           | Example   |
| ------------- | -------------------------------- | --------- |
| `utility`     | `PipelineConfig.utility`         | `bge`     |
| `tariff_base` | `ScenarioConfig.tariff_base`     | `default` |
| `_supply`     | appended when `variant=supply`   |           |
| `_calibrated` | appended when `stage=calibrated` |           |

Examples: `bge_default`, `bge_default_supply`, `bge_default_calibrated`, `bge_default_supply_calibrated`

**Multi-rate (per subgroup):**

```
{utility}_{alias}_{structure}_{delivery_allocation}_{supply_allocation}[_supply][_calibrated]
```

| Component             | Source                                        | Example       |
| --------------------- | --------------------------------------------- | ------------- |
| `utility`             | `PipelineConfig.utility`                      | `bge`         |
| `alias`               | `SubgroupConfig.alias`                        | `hp`          |
| `structure`           | `SubgroupConfig.structure`                    | `seasonal`    |
| `delivery_allocation` | `ScenarioConfig.residual_allocation_delivery` | `percustomer` |
| `supply_allocation`   | `ScenarioConfig.residual_allocation_supply`   | `passthrough` |
| `_supply`             | appended when `variant=supply`                |               |
| `_calibrated`         | appended when `stage=calibrated`              |               |

Examples: `bge_hp_seasonal_percustomer_passthrough`, `bge_hp_seasonal_percustomer_passthrough_supply_calibrated`, `bge_non-hp_base_percustomer_passthrough_calibrated`

### Tariff JSON path (on disk)

```
{state_config_dir}/tariffs/electric/{stem}.json
```

Where `state_config_dir` = `rate_design/hp_rates/{state}/config`

Example: `rate_design/hp_rates/md/config/tariffs/electric/bge_default_calibrated.json`

### Tariff map stem (electric)

**Single-rate:** same as tariff JSON stem.

**Multi-rate:** maps are allocation-independent (they only partition buildings by subgroup membership):

```
{utility}_{alias1}_{structure1}_vs_{alias2}_{structure2}[_supply][_calibrated]
```

| Component                  | Source                               | Example            |
| -------------------------- | ------------------------------------ | ------------------ |
| `alias1`, `alias2`         | Subgroup aliases (declaration order) | `hp`, `non-hp`     |
| `structure1`, `structure2` | Subgroup structures                  | `seasonal`, `base` |

Example: `bge_hp_seasonal_vs_non-hp_base`, `bge_hp_seasonal_vs_non-hp_base_supply_calibrated`

### Tariff map CSV path (on disk)

```
{state_config_dir}/tariff_maps/electric/{map_stem}.csv
```

Example: `rate_design/hp_rates/md/config/tariff_maps/electric/bge_hp_seasonal_vs_non-hp_base.csv`

### Gas tariff map path

```
{state_config_dir}/tariff_maps/gas/{utility}_u{upgrade}.csv
```

| Component | Source                                                | Example    |
| --------- | ----------------------------------------------------- | ---------- |
| `utility` | `PipelineConfig.utility`                              | `bge`      |
| `upgrade` | `RunDefaults.upgrade_precalc` or `upgrade_calibrated` | `00`, `02` |

Example: `rate_design/hp_rates/md/config/tariff_maps/gas/bge_u00.csv`

### ResStock paths

```
{resstock_base}/metadata/state={STATE}/upgrade={upgrade}/metadata-sb.parquet
{resstock_base}/load_curve_hourly/state={STATE}/upgrade={upgrade}/
{resstock_base}/metadata_utility/state={STATE}/utility_assignment.parquet
```

| Component       | Source                                         | Example                                         |
| --------------- | ---------------------------------------------- | ----------------------------------------------- |
| `resstock_base` | `YAML RunDefaults.resstock_base`               | `/ebs/data/nrel/resstock/res_2024_amy2018_2_sb` |
| `STATE`         | `config.state.upper()`                         | `MD`                                            |
| `upgrade`       | `YAML upgrade_precalc` or `upgrade_calibrated` | `00`, `02`                                      |

### Multi-rate revenue requirement YAML

```
rev_requirement/{utility}_{alias1}_vs_{alias2}.yaml
```

Derived from subgroup aliases in declaration order. Relative to `state_config_dir`.

Example: `rev_requirement/bge_hp_vs_nonhp.yaml`

### EIA utility stats

```
s3://data.sb/eia/861/electric_utility_stats/year={year-1}/state={STATE}/data.parquet
```

| Component | Source                    | Example |
| --------- | ------------------------- | ------- |
| `year-1`  | `PipelineConfig.year - 1` | `2024`  |
| `STATE`   | `config.state.upper()`    | `MD`    |

### Generated scenarios YAML

```
{state_config_dir}/scenarios/scenarios_{utility}.yaml
```

Example: `rate_design/hp_rates/md/config/scenarios/scenarios_bge.yaml`

### Periods YAML

```
{state_config_dir}/{periods_yaml}
```

| Component      | Source                                                              | Example            |
| -------------- | ------------------------------------------------------------------- | ------------------ |
| `periods_yaml` | `YAML RunDefaults.periods_yaml` (default: `periods/{utility}.yaml`) | `periods/bge.yaml` |

### Supply MC path (zeroed for delivery-only)

```
delivery: {mc_path} → replaced suffix /data.parquet with /zero.parquet
supply:   {mc_path} → used as-is
```

Applies to `mc_supply_energy` and `mc_supply_capacity`. When either declares a `key`, preflight also checks the swapped `zero.parquet` against `key: zero`. A path that already ends in `zero.parquet` (CT, which has no real supply MC) is used as-is for both runs and is checked against its own declared key.

## Deferred

- `multi_rate_preserved` in production
- Concurrent independent scenario fan-out (currently sequential)
- OOM retry for `cairo_run`: retry on subprocess exit `-9`/`137` with adaptive worker reduction (via `prefect.runtime.task_run.run_count`). Only worth building when re-enabling `concurrent_variants` on a larger box — a retry at unchanged concurrency would likely OOM again, since the failure is deterministic under overlap rather than transient.
- TOU structure handler
