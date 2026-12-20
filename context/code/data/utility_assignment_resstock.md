# ResStock utility assignment

How electric and gas utilities are assigned to ResStock buildings — generic architecture, state-specific implementations (NY, MD, NJ, RI), and instructions for adding new states.

**Use when:** Working on utility assignment for any state, adding a new state, excluded gas utility handling, PUMA–utility overlap, nearest-neighbor PUMA fill, or ResStock metadata columns `sb.electric_utility` / `sb.gas_utility`.

---

## Overview

- **Dispatcher:** `data/resstock/utility_assignment/assign_utility.py` — reads `state_configs.yaml`, dynamically imports the state-specific module, and calls its `assign_utility(metadata, **kwargs)` entry point. No `if state == "XX":` branches; adding a config entry and a module is enough.
- **State modules:** `assign_utility_ny.py` (GIS-based, HIFLD electric + gas, name crosswalk, excluded utilities), `assign_utility_md.py` (GIS-based, national HIFLD electric + gas filtered to MD utilities, nearest-neighbor PUMA fill), `assign_utility_ct.py` (GIS-based, national HIFLD; gas overlap weighted by gas-heated homes per Census block), `assign_utility_nj.py` (GIS-based, NJDEP polygons, drawn by PUMA-county-city cell; see [New Jersey (NJ)](#new-jersey-nj)), `assign_utility_ri.py` (rule-based, no GIS).
- **Inputs:** ResStock metadata (with `in.puma`, `in.heating_fuel`, `has_natgas_connection`), electric and gas utility service-territory polygons (CSV with WKT), Census PUMAs (pygris).
- **Outputs:** Same metadata with `sb.electric_utility` and `sb.gas_utility` added (or overwritten).
- **Logic:** PUMA–utility overlap → PUMA-level probability tables → per-building sampling (deterministic seed). Electric: every building gets an electric utility. Gas: only buildings with `has_natgas_connection` get a gas utility; others get null.
- **Generic functions:** `create_hh_utilities()`, `zero_excluded_gas_utilities_and_renormalize()`, `fill_missing_puma_probabilities()`, `calculate_puma_utility_overlap()`, `calculate_utility_probabilities()`, `calculate_prior_distributions()`, `sample_utility_per_building()`, `print_comparison_summary()`, `puma_id_series_for_join()`, `read_csv_to_gdf_from_s3()` all live in `utils/data_prep/resstock/utility_assignment/utils.py` and are state-generic.

---

## Excluded gas utilities

A fixed set of **excluded gas utilities** are excluded from assignment: their prior probability is set to zero before sampling.

- **Constant:** `EXCLUDED_GAS_UTILITIES` in `assign_utility_ny.py` (loaded from `data/resstock/state_configs.yaml` → `NY.utility_assignment.kwargs.excluded_gas_utilities`):
  - `bath`, `chautauqua`, `corning`, `fillmore`, `reserve`, `stlaw`
- **Rationale:** These utilities have very few customers; we do not assign ResStock buildings to them for rate-design/BAT purposes.
- **Implementation:** `zero_excluded_gas_utilities_and_renormalize()` (in `utils/data_prep/resstock/utility_assignment/utils.py`), called from `create_hh_utilities()` when `excluded_gas_utilities` is non-empty:
  1. Set to 0 the probability columns whose name is in `excluded_utilities`.
  2. For each PUMA row, if the remaining (non-excluded) gas probabilities sum to zero, the PUMA is "bad" and must be handled (see below).
  3. Otherwise, renormalize each row so gas probabilities sum to 1.
  4. Final gas probability table is used by `sample_utility_per_building(..., only_when_fuel="Natural Gas")`.

---

## PUMAs with zero gas probability after zeroing

If, for a given PUMA, **all** gas probability was in excluded utilities, then after zeroing that PUMA has no gas utility left. Two behaviors:

1. **`pumas` not provided:** `zero_excluded_gas_utilities_and_renormalize(..., pumas=None)` raises `ValueError` with the affected `puma_id`(s).
2. **`pumas` provided (GeoDataFrame):** A **donor** PUMA is chosen and its gas probability row is used for the bad PUMA.
   - **Donor selection:** Prefer a **good** PUMA (non-zero gas probability after exclusion) that is **adjacent** to the bad PUMA (geometries touch). Among adjacent good PUMAs, choose the one whose centroid is closest to the bad PUMA's centroid. If no adjacent good PUMA exists, use the good PUMA with the nearest centroid (fallback).
   - **Result:** The bad PUMA's row is replaced by the donor's gas probability row; then all rows are renormalized so each sums to 1.
   - **Debug:** When a donor is used, the script prints the bad PUMA id, donor PUMA id, whether it was "adjacent (touching boundary)" or "no adjacent PUMA with gas; using nearest by centroid (fallback)", distance, and -- if `puma_and_heating_fuel` is provided -- how many gas buildings (`has_natgas_connection`) are in the bad PUMA. It also prints the excluded utilities that were zeroed and their prior probabilities, and the resulting distribution after the nearest-neighbor approximation.

---

## PUMA ID normalization

PUMA identifiers can appear as integers or strings (e.g. `100` vs `"00100"`). For consistent matching between the gas-probability table and the PUMAs GeoDataFrame:

- **`puma_id_series_for_join(pumas)`** (in `utils/data_prep/resstock/utility_assignment/utils.py`) returns a pandas Series of 5-character zero-padded PUMA ids derived from `pumas`:
  - If `PUMACE10` exists: `pumas["PUMACE10"].astype(str).str.zfill(5)`.
  - Else if `GEOID` exists: last 5 characters of `GEOID`.
  - Else `None`.
- Bad/donor PUMA matching in `zero_excluded_gas_utilities_and_renormalize` uses this normalization (e.g. `str(bad_puma_id).zfill(5)`) so that geometry lookups and probability row replacement are consistent.

---

## Renormalization

After zeroing excluded gas utilities (and optionally replacing bad-PUMA rows with donor rows), **every row** of the gas probability table is renormalized so that the sum of all utility columns for that row equals 1. So each PUMA's gas distribution is a valid probability distribution for sampling.

---

## Excluded electric utilities

A state can list electric utilities that are assigned but not modeled. The list does not touch the assignment. It only stops the rate design side from writing an electric tariff map for those utilities.

- **Where:** `excluded_electric_utilities` at the state level of `data/resstock/state_configs.yaml` (a sibling of `utility_assignment`, not one of its `kwargs`). Read with `get_excluded_electric_utilities(state)` in `data/resstock/utils.py`; with no state it returns the union across states.
- **Current lists:** NJ only: `jcpl`, `ace`, `reco`, `sussex_rec` and the nine municipals. PSE&G is the one NJ electric utility modeled. See [pseg_residential_charges.md](../../decisions/2026_nj_hp_rates/tariffs/pseg_residential_charges.md#electric-utilities-that-are-not-modeled).
- **What it does:** `utils/data_prep/tariffs/mappers/write_tariff_maps_from_scenario.py` raises on a run whose `utility` is on the list. With no tariff map, the utility's buildings are in no run.
- **What it does not do:** Change `sb.electric_utility`. The buildings keep the excluded utility's name in `utility_assignment.parquet`.
- **Removing a utility:** Add its tariffs, then take it off the list.

| List                          | Location in `state_configs.yaml`    | Effect on the assignment                                 | Effect on tariff maps                                 |
| ----------------------------- | ----------------------------------- | -------------------------------------------------------- | ----------------------------------------------------- |
| `excluded_gas_utilities`      | `<STATE>.utility_assignment.kwargs` | Probability set to zero, so no building gets the utility | Gas mapper gives the utility `null_gas_tariff`        |
| `excluded_electric_utilities` | `<STATE>`                           | None                                                     | No electric tariff map can be written for the utility |

---

## Invocation and data flow

**Recommended (via main.py):** Utility assignment runs as step 2b inside `data/resstock/main.py` (`_assign_utility` function), immediately after metadata transforms (step 2a) and before load curve modifications. It operates directly on the `_sb` release — reads `metadata-sb.parquet` from the `_sb` tree (after all metadata transforms have been applied), routes to `assign_utility()` in `data/resstock/utility_assignment/assign_utility.py` which loads state configuration from `state_configs.yaml` internally, and writes `metadata_utility/state=<XX>/utility_assignment.parquet` into the `_sb` tree on local EBS, then uploads immediately to S3 via `aws s3 cp`. No separate copy step is needed. See `context/code/data/resstock_sb_release_pipeline_main_py.md` for details.

**State support:** A state is included in `SUPPORTED_UTILITY_STATES` when its entry in `data/resstock/state_configs.yaml` contains a `utility_assignment` key. The `utility_assignment` section specifies a `module` (dotted Python module path) and optional `kwargs` (passed to the module's `assign_utility()` function). GIS-based states store polygon filenames, CRS, and PUMA year under `kwargs`; CLI flags `--electric-poly-filename` / `--gas-poly-filename` / `--path-s3-gis-dir` override or supplement these at runtime. Pre-flight validation (`validate_utility_assignment_args`) checks that all requested states are in `SUPPORTED_UTILITY_STATES` before any data processing begins.

**Legacy (individual Justfile recipe):** `assign-utility-ny` in `data/resstock/Justfile` downloads NY polygons, then calls `assign_utility_ny.py` directly with S3 paths. In the old workflow this ran on the **standard** release (step 3), and the output was brought into `_sb` by the copy step (step 4). These individual recipes are still available for debugging.

- **Run order (legacy):** After `identify-hp-and-heating-type-all-upgrades-and-natgas-connection` (metadata has `has_natgas_connection` and `in.puma`). See `context/code/data/resstock_data_preparation_run_order.md`.
- **Output column file:** `metadata_utility/state=<XX>/utility_assignment.parquet` — contains only `bldg_id`, `sb.electric_utility`, `sb.gas_utility`.

---

## Tests

`tests/test_assign_utility_ny.py` covers:

- `EXCLUDED_GAS_UTILITIES` constant (loaded from `state_configs.yaml`).
- `puma_id_series_for_join` (PUMACE10, GEOID, missing columns).
- `zero_excluded_gas_utilities_and_renormalize`: no excluded cols (unchanged); zero + renormalize; bad PUMA with `pumas=None` (raises); bad PUMA with `pumas` and touching geometries (donor used, row sums to 1).
- Other helpers: `calculate_utility_probabilities`, `calculate_prior_distributions`, `sample_utility_per_building` (determinism, gas only when `has_natgas_connection`, etc.).

---

## Maryland (MD)

MD follows the same GIS-based pattern as NY (PUMA overlap → probability table → per-building sampling), but both electric and gas polygons come from the **national HIFLD shapefiles** (Electric Retail Service Territories and Natural Gas LDC Service Territories), filtered to MD's valid utilities. CT uses the same national-HIFLD loaders.

### Why national HIFLD, not a state filter

Querying HIFLD with `WHERE STATE='MD'` silently drops three of the five major MD investor-owned utilities, because multi-state utilities are filed under one state: Pepco under DC, Potomac Edison under PA, and Delmarva Power under DE. That made it look as if HIFLD had no polygons for them, covering only about 40% of MD customers.

Loading the national dataset and filtering by utility name instead of by the `STATE` attribute keeps those polygons. (A June 2026 interim approach used Census county polygons weighted by EIA-861 county service territory data; it was replaced by this one and removed.)

### Data flow

1. `load_national_hifld(utility_type, cache_dir)` in `utils/data_prep/resstock/utility_assignment/utils.py` loads the national dataset from the local cache (`paths.gis_cache_dir` in `config.yaml`), then S3 (`S3_GIS_DIR`), then the source (`HIFLD_ELEC_URLS` / `HIFLD_GAS_URLS`, with a manually downloaded DataLumos ZIP as the gas fallback).
2. `filter_hifld_for_state(national_gdf, "MD", fuel)` keeps only features whose HIFLD `NAME` matches a `hifld_names` entry for an MD utility in `utils/utility_codes.py`, and replaces `NAME` with a `utility` column of std names. Valid utilities with no matching polygon are logged and filled by nearest neighbor.
3. `assign_utility_md()` computes `calculate_puma_utility_overlap()` for electric and gas, converts overlaps to per-PUMA probabilities, fills missing PUMAs, and samples one utility per building (gas only for natural-gas-heated buildings).

Because HIFLD names are already mapped to std names in step 2, `assign_utility_md()` passes an empty `utility_name_map` to `calculate_utility_probabilities()`.

Major MD electric utilities (2023 EIA-861 residential customers, for scale):

| Utility                           | Std name   | Residential customers |
| --------------------------------- | ---------- | --------------------- |
| Baltimore Gas & Electric Co       | `bge`      | 1,208k                |
| Potomac Electric Power Co (Pepco) | `pepco`    | 548k                  |
| The Potomac Edison Company        | `poted`    | 253k                  |
| Delmarva Power                    | `dpl`      | 185k                  |
| Southern Maryland Elec Coop       | `smeco`    | 159k                  |
| Choptank Electric Cooperative     | `choptank` | ~30k                  |

MD gas LDCs (share of natgas-connected buildings, 2024 snapshot): Baltimore Gas and Electric 92.9%, Columbia Gas of Washington/Maryland 3.4%, Sand-Piper Energy 2.3%, Easton Utilities 1.3%, Elkton Gas 0.1%.

### PUMA boundaries

- **Source:** `pygris.pumas(state="MD", year=2019, cb=True)`.
- **Vintage:** 2019 — 2010-definition PUMAs. MD has 44 PUMAs.
- **CRS:** `state_crs: 2248` — NAD83 / Maryland State Plane (feet).
- **Load/cache:** via `load_pumas()` in `utils.py` (local cache → S3 → pygris fallback).

### Nearest-neighbor PUMA fill

`fill_missing_puma_probabilities` runs for both electric and gas. HIFLD territories have rural and suburban gaps, especially for gas, so PUMAs with no polygon overlap take the probabilities of the nearest PUMA that has them.

### No excluded gas utilities

`excluded_gas_utilities` is not set for MD. All gas LDCs are assigned; none are zeroed before sampling.

### State_configs.yaml kwargs for MD

```yaml
state_crs: 2248
puma_year: 2019
```

Valid utilities and their HIFLD names live in `utils/utility_codes.py`, not in `state_configs.yaml`.

### Running it

Utility assignment runs as step 2b of `data/resstock/main.py` (see [Invocation and data flow](#invocation-and-data-flow)).

### Output

`metadata_utility/state=MD/utility_assignment.parquet` — `bldg_id`, `sb.electric_utility`, `sb.gas_utility`. Written to local EBS and uploaded to `s3://data.sb/nrel/resstock/res_2024_amy2018_2_sb/metadata_utility/state=MD/utility_assignment.parquet`.

---

## New Jersey (NJ)

NJ is the first state assigned by **cell** (PUMA, county and city) instead of PUMA alone. The module is `data/resstock/utility_assignment/assign_utility_nj.py`. The method is in `context/methods/data_prep/resstock/utility_assignment/`, and the choices and results are in `context/decisions/2026_nj_hp_rates/resstock/utility_assignment.md`.

### Data flow

```text
NJDEP electric (layer 10) and gas (layer 11) territory polygons
  → load_njdep_territories()   — local cache → S3 → NJDEP ArcGIS, saved as njdep_{fuel}_territories.parquet
  → standardize_njdep_electric() / standardize_njdep_gas()   — NJDEP LABEL / NAME → std_name
2020 census blocks + ACS gas-heated homes + 2019 Census places + 2010-def PUMAs
  → add_block_cells()                        — every block gets puma, county, city
  → calculate_cell_utility_weights()         — housing units (electric) or gas-heated homes (gas) by cell and utility;
                                               cuts a territory out of the one it lies inside, splits other overlaps
  → calculate_cell_utility_probabilities()   — shares per cell; falls back to PUMA+county, then PUMA
  → sample_utility_per_cell()                — one draw per building in bldg_id order, seed 42
  → print_cell_assignment_summary()
```

`assign_utility()` loads the inputs and calls `assign_utility_nj()`, which takes preloaded GeoDataFrames. Tests and one-off checks call `assign_utility_nj()` directly.

### What differs from the PUMA-keyed states

- **No area overlap.** Both fuels use block weights. Blocks outside every polygon are left out. A territory at least 90% inside another is cut out of it (`carve_out_contained_territories`), and a block still inside two polygons splits its weight.
- **No `utility_name_map` or `hifld_names`.** The NJDEP label maps live in the module (`ELECTRIC_LABEL_TO_STD_NAME`, `MUNICIPAL_NAME_TO_STD_NAME`, `GAS_LABEL_TO_STD_NAME`). An unmapped label raises. The one municipal polygon with a blank `NAME` is identified by the Census place that contains it (`UNNAMED_MUNICIPAL_PLACE_TO_STD_NAME`).
- **No excluded gas utilities and no nearest-PUMA fill.** A cell with no probabilities at any of the three levels raises.
- **Buildings come from `select_cell_metadata`** (`bldg_id`, `puma`, `county`, `city`, `has_natgas_connection`), not `select_puma_and_heating_fuel_metadata`.

### State_configs.yaml kwargs for NJ

```yaml
state_crs: 3424
puma_year: 2019
place_year: 2019
```

`place_year` is the Census place vintage used to give blocks an `in.city` value. It must be the vintage whose cells match ResStock's.

NJ also sets `excluded_electric_utilities` at the state level, outside `kwargs` (see [Excluded electric utilities](#excluded-electric-utilities)).

### Running it

Utility assignment runs as step 2b of `data/resstock/main.py` (see [Invocation and data flow](#invocation-and-data-flow)). To run it alone, reading the `_sb` metadata from S3 and writing the assignment to S3:

```bash
uv run python -m data.resstock.utility_assignment.assign_utility --state NJ
```

It needs `CENSUS_API_KEY` in the project `.env`. The first run uploads the two NJDEP snapshots to `s3://data.sb/gis/utility_boundaries/` and the NJ PUMA shapefile to `s3://data.sb/gis/pumas/state=NJ/`.

### Tests

`tests/test_cell_utility_assignment.py` covers the shared cell helpers: block tagging, weights with overlaps and gaps, the cut for a territory inside another, fallback levels, and the draw (reproducible, equal to one `RandomState.choice` per building, gas gated on the connection). `tests/test_assign_utility_nj.py` covers the NJDEP label maps against `utils/utility_codes.py` and an end-to-end run on synthetic geometry.

### Output

`metadata_utility/state=NJ/utility_assignment.parquet` — `bldg_id`, `sb.electric_utility`, `sb.gas_utility`.

---

## Adding a new state

There are two patterns: **GIS-based** (like NY — PUMA overlap + probabilistic sampling) and **rule-based** (like RI — deterministic assignment, no GIS). A new GIS-based state should draw by cell, as NJ does: copy `assign_utility_nj.py` and its `state_configs.yaml` entry instead of the PUMA-keyed NY template below. Follow the checklist for the appropriate pattern.

Routing is fully dynamic: `assign_utility.py` reads the `module` from `state_configs.yaml`, imports it via `importlib`, and calls `mod.assign_utility(metadata, **kwargs)`. No `if state == "XX":` branches are needed — just a config entry and a module.

### Step 1 — `data/resstock/state_configs.yaml`

Add an entry keyed by the 2-letter state code. Every state needs `state_fips` and a `utility_assignment` section with at least a `module` pointing to the state's module. GIS-based states put their parameters in `kwargs`; rule-based states can omit `kwargs` entirely.

**Rule-based state (e.g. RI):**

```yaml
XX:
  state_fips: "00"
  add_vulnerability_columns: false
  utility_assignment:
    module: data.resstock.utility_assignment.assign_utility_xx
```

**GIS-based state (e.g. NY):**

```yaml
XX:
  state_fips: "00"
  add_vulnerability_columns: true
  utility_assignment:
    module: data.resstock.utility_assignment.assign_utility_xx
    kwargs:
      state_crs: 0000            # EPSG code for area calculations
      puma_year: 2019            # Census PUMA vintage (used by pygris)
      electric_poly_filename: xx_electric_utilities_YYYYMMDD.csv
      gas_poly_filename: xx_gas_utilities_YYYYMMDD.csv
      excluded_gas_utilities:    # optional — gas utility names to zero before sampling
        - smallutil1
```

**Optional, for either kind of state:** a state-level `excluded_electric_utilities` list of electric utilities that are assigned but have no tariffs. It sits beside `utility_assignment`, not under `kwargs` (see [Excluded electric utilities](#excluded-electric-utilities)).

```yaml
XX:
  excluded_electric_utilities:
    - smallutil2
  utility_assignment:
    module: data.resstock.utility_assignment.assign_utility_xx
```

**How `SUPPORTED_UTILITY_STATES` is derived:** `assign_utility.py` reads `state_configs.yaml` at import time and includes every state whose entry contains a `utility_assignment` key. Adding the key is enough; no manual set update is needed.

**How kwargs are dispatched:** `assign_utility.py` merges the YAML `kwargs` with any CLI overrides (`path_s3_gis_dir`, `electric_poly_filename`, `gas_poly_filename`) before calling the state module's `assign_utility()`. CLI values replace the YAML defaults when provided.

### Step 2 — `data/resstock/utility_assignment/assign_utility_{xx}.py`

Create a new state-specific module that exposes an `assign_utility(metadata, **kwargs)` function. This is the entry point called by the dynamic dispatch.

**GIS-based (NY pattern):** The `assign_utility()` function receives all kwargs from YAML + CLI overrides. It loads GIS data (polygon CSVs from S3, PUMAs via pygris), builds the state-specific utility name crosswalk, and delegates to `create_hh_utilities()`:

```python
from data.resstock.utils import load_state_configs, select_puma_and_heating_fuel_metadata
from utils.data_prep.resstock.utility_assignment.utils import create_hh_utilities, read_csv_to_gdf_from_s3

EXCLUDED_GAS_UTILITIES: frozenset[str] = frozenset(
    (load_state_configs()["XX"]["utility_assignment"].get("kwargs") or {}).get("excluded_gas_utilities", [])
)


def assign_utility(
    metadata: pl.LazyFrame,
    *,
    path_s3_gis_dir: str,
    electric_poly_filename: str,
    gas_poly_filename: str,
    state_crs: int,
    puma_year: int,
    excluded_gas_utilities: list[str] | None = None,
) -> pl.LazyFrame:
    # Load polygon CSVs from S3, fetch PUMAs via pygris, build name map,
    # call create_hh_utilities(), join back to metadata.
    # See assign_utility_ny.py for the full pattern.
    ...
```

**Rule-based (RI pattern):** The `assign_utility()` function ignores extra kwargs and directly computes the assignment:

```python
def assign_utility(metadata: pl.LazyFrame, **_kwargs: Any) -> pl.LazyFrame:
    return assign_utility_xx(metadata)
```

### Step 3 — Tests

Add `tests/test_assign_utility_{xx}.py`. At minimum cover:

- Any state-specific constants (e.g. `EXCLUDED_GAS_UTILITIES` loaded correctly from `state_configs.yaml`).
- The core assignment function with a small synthetic LazyFrame (no real S3 data).
- Edge cases relevant to the state (e.g. buildings without gas, missing puma values).

For GIS-based states, the generic helpers (`calculate_puma_utility_overlap`, `sample_utility_per_building`, etc.) are already tested in `tests/test_assign_utility_ny.py`; focus new tests on state-specific logic.

### Checklist summary

| Step | File                                                      | Action                                                                    |
| ---- | --------------------------------------------------------- | ------------------------------------------------------------------------- |
| 1    | `data/resstock/state_configs.yaml`                        | Add state entry with `utility_assignment.module` (and `kwargs` for GIS)   |
| 2    | `data/resstock/utility_assignment/assign_utility_{xx}.py` | Create state module with `assign_utility(metadata, **kwargs)` entry point |
| 3    | `tests/test_assign_utility_{xx}.py`                       | Add unit tests                                                            |

No changes to `data/resstock/utility_assignment/assign_utility.py` are needed — it dynamically imports the module specified in `state_configs.yaml`.
