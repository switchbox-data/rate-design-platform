"""Orchestration entry point for the ResStock data pipeline.

Runs three phases for each requested state:
  1. Fetch  — download raw ResStock parquet files to the local EBS mount via bsf.
  2. Modify — apply Switchbox-specific metadata transformations (HP customers,
              heating type, natural gas connection, vulnerability columns).
              All four transforms are on by default; pass False to skip any.
  3. Upload — sync the modified local files to the corresponding S3 path.
  4. Real-world checks — compare the upgrade-00 stock to EIA-861, EIA-176, and
              ACS PUMS and warn on large gaps (advisory; never fails the run).

Metadata transforms run in dependency order:
  identify_hp_customers → identify_heating_type → identify_natgas_connection
  → add_vulnerability_columns (NY only)

Usage::

    uv run python -m data.resstock.main --state NY
    uv run python -m data.resstock.main --state NY RI
    uv run python -m data.resstock.main --state RI --path-output-dir /data.sb/nrel/resstock
    uv run python -m data.resstock.main --state NY --file-types metadata load_curve_hourly load_curve_annual
    uv run python -m data.resstock.main --state NY --upgrade-ids 0 2
    uv run python -m data.resstock.main --state NY --identify-hp-customers False
    uv run python -m data.resstock.main --state NY --identify-natgas-connection False
    uv run python -m data.resstock.main --state RI --add-vulnerability-columns False
"""

from __future__ import annotations

import argparse
import contextlib
import gc
import subprocess
import sys
from pathlib import Path

import polars as pl
import yaml

from data.resstock.constants import (
    CONFIG_PATH,
    HEATING_TYPE_COLS,
    HP_CUSTOMERS_COLS,
    NATGAS_CONNECTION_COLS,
    SB_CLONE_EXCLUDED_FILE_TYPES,
    VULNERABILITY_COLS,
)
from data.resstock.load_curve.adjust_gas_usage import (
    adjust_gas_usage_hourly_dir,
    load_eia176_residential_kwh,
    resstock_weighted_gas_kwh,
)
from data.resstock.load_curve.adjust_mf_electricity import (
    BUILDING_TYPE_RECS_COL,
    adjust_mf_electricity_parquet,
)
from data.resstock.load_curve.aggregate_loads import (
    process_upgrade,
)
from data.resstock.load_curve.approximate_non_hp_load import (
    _find_nearest_neighbors,
    _identify_non_hp_mf,
    _identify_other_fuel_types,
    update_load_curve_hourly,
)
from data.resstock.load_curve.approximate_non_hp_load import (
    update_metadata as update_non_hp_metadata,
)
from data.resstock.load_curve.derived_columns import drop_emissions_hourly_dir
from data.resstock.manifest import (
    fail_run,
    finish_run,
    mark_crashed_runs,
    new_run_record,
    record_step,
    upsert_run,
)
from data.resstock.metadata.add_vulnerability_columns import (
    add_vulnerability_columns,
    load_puma_conditional_probs,
)
from data.resstock.metadata.identify_heating_type import identify_heating_type
from data.resstock.metadata.identify_hp_customers import identify_hp_customers
from data.resstock.metadata.identify_natgas_connection import identify_natgas_connection
from data.resstock.notify import notify_completed, notify_crashed, notify_failed
from data.resstock.nrel import fetch_resstock_data
from data.resstock.nrel.copy_resstock_data import clone_release
from data.resstock.utility_assignment.assign_utility import (
    SUPPORTED_UTILITY_STATES,
    assign_utility,
)
from data.resstock.utils import (
    load_state_configs,
    normalize_nargs_list,
    parse_bool,
    resolve_upgrade_ids,
    upload,
    upload_manifest,
)
from data.resstock.validations import (
    validate_gas_usage_inputs,
    validate_local_files,
    validate_metadata_columns,
    validate_metadata_output,
    validate_metadata_readable,
    validate_no_stale_aggregate_loads,
    validate_s3_objects,
    validate_utility_assignment_args,
)
from data.resstock.validations.real_world_checks import run_post_pipeline_checks
from data.resstock.warnings import collect_run_warnings

# ── Defaults from data/resstock/config.yaml ───────────────────────────────────

with CONFIG_PATH.open() as _f:
    _cfg = yaml.safe_load(_f)

_DEFAULT_OUTPUT_DIR: str = _cfg["paths"]["output_dir"]
_DEFAULT_S3_DIR: str = _cfg["paths"]["s3_dir"]
_DEFAULT_S3_PUMS_DIR: str = _cfg["paths"]["s3_pums_dir"]
_DEFAULT_S3_GIS_DIR: str = _cfg["paths"]["s3_gis_dir"]
_DEFAULT_S3_EIA861_DIR: str = _cfg["paths"]["s3_eia861_dir"]
_DEFAULT_RELEASE_YEAR: int = _cfg["resstock"]["release_year"]
_DEFAULT_WEATHER_FILE: str = _cfg["resstock"]["weather_file"]
_DEFAULT_RELEASE_VERSION: int = _cfg["resstock"]["release_version"]
_DEFAULT_UPGRADE_IDS: list[str] = _cfg["resstock"]["upgrade_ids"]
_DEFAULT_FILE_TYPES: list[str] = _cfg["resstock"]["file_types"]
_MF_ADJ_UPGRADES: list[str] = _cfg["resstock"]["mf_adj_upgrade_ids"]
_APPROX_UPGRADES: list[str] = _cfg["resstock"]["approx_upgrade_ids"]
_UTILITY_ASSIGN_UPGRADE: str = _cfg["resstock"]["utility_assign_upgrade_id"]
_DEFAULT_PUMS_SURVEY: str = _cfg["pums"]["survey"]
_DEFAULT_PUMS_YEAR: str = str(_cfg["pums"]["year"])

# ── Per-state defaults from data/resstock/state_configs.yaml ──────────────────

_STATE_CONFIGS: dict[str, dict] = load_state_configs()


def _resolve_state_flag(
    cli_value: bool | None,
    state: str,
    key: str,
    *,
    default: bool = False,
) -> bool:
    """Resolve a per-state boolean flag: CLI override > state_configs > *default*."""
    if cli_value is not None:
        return cli_value
    return _STATE_CONFIGS.get(state, {}).get(key, default)


def _approximate_non_hp_load(
    *,
    states: list[str],
    path_sb: Path,
    upgrade_ids: list[str],
    sample: int,
) -> list[str]:
    """Approximate non-HP load curves via k-nearest-neighbor HVAC substitution.

    For each (state, upgrade) in ``approx_upgrade_ids`` that is also in
    ``upgrade_ids``, identifies non-HP multifamily and other-fuel-type buildings,
    finds their k nearest HP neighbors by heating-load RMSE, replaces their HVAC
    hourly columns with the neighbor average, and updates metadata accordingly.

    Returns a list of zero-padded upgrade IDs that were actually processed.

    When ``sample > 0`` only a subset of buildings is available locally (bsf filters
    both metadata and load curves to the sampled set).  The neighbor search is limited
    to those sampled buildings.  This is acceptable because ``--sample`` is a
    development/testing feature; run without ``--sample`` for production use.
    """
    padded_requested = [u.zfill(2) for u in upgrade_ids]
    active_upgrades = [uid for uid in _APPROX_UPGRADES if uid in padded_requested]
    processed_upgrades: list[str] = []

    for s in states:
        for upgrade in active_upgrades:
            loc = f"state={s} upgrade={upgrade}"
            local_lc_dir = path_sb / "load_curve_hourly" / f"state={s}" / f"upgrade={upgrade}"
            metadata_path = path_sb / "metadata" / f"state={s}" / f"upgrade={upgrade}" / "metadata-sb.parquet"
            if not metadata_path.exists():
                print(
                    f"  WARNING: {metadata_path} not found, skipping {loc}.",
                    flush=True,
                )
                continue
            if not local_lc_dir.exists():
                print(
                    f"  WARNING: {local_lc_dir} not found, skipping {loc}.",
                    flush=True,
                )
                continue

            print(f"  Processing {loc}...", flush=True)
            metadata = pl.scan_parquet(str(metadata_path))

            # When --sample > 0, bsf filters both metadata and load curves to the
            # sampled subset.  Restrict targets to buildings whose parquet exists
            # locally (defensive — in practice bsf keeps them in sync).
            local_bldg_ids: set[int] | None = None
            if sample > 0:
                local_bldg_ids = {int(p.stem.split("-")[0]) for p in local_lc_dir.iterdir() if p.suffix == ".parquet"}
                print(
                    f"    WARNING: --sample active — neighbor pool is limited to the "
                    f"{len(local_bldg_ids)} locally downloaded buildings. "
                    f"Run without --sample for production use.",
                    flush=True,
                )

            non_hp_parts = [
                _identify_non_hp_mf(metadata),
                _identify_other_fuel_types(metadata),
            ]
            non_hp_bldg_metadata = pl.concat(non_hp_parts).unique("bldg_id")

            if local_bldg_ids is not None:
                non_hp_bldg_metadata = non_hp_bldg_metadata.filter(pl.col("bldg_id").is_in(list(local_bldg_ids)))

            n_targets = (non_hp_bldg_metadata.collect()).height
            if n_targets == 0:
                print("    No non-HP target buildings, skipping.", flush=True)
                continue
            print(f"    {n_targets} non-HP target buildings.", flush=True)

            neighbor_map = _find_nearest_neighbors(
                metadata,
                non_hp_bldg_metadata,
                local_lc_dir,
                upgrade,
                k=15,
                include_cooling=False,
            )

            # Log neighbor-search summary.
            neighbor_counts = [len(v) for v in neighbor_map.values()]
            n_no_neighbors = sum(1 for c in neighbor_counts if c == 0)
            if neighbor_counts:
                avg_n = sum(neighbor_counts) / len(neighbor_counts)
                min_n = min(neighbor_counts)
                max_n = max(neighbor_counts)
                print(
                    f"    Neighbor search complete: {len(neighbor_map)} targets, "
                    f"neighbors per target: min={min_n} avg={avg_n:.1f} max={max_n}.",
                    flush=True,
                )
            if n_no_neighbors:
                print(
                    f"    WARNING: {n_no_neighbors} target(s) found no neighbors and will be skipped.",
                    flush=True,
                )

            natural_gas_usage = update_load_curve_hourly(
                neighbor_map,
                local_lc_dir,
                local_lc_dir,
                upgrade,
            )

            # Collect + write_parquet (not sink_parquet) because the scan source and
            # output target are the same file.
            updated_metadata = update_non_hp_metadata(
                non_hp_bldg_metadata,
                metadata,
                natural_gas_usage=natural_gas_usage,
            )
            (updated_metadata.collect()).write_parquet(str(metadata_path))
            print(
                f"    Done: updated {n_targets} buildings in {metadata_path.name}.",
                flush=True,
            )
            if upgrade not in processed_upgrades:
                processed_upgrades.append(upgrade)

            # Eagerly release the large intermediates so the next state/upgrade
            # starts with a clean memory budget.  Without this, the OOM killer can
            # fire on multi-state runs (exit code 137).
            del neighbor_map, natural_gas_usage, updated_metadata, non_hp_bldg_metadata
            gc.collect()

    return processed_upgrades


def _adjust_mf_electricity(
    *,
    states: list[str],
    path_raw: Path,
    path_sb: Path,
    upgrade_ids: list[str],
    sample: int,
) -> list[str]:
    """Apply MF non-HVAC electricity adjustment to the _sb release.

    For each (state, upgrade) combination in _MF_ADJ_UPGRADES, reads the
    full-population MF/SF electricity ratios from the raw ``load_curve_annual``
    (which is never copied to ``_sb``), then scales non-HVAC columns in each
    multifamily building's hourly parquet in ``path_sb``.

    Must run AFTER ``_approximate_non_hp_load`` so that approximated buildings'
    load curves are already present in ``_sb`` before the ratio is computed.

    Returns a list of zero-padded upgrade IDs that were actually processed.

    When ``--sample > 0``:
    - The MF/SF ratio is derived from only the sampled buildings, which may not
      represent the full state population.  A warning is printed.
    - If the sample contains no MF buildings, the step is skipped for that
      state/upgrade (nothing to adjust).
    - If the sample contains fewer than 2 SF buildings, the ratio computation
      defaults to 1.0 for all columns (effectively a no-op).  A warning is
      printed and the step proceeds so the pipeline does not halt.
    """
    padded_requested = [u.zfill(2) for u in upgrade_ids]
    active_upgrades = [uid for uid in _MF_ADJ_UPGRADES if uid in padded_requested]
    processed_upgrades: list[str] = []

    for s in states:
        for uid in active_upgrades:
            loc = f"state={s} upgrade={uid}"
            metadata_path = path_sb / "metadata" / f"state={s}" / f"upgrade={uid}" / "metadata-sb.parquet"
            lc_hourly_dir = path_sb / "load_curve_hourly" / f"state={s}" / f"upgrade={uid}"
            lca_dir = path_raw / "load_curve_annual" / f"state={s}" / f"upgrade={uid}"

            if not metadata_path.exists():
                print(
                    f"  WARNING: {metadata_path} not found, skipping {loc}.",
                    flush=True,
                )
                continue
            if not lc_hourly_dir.exists():
                print(
                    f"  WARNING: {lc_hourly_dir} not found, skipping {loc}.",
                    flush=True,
                )
                continue
            if not lca_dir.exists():
                print(
                    f"  WARNING: load_curve_annual not found at {lca_dir}, "
                    f"skipping {loc}. "
                    f"Ensure 'load_curve_annual' is in --file-types.",
                    flush=True,
                )
                continue

            print(f"  Processing {loc}...", flush=True)
            metadata = pl.scan_parquet(str(metadata_path))

            if sample > 0:
                print(
                    "    WARNING: --sample active — MF/SF electricity ratios are "
                    "computed from only the sampled buildings and may not represent "
                    "the full state population. "
                    "Run without --sample for production use.",
                    flush=True,
                )
                n_mf = (
                    metadata.filter(pl.col(BUILDING_TYPE_RECS_COL).str.contains("Multi-Family", literal=True))
                    .select(pl.len())
                    .collect()
                ).item()
                n_sf = (
                    metadata.filter(pl.col(BUILDING_TYPE_RECS_COL).str.contains("Single-Family", literal=True))
                    .select(pl.len())
                    .collect()
                ).item()
                if n_mf == 0:
                    print(
                        f"    WARNING: No MF buildings in sample for {loc} — "
                        f"skipping MF adjustment (nothing to adjust).",
                        flush=True,
                    )
                    continue
                if n_sf < 2:
                    print(
                        f"    WARNING: Fewer than 2 SF buildings in sample for "
                        f"{loc} ({n_sf} found) — MF/SF ratios will default to 1.0 "
                        f"(no scaling applied). Proceeding.",
                        flush=True,
                    )

            input_lca = pl.scan_parquet(str(lca_dir))
            adjust_mf_electricity_parquet(
                metadata=metadata,
                input_load_curve_annual=input_lca,
                load_curve_hourly_dir=lc_hourly_dir,
                path_metadata=metadata_path,
                upgrade_id=uid,
                storage_options={},
            )
            if uid not in processed_upgrades:
                processed_upgrades.append(uid)
            print(f"    Done: MF adjustment complete for {loc}.", flush=True)

            del metadata, input_lca
            gc.collect()

    return processed_upgrades


def _adjust_gas_usage(
    *,
    states: list[str],
    path_raw: Path,
    path_sb: Path,
    upgrade_ids: list[str],
    eia_year: int,
    sample: int,
) -> dict[str, float]:
    """Scale _sb hourly natural gas columns so weighted ResStock gas matches EIA-176.

    For each state, the factor is EIA-176 residential sales plus transportation
    in ``eia_year``
    divided by weighted upgrade-00 gas from the raw ``load_curve_annual``. That
    one factor is applied to the hourly gas columns of every requested upgrade.

    Returns the factor applied per state.
    """
    factors: dict[str, float] = {}
    for s in states:
        lca_dir = path_raw / "load_curve_annual" / f"state={s}" / "upgrade=00"
        if not any(lca_dir.glob("*.parquet")):
            raise RuntimeError(
                f"Upgrade 00 load_curve_annual not found at {lca_dir}; cannot "
                f"compute the gas scale factor for state={s}."
            )
        if sample > 0:
            print(
                "  WARNING: --sample active — weighted ResStock gas covers only the "
                "sampled buildings, so the gas scale factor will be too large. "
                "Run without --sample for production use.",
                flush=True,
            )

        resstock_kwh = resstock_weighted_gas_kwh(pl.scan_parquet(str(lca_dir)))
        eia_kwh = load_eia176_residential_kwh(state=s, year=eia_year)
        factor = eia_kwh / resstock_kwh
        print(
            f"  state={s}: EIA-176 {eia_year} residential sales + transport "
            f"{eia_kwh:,.0f} kWh / "
            f"ResStock upgrade 00 {resstock_kwh:,.0f} kWh = factor {factor:.4f}",
            flush=True,
        )

        for uid in upgrade_ids:
            uid_padded = uid.zfill(2)
            lc_hourly_dir = path_sb / "load_curve_hourly" / f"state={s}" / f"upgrade={uid_padded}"
            if not lc_hourly_dir.exists():
                print(
                    f"  WARNING: {lc_hourly_dir} not found, skipping state={s} upgrade={uid_padded}.",
                    flush=True,
                )
                continue
            print(f"  Scaling gas for state={s} upgrade={uid_padded}...", flush=True)
            adjust_gas_usage_hourly_dir(lc_hourly_dir, factor)
        factors[s] = factor
        gc.collect()

    return factors


def _drop_emissions_columns(*, states: list[str], path_sb: Path, upgrade_ids: list[str]) -> dict[str, int]:
    """Drop the emissions columns from every _sb hourly file of the requested upgrades.

    Call when any load adjustment ran. The columns hold NREL's emissions for the
    original loads. Returns the number of files rewritten per state and upgrade.
    """
    rewritten: dict[str, int] = {}
    for s in states:
        for uid in (u.zfill(2) for u in upgrade_ids):
            lc_hourly_dir = path_sb / "load_curve_hourly" / f"state={s}" / f"upgrade={uid}"
            if not lc_hourly_dir.exists():
                print(f"  WARNING: {lc_hourly_dir} not found, skipping state={s} upgrade={uid}.", flush=True)
                continue
            n_files = drop_emissions_hourly_dir(lc_hourly_dir)
            print(f"  state={s} upgrade={uid}: {n_files:,} files", flush=True)
            rewritten[f"state={s} upgrade={uid}"] = n_files
        gc.collect()
    return rewritten


def _assign_utility(
    *,
    states: list[str],
    path_sb: Path,
    sample: int,
    s3_base_sb: str,
    path_s3_gis_dir: str,
    electric_poly_filename: str | None,
    gas_poly_filename: str | None,
) -> None:
    """Write metadata_utility/state=<s>/utility_assignment.parquet for each state.

    Reads upgrade-00 metadata-sb.parquet from the _sb release, calls
    ``assign_utility`` (which routes to the state-specific implementation and
    handles all GIS data loading), and writes + uploads the result.

    Supported states are those in ``SUPPORTED_UTILITY_STATES``; any other state
    is skipped with an ERROR message.  State-specific logic (polygon loading,
    pygris, etc.) lives in ``data/resstock/utility_assignment/assign_utility.py``.

    The output is uploaded to S3 via ``aws s3 cp`` immediately after each state
    is processed.

    When ``--sample > 0``:
    - For RI: no effect — the rule-based assignment is deterministic and complete.
    - For NY: the probability distributions come from GIS overlaps (not from the
      sample), so the assignment quality is unaffected.  A note is printed to
      set expectations.
    """
    for s in states:
        loc = f"state={s}"
        metadata_path = (
            path_sb / "metadata" / f"state={s}" / f"upgrade={_UTILITY_ASSIGN_UPGRADE}" / "metadata-sb.parquet"
        )

        out_dir = path_sb / "metadata_utility" / f"state={s}"
        out_path = out_dir / "utility_assignment.parquet"
        out_dir.mkdir(parents=True, exist_ok=True)

        print(f"  Processing {loc}...", flush=True)
        metadata = pl.scan_parquet(str(metadata_path))

        if sample > 0:
            n_bldgs = (metadata.select(pl.len()).collect()).item()
            print(
                f"    NOTE: --sample active ({n_bldgs} buildings in local metadata). "
                f"Utility assignment probabilities are derived from GIS data, not "
                f"from the sample, so assignment quality is unaffected.",
                flush=True,
            )

        try:
            result = assign_utility(
                state=s,
                metadata=metadata,
                path_s3_gis_dir=path_s3_gis_dir,
                electric_poly_filename=electric_poly_filename,
                gas_poly_filename=gas_poly_filename,
            )
        except ValueError as exc:
            print(f"  ERROR: {exc} Skipping {loc}.", flush=True)
            continue

        # Keep only the assignment columns — the full metadata belongs in
        # metadata-sb.parquet (per-upgrade), not in the utility assignment file.
        result_slim = result.select("bldg_id", "sb.electric_utility", "sb.gas_utility")
        (result_slim.collect()).write_parquet(str(out_path))
        print(f"    Written: {out_path}", flush=True)

        # Upload immediately so the file is on S3 even if a later state fails.
        s3_dest = f"{s3_base_sb.rstrip('/')}/metadata_utility/state={s}/utility_assignment.parquet"
        print(f"    Uploading → {s3_dest}", flush=True)
        upload_rc = subprocess.run(
            ["aws", "s3", "cp", str(out_path), s3_dest],
            check=False,
        ).returncode
        if upload_rc != 0:
            raise RuntimeError(f"aws s3 cp failed (exit {upload_rc}): utility_assignment for {loc} → {s3_dest}")

        print(f"    Done: utility assignment complete for {loc}.", flush=True)

        del metadata, result, result_slim
        gc.collect()


def _add_aggregate_loads(
    *,
    states: list[str],
    path_sb: Path,
    path_raw: Path,
    upgrade_ids: list[str],
    release: str,
    s3_base_sb: str,
    sample: int,
    workers: int,
    add_monthly: bool,
    add_annual: bool,
) -> list[str]:
    """Aggregate _sb hourly load curves into requested time resolutions and upload.

    Reads each hourly parquet once per building in a ThreadPoolExecutor, then
    conditionally performs:
    - Monthly aggregation (when *add_monthly* is True): writes one monthly
      parquet per building.
    - Annual aggregation (when *add_annual* is True): accumulates one row per
      building, then writes one consolidated annual parquet per upgrade (joined
      to raw NREL annual params from ``path_raw``).

    Aggregation rules come from bsf's column-aggregation CSV for ``release``.
    After each state is processed, the output directories are synced to S3.

    Returns the list of (state, upgrade) pairs processed, as
    ``"state=<s> upgrade=<uid>"``, for manifest recording.
    """
    from data.resstock.load_curve.aggregate_loads import (
        is_annual_metric_column,
        load_bsf_aggregation_map,
    )

    outputs_label = " + ".join(name for name, flag in [("monthly", add_monthly), ("annual", add_annual)] if flag)
    print(f"  Loading bsf aggregation rules for release '{release}'...", flush=True)
    rules = load_bsf_aggregation_map(release)
    annual_n = sum(1 for c in rules if is_annual_metric_column(c))
    print(
        f"    {len(rules)} column rules loaded ({annual_n} used for annual subset).",
        flush=True,
    )

    processed: list[str] = []

    for s in states:
        if sample > 0:
            print(
                f"  NOTE: --sample active for state={s}. "
                f"Aggregated load curves will be generated only for the sampled "
                f"buildings. Run without --sample for production.",
                flush=True,
            )

        for uid in [u.zfill(2) for u in upgrade_ids]:
            loc = f"state={s} upgrade={uid}"
            hourly_dir = path_sb / "load_curve_hourly" / f"state={s}" / f"upgrade={uid}"

            if not hourly_dir.exists():
                print(
                    f"  WARNING: Hourly directory not found, skipping {loc}: {hourly_dir}",
                    flush=True,
                )
                continue

            n_files = len(list(hourly_dir.glob("*.parquet")))
            if n_files == 0:
                print(
                    f"  WARNING: No hourly parquets in {hourly_dir}, skipping {loc}.",
                    flush=True,
                )
                continue

            print(
                f"  Aggregating {n_files:,} hourly files → {outputs_label} for {loc}...",
                flush=True,
            )
            process_upgrade(
                path_input=path_sb,
                path_output=path_sb,
                state=s,
                upgrade=uid,
                rules=rules,
                workers=workers,
                add_monthly=add_monthly,
                add_annual=add_annual,
                path_annual_raw=path_raw if add_annual else None,
            )
            processed.append(loc)

        file_types_to_upload: list[str] = []
        if add_monthly:
            file_types_to_upload.append("load_curve_monthly")
        if add_annual:
            file_types_to_upload.append("load_curve_annual")

        for file_type in file_types_to_upload:
            state_dir = path_sb / file_type / f"state={s}"
            if state_dir.exists():
                n_out = sum(1 for _ in state_dir.rglob("*") if _.is_file())
                s3_dest = f"{s3_base_sb.rstrip('/')}/{file_type}/state={s}/"
                print(
                    f"  Uploading {file_type}/state={s} ({n_out:,} files) → {s3_dest}",
                    flush=True,
                )
                upload_rc = subprocess.run(
                    ["aws", "s3", "sync", str(state_dir), s3_dest, "--quiet"],
                    check=False,
                ).returncode
                if upload_rc != 0:
                    raise RuntimeError(f"aws s3 sync failed (exit {upload_rc}): {file_type}/state={s}/ → {s3_dest}")
                print("    Done.", flush=True)
            else:
                print(
                    f"  WARNING: No {file_type} output directory for state={s} — nothing to upload.",
                    flush=True,
                )

    return processed


def _modify_metadata(
    metadata: pl.LazyFrame,
    upgrade_id: str,
    *,
    run_identify_hp_customers: bool,
    run_identify_heating_type: bool,
    run_identify_natgas_connection: bool,
    path_raw: Path,
    state: str,
    run_add_vulnerability_columns: bool,
    pums_base_dir: str | None = None,
    pums_survey: str | None = None,
    pums_year: str | None = None,
) -> pl.LazyFrame:
    """Chain all metadata transformations in dependency order.

    Steps and their dependencies:
      1. identify_hp_customers       → adds postprocess_group.has_hp
      2. identify_heating_type       → adds heating_type columns (requires has_hp)
      3. identify_natgas_connection  → adds has_natgas_connection (requires heats_with_natgas;
                                       loads load_curve_annual from the raw release at path_raw,
                                       not from _sb, because load_curve_annual is never copied
                                       to _sb — it has no post-approximation equivalent)
      4. add_vulnerability_columns   → adds LMI vulnerability columns (NY only;
                                       loads PUMS conditional probs from S3)

    Each step receives and returns a LazyFrame. Steps 3 and 4 have internal collects for
    validation; step 4 always materialises the full frame. I/O (scan_parquet / sink_parquet)
    and iteration over states/upgrades is handled by the caller.

    Note: has_natgas_connection is re-derived from _sb load_curve_hourly by
    update_non_hp_metadata (step 2b-i) for any buildings whose HVAC load curves are
    approximated, so the raw-annual baseline set here is only the final value for
    non-approximated buildings.
    """
    if run_identify_hp_customers:
        metadata = identify_hp_customers(metadata=metadata, upgrade_id=upgrade_id)
    if run_identify_heating_type:
        metadata = identify_heating_type(metadata=metadata, upgrade_id=upgrade_id)
    if run_identify_natgas_connection:
        lca_dir = path_raw / "load_curve_annual" / f"state={state}" / f"upgrade={upgrade_id}"
        if not lca_dir.exists():
            raise RuntimeError(
                f"[state={state} upgrade={upgrade_id}] load_curve_annual not found "
                f"in the raw release at {lca_dir}. "
                f"Ensure 'load_curve_annual' is in --file-types so it is fetched."
            )
        load_curve_annual = pl.scan_parquet(str(lca_dir))
        metadata = identify_natgas_connection(metadata=metadata, load_curve_annual=load_curve_annual)
    if run_add_vulnerability_columns:
        if pums_base_dir is None or pums_survey is None or pums_year is None:
            raise ValueError(
                "pums_base_dir, pums_survey, and pums_year are required when --add-vulnerability-columns True."
            )
        puma_conditional_probs = load_puma_conditional_probs(
            pums_base_dir=pums_base_dir,
            survey=pums_survey,
            year=pums_year,
            state=state,
        )
        metadata = add_vulnerability_columns(
            metadata=metadata,
            puma_conditional_probs=puma_conditional_probs,
        )
    return metadata


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ResStock data pipeline: fetch, modify, and upload.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    ## Input and output paths
    parser.add_argument(
        "--path-output-dir",
        default=_DEFAULT_OUTPUT_DIR,
        metavar="DIR",
        help="Local EBS directory where ResStock parquet files are written.",
    )
    parser.add_argument(
        "--path-s3-dir",
        default=_DEFAULT_S3_DIR,
        metavar="S3_URI",
        help="S3 base URI mirroring the local output directory.",
    )
    parser.add_argument(
        "--path-s3-gis-dir",
        default=_DEFAULT_S3_GIS_DIR,
        metavar="S3_URI",
        help=(f"S3 directory containing utility polygon CSV files (default: {_DEFAULT_S3_GIS_DIR})."),
    )
    parser.add_argument(
        "--path-s3-pums-dir",
        default=_DEFAULT_S3_PUMS_DIR,
        metavar="S3_URI",
        help="S3 base URI for Census PUMS person data (used by add-vulnerability-columns).",
    )

    ## State, release, and sample information for ResStock data fetch
    parser.add_argument(
        "--state",
        nargs="+",
        required=True,
        metavar="STATE",
        help="One or more 2-letter state codes (e.g. NY RI).",
    )
    parser.add_argument(
        "--release-year",
        type=int,
        default=_DEFAULT_RELEASE_YEAR,
        help="ResStock release year.",
    )
    parser.add_argument(
        "--weather-file",
        default=_DEFAULT_WEATHER_FILE,
        help="AMY weather file identifier.",
    )
    parser.add_argument(
        "--release-version",
        type=int,
        default=_DEFAULT_RELEASE_VERSION,
        help="ResStock release version number.",
    )
    parser.add_argument(
        "--upgrade-ids",
        nargs="+",
        default=None,
        metavar="ID",
        help=(
            "Upgrade IDs to download (space-separated integers). "
            "Default: the state's upgrade_ids in state_configs.yaml, "
            "or resstock.upgrade_ids in config.yaml when the state has no list."
        ),
    )
    parser.add_argument(
        "--file-types",
        nargs="+",
        default=_DEFAULT_FILE_TYPES,
        metavar="TYPE",
        help="File types to download (e.g. metadata load_curve_hourly load_curve_annual).",
    )
    parser.add_argument(
        "--sample",
        type=int,
        default=0,
        help="Number of buildings to sample (0 = all).",
    )

    ## ResStock data modification flags
    parser.add_argument(
        "--identify-hp-customers",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Add postprocess_group.has_hp to metadata (default: True). "
            "Must be True for identify-heating-type to work correctly."
        ),
    )
    parser.add_argument(
        "--identify-heating-type",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=("Add heating-type columns to metadata (default: True). Requires identify-hp-customers."),
    )
    parser.add_argument(
        "--identify-natgas-connection",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Add has_natgas_connection to metadata from load_curve_annual (default: True). "
            "Requires identify-heating-type and 'load_curve_annual' in --file-types."
        ),
    )
    parser.add_argument(
        "--add-vulnerability-columns",
        type=parse_bool,
        default=None,
        metavar="BOOL",
        help=(
            "Add LMI vulnerability columns from PUMS. "
            "Default: per-state from state_configs.yaml (True for NY, False for RI). "
            "Pass True/False to override for all states."
        ),
    )
    parser.add_argument(
        "--approximate-non-hp-load",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Approximate non-HP load curves via k-nearest-neighbor HVAC "
            "substitution (default: True). Runs for each upgrade in "
            "approx_upgrade_ids (config.yaml) that is also in --upgrade-ids, "
            "and only when load_curve_hourly is in --file-types."
        ),
    )
    parser.add_argument(
        "--adjust-mf-electricity",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Apply MF non-HVAC electricity adjustment for each upgrade in "
            "mf_adj_upgrade_ids (config.yaml; currently 00, 01, 02) that is "
            "also in --upgrade-ids (default: True). Runs after "
            "approximate-non-hp-load. Requires load_curve_hourly and "
            "load_curve_annual in --file-types."
        ),
    )
    parser.add_argument(
        "--adjust-gas-usage",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Scale hourly natural gas columns of every requested upgrade by one "
            "statewide factor: EIA-176 residential sales + transport in "
            "--gas-usage-eia-year "
            "divided by weighted upgrade-00 ResStock gas (default: True). Runs "
            "after adjust-mf-electricity. Requires load_curve_hourly and "
            "load_curve_annual in --file-types."
        ),
    )
    parser.add_argument(
        "--gas-usage-eia-year",
        type=int,
        default=2018,
        metavar="YEAR",
        help="EIA-176 report year to scale ResStock gas to (default: 2018).",
    )
    parser.add_argument(
        "--assign-utility",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Assign electric/gas utilities to buildings and write "
            "metadata_utility/state=<s>/utility_assignment.parquet (default: True). "
            "Supported states: NY, RI. Runs after all metadata transforms. "
            "Requires 'metadata' in --file-types and upgrade 00 in --upgrade-ids."
        ),
    )
    parser.add_argument(
        "--add-monthly-loads",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Aggregate _sb hourly load curves into monthly load curves "
            "(default: True). Only runs when load_curve_hourly is in --file-types."
        ),
    )
    parser.add_argument(
        "--add-annual-loads",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "Aggregate _sb hourly load curves into annual load curves "
            "(default: True). Only runs when load_curve_hourly is in --file-types."
        ),
    )

    parser.add_argument(
        "--real-world-checks",
        type=parse_bool,
        default=True,
        metavar="BOOL",
        help=(
            "After upload, compare the upgrade-00 stock to EIA-861, EIA-176, and "
            "ACS PUMS and warn on large gaps (default: True). Never fails the run. "
            "Skipped with --sample or without upgrade 00. Tolerances: "
            "real_world_checks in config.yaml."
        ),
    )
    parser.add_argument(
        "--real-world-eia-year",
        type=int,
        default=None,
        metavar="YEAR",
        help=(
            "EIA-861 / EIA-176 year for the real-world checks. Default: the AMY "
            "year in the release name (required for TMY releases)."
        ),
    )
    parser.add_argument(
        "--path-s3-eia861-dir",
        default=_DEFAULT_S3_EIA861_DIR,
        metavar="S3_URI",
        help="S3 base URI for EIA-861 utility stats (used by the real-world checks).",
    )
    parser.add_argument(
        "--notify",
        type=parse_bool,
        default=None,
        metavar="BOOL",
        help=(
            "Post the run outcome (completed with real-world check summary, failed, "
            "or crashed) to Slack via SLACK_WEBHOOK_URL in .env. Never fails the run. "
            "Default: True, except for --sample runs."
        ),
    )

    # GIS-based utility assignment polygon filenames
    parser.add_argument(
        "--electric-poly-filename",
        default=None,
        metavar="FILENAME",
        help=(
            "Filename of the electric utility polygon CSV in --path-s3-gis-dir "
            "(e.g. ny_electric_utilities_20260309.csv). Overrides the default "
            "from state_configs.yaml. Required for GIS-based states."
        ),
    )
    parser.add_argument(
        "--gas-poly-filename",
        default=None,
        metavar="FILENAME",
        help=(
            "Filename of the gas utility polygon CSV in --path-s3-gis-dir "
            "(e.g. ny_gas_utilities_20260309.csv). Overrides the default "
            "from state_configs.yaml. Required for GIS-based states."
        ),
    )

    ## Census PUMS information
    parser.add_argument(
        "--pums-survey",
        default=_DEFAULT_PUMS_SURVEY,
        help="PUMS survey type (e.g. acs5) — selects PUMS vintage.",
    )
    parser.add_argument(
        "--pums-year",
        default=_DEFAULT_PUMS_YEAR,
        help="PUMS end year (e.g. 2021) — selects PUMS vintage.",
    )

    ## Other misc values
    parser.add_argument(
        "--aggregation-workers",
        type=int,
        default=50,
        metavar="N",
        help="Number of parallel workers for load curve aggregation (default: 50).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)

    # Normalize nargs="+" lists that may contain space-separated entries
    # (e.g. from Justfile invocation: --state "MD CT" → ["MD CT"] → ["MD", "CT"]).
    args.state = normalize_nargs_list(args.state)
    args.upgrade_ids = (
        resolve_upgrade_ids(args.state, _STATE_CONFIGS, _DEFAULT_UPGRADE_IDS)
        if args.upgrade_ids is None
        else normalize_nargs_list(args.upgrade_ids)
    )
    args.file_types = normalize_nargs_list(args.file_types)

    release = f"res_{args.release_year}_{args.weather_file}_{args.release_version}"
    release_sb = f"{release}_sb"
    path_raw = Path(args.path_output_dir) / release
    path_sb = Path(args.path_output_dir) / release_sb
    s3_base_raw = f"{args.path_s3_dir.rstrip('/')}/{release}"
    s3_base_sb = f"{args.path_s3_dir.rstrip('/')}/{release_sb}"

    # File types that will actually appear in _sb (excludes raw-only types).
    sb_file_types = [ft for ft in args.file_types if ft not in SB_CLONE_EXCLUDED_FILE_TYPES]

    # ── Manifest: start a run record ──────────────────────────────────────────
    # Ensure _sb directory and manifest exist before any I/O so that even a
    # pre-flight crash produces a record in the _sb manifest.
    path_sb.mkdir(parents=True, exist_ok=True)

    run = new_run_record(
        release=release,
        release_sb=release_sb,
        states=args.state,
        upgrade_ids=args.upgrade_ids,
        file_types=args.file_types,
        flags={
            "identify_hp_customers": args.identify_hp_customers,
            "identify_heating_type": args.identify_heating_type,
            "identify_natgas_connection": args.identify_natgas_connection,
            "add_vulnerability_columns": args.add_vulnerability_columns
            if args.add_vulnerability_columns is not None
            else {s: _resolve_state_flag(None, s, "add_vulnerability_columns") for s in args.state},
            "approximate_non_hp_load": args.approximate_non_hp_load,
            "adjust_mf_electricity": args.adjust_mf_electricity,
            "adjust_gas_usage": args.adjust_gas_usage,
            "gas_usage_eia_year": args.gas_usage_eia_year,
            "assign_utility": args.assign_utility,
            "add_monthly_loads": args.add_monthly_loads,
            "add_annual_loads": args.add_annual_loads,
            "real_world_checks": args.real_world_checks,
            "notify": args.notify if args.notify is not None else args.sample == 0,
            "aggregation_workers": args.aggregation_workers,
            "sample": args.sample,
        },
    )

    try:
        # ── 0. Pre-flight validations ─────────────────────────────────────────
        # These run before any I/O so the pipeline halts immediately on conflicts
        # that would otherwise corrupt the _sb release mid-run.
        print("Running pre-flight validations...", flush=True)

        # Retroactively mark any stale in_progress runs left by a previous
        # ungraceful exit (e.g. OOM kill, SIGKILL) as crashed.  Must run
        # *before* inserting this run — otherwise mark_crashed_runs would
        # immediately mark the brand-new in_progress entry as crashed.
        notify_crashed(mark_crashed_runs(path_raw) + mark_crashed_runs(path_sb))

        # Record the run in _sb immediately so that even a pre-flight crash
        # leaves a trace in the manifest.
        upsert_run(path_sb, run)
        run_warnings = collect_run_warnings(
            file_types=args.file_types,
            upgrade_ids=args.upgrade_ids,
            approximate_non_hp_load=args.approximate_non_hp_load,
            approx_upgrades=_APPROX_UPGRADES,
            adjust_mf_electricity=args.adjust_mf_electricity,
            mf_adj_upgrades=_MF_ADJ_UPGRADES,
            adjust_gas_usage=args.adjust_gas_usage,
            assign_utility=args.assign_utility,
            add_monthly_loads=args.add_monthly_loads,
            add_annual_loads=args.add_annual_loads,
        )
        if run_warnings:
            run["warnings"] = run_warnings
        validate_no_stale_aggregate_loads(
            state=args.state,
            upgrade_ids=args.upgrade_ids,
            file_types=args.file_types,
            add_monthly_loads=args.add_monthly_loads,
            add_annual_loads=args.add_annual_loads,
            path_sb=path_sb,
        )
        validate_utility_assignment_args(
            states=args.state,
            upgrade_ids=args.upgrade_ids,
            assign_utility=args.assign_utility,
            utility_assign_upgrade=_UTILITY_ASSIGN_UPGRADE,
            supported_states=SUPPORTED_UTILITY_STATES,
        )
        validate_gas_usage_inputs(
            states=args.state,
            upgrade_ids=args.upgrade_ids,
            file_types=args.file_types,
            adjust_gas_usage=args.adjust_gas_usage,
            path_raw=path_raw,
        )

        # ── 1. Fetch ──────────────────────────────────────────────────────────
        # ── 1a. Fetch raw ResStock data ────────────────────────────────────────
        print("Fetching raw ResStock data...", flush=True)
        rc = fetch_resstock_data.run(
            state=args.state,
            path_output_dir=args.path_output_dir,
            release_year=args.release_year,
            weather_file=args.weather_file,
            release_version=args.release_version,
            upgrade_ids=args.upgrade_ids,
            file_types=args.file_types,
            sample=args.sample,
        )
        if rc != 0:
            raise RuntimeError(f"bsf exited with code {rc}")
        print("Validating fetch...", flush=True)
        validate_local_files(
            label="fetch (step 1a)",
            state=args.state,
            upgrade_ids=args.upgrade_ids,
            file_types=args.file_types,
            base_path=path_raw,
        )
        record_step(run, "fetch", path=str(path_raw))
        upsert_run(path_raw, run)

        # ── 1b. Clone raw release to _sb (only the fetched states/file_types) ──
        # load_curve_annual is intentionally excluded: it has no post-modification
        # equivalent in _sb (no mechanism to re-derive it from modified hourly).
        n_copied = clone_release(
            path_raw=path_raw,
            path_sb=path_sb,
            states=args.state,
            upgrade_ids=args.upgrade_ids,
            file_types=sb_file_types,
        )
        path_sb.mkdir(parents=True, exist_ok=True)
        print("Validating clone...", flush=True)
        validate_local_files(
            label="clone (step 1b)",
            state=args.state,
            upgrade_ids=args.upgrade_ids,
            file_types=sb_file_types,
            base_path=path_sb,
        )
        record_step(run, "clone", files_copied=n_copied, path=str(path_sb))
        upsert_run(path_sb, run)

        # ── 2. Modify ─────────────────────────────────────────────────────────

        # ── 2a. Modify metadata ────────────────────────────────────────────────
        # Maps each active transform flag to its expected output columns and
        # name. Built once here so the inner loop doesn't re-evaluate args.
        _active_transforms: list[tuple[bool, frozenset[str], str]] = [
            (args.identify_hp_customers, HP_CUSTOMERS_COLS, "identify_hp_customers"),
            (args.identify_heating_type, HEATING_TYPE_COLS, "identify_heating_type"),
            (
                args.identify_natgas_connection,
                NATGAS_CONNECTION_COLS,
                "identify_natgas_connection",
            ),
        ]
        metadata_transforms_applied: list[str] = []
        print("Modifying metadata...", flush=True)
        for s in args.state:
            add_vuln = _resolve_state_flag(args.add_vulnerability_columns, s, "add_vulnerability_columns")
            for uid in args.upgrade_ids:
                upgrade_id_padded = uid.zfill(2)
                loc = f"state={s} upgrade={upgrade_id_padded}"
                metadata_dir = path_sb / "metadata" / f"state={s}" / f"upgrade={upgrade_id_padded}"
                input_path = metadata_dir / "metadata.parquet"
                output_path = metadata_dir / "metadata-sb.parquet"

                if not input_path.exists():
                    print(f"  WARNING: {input_path} not found, skipping.", flush=True)
                    continue
                print(f"  {loc}", flush=True)

                # Read metadata
                input_metadata = pl.scan_parquet(str(input_path))
                validate_metadata_readable(input_metadata, input_path, loc)

                output_metadata = _modify_metadata(
                    metadata=input_metadata,
                    upgrade_id=upgrade_id_padded,
                    run_identify_hp_customers=args.identify_hp_customers,
                    run_identify_heating_type=args.identify_heating_type,
                    run_identify_natgas_connection=args.identify_natgas_connection,
                    path_raw=path_raw,
                    state=s,
                    run_add_vulnerability_columns=add_vuln,
                    pums_base_dir=args.path_s3_pums_dir,
                    pums_survey=args.pums_survey,
                    pums_year=args.pums_year,
                )

                # Validate output schema for each active transformation.
                for _enabled, _cols, _name in _active_transforms:
                    if _enabled:
                        validate_metadata_columns(output_metadata, _cols, _name, loc)
                        if _name not in metadata_transforms_applied:
                            metadata_transforms_applied.append(_name)
                if add_vuln:
                    validate_metadata_columns(
                        output_metadata,
                        VULNERABILITY_COLS,
                        "add_vulnerability_columns",
                        loc,
                    )
                    if "add_vulnerability_columns" not in metadata_transforms_applied:
                        metadata_transforms_applied.append("add_vulnerability_columns")

                # Single sink at the end of the full transformation chain.
                output_metadata.sink_parquet(str(output_path))
                validate_metadata_output(output_path, loc)

        record_step(run, "modify_metadata", transforms=metadata_transforms_applied)
        upsert_run(path_sb, run)
        gc.collect()

        # ── 2b. Assign electric/gas utilities ─────────────────────────────────
        if args.assign_utility and "metadata" in args.file_types:
            print("Assigning utilities...", flush=True)
            try:
                _assign_utility(
                    states=args.state,
                    path_sb=path_sb,
                    sample=args.sample,
                    s3_base_sb=s3_base_sb,
                    path_s3_gis_dir=args.path_s3_gis_dir,
                    electric_poly_filename=args.electric_poly_filename,
                    gas_poly_filename=args.gas_poly_filename,
                )
                record_step(run, "assign_utility")
                upsert_run(path_sb, run)
                upload_manifest(path_sb, s3_base_sb)
            except Exception as exc:
                run.setdefault("warnings", []).append(f"assign_utility S3 upload failed: {exc}")
                upsert_run(path_sb, run)
                with contextlib.suppress(Exception):
                    upload_manifest(path_sb, s3_base_sb)
                raise
            gc.collect()

        # ── 2c. Modify load curves ─────────────────────────────────────────────

        loads_adjusted = False

        # ── 2c-i. Approximate non-HP load for configured upgrades ─────────────
        if (
            args.approximate_non_hp_load
            and any(u.zfill(2) in _APPROX_UPGRADES for u in args.upgrade_ids)
            and "load_curve_hourly" in args.file_types
        ):
            print("Approximating non-HP load curves...", flush=True)
            processed_approx = _approximate_non_hp_load(
                states=args.state,
                path_sb=path_sb,
                upgrade_ids=args.upgrade_ids,
                sample=args.sample,
            )
            loads_adjusted |= bool(processed_approx)
            record_step(run, "approximate_non_hp_load", upgrades=processed_approx)
            upsert_run(path_sb, run)
            gc.collect()

        # ── 2c-ii. Adjust MF non-HVAC electricity (mf_adj_upgrade_ids) ─────────
        if (
            args.adjust_mf_electricity
            and any(u.zfill(2) in _MF_ADJ_UPGRADES for u in args.upgrade_ids)
            and "load_curve_hourly" in args.file_types
        ):
            print("Adjusting MF non-HVAC electricity...", flush=True)
            processed_upgrades = _adjust_mf_electricity(
                states=args.state,
                path_raw=path_raw,
                path_sb=path_sb,
                upgrade_ids=args.upgrade_ids,
                sample=args.sample,
            )
            loads_adjusted |= bool(processed_upgrades)
            record_step(run, "adjust_mf_electricity", upgrades=processed_upgrades)
            upsert_run(path_sb, run)
            gc.collect()

        # ── 2c-iii. Scale natural gas to EIA-176 residential deliveries ───────
        if args.adjust_gas_usage and "load_curve_hourly" in args.file_types:
            print("Adjusting natural gas usage to EIA-176...", flush=True)
            gas_factors = _adjust_gas_usage(
                states=args.state,
                path_raw=path_raw,
                path_sb=path_sb,
                upgrade_ids=args.upgrade_ids,
                eia_year=args.gas_usage_eia_year,
                sample=args.sample,
            )
            loads_adjusted |= bool(gas_factors)
            record_step(
                run,
                "adjust_gas_usage",
                eia_year=args.gas_usage_eia_year,
                scale_factors=gas_factors,
                upgrades=[u.zfill(2) for u in args.upgrade_ids],
            )
            upsert_run(path_sb, run)
            gc.collect()

        # ── 2c-iv. Drop emissions columns, which describe the unadjusted loads ─
        if loads_adjusted:
            print("Dropping emissions columns from adjusted hourly loads...", flush=True)
            rewritten = _drop_emissions_columns(states=args.state, path_sb=path_sb, upgrade_ids=args.upgrade_ids)
            record_step(run, "drop_emissions_columns", files_rewritten=rewritten)
            upsert_run(path_sb, run)
            gc.collect()

        # ── 2d. Aggregate load curves (monthly / annual) ────────────────────
        _wants_aggregation = (
            args.add_monthly_loads or args.add_annual_loads
        ) and "load_curve_hourly" in args.file_types
        if _wants_aggregation:
            agg_label = " + ".join(
                name
                for name, flag in [
                    ("monthly", args.add_monthly_loads),
                    ("annual", args.add_annual_loads),
                ]
                if flag
            )
            print(f"Aggregating load curves ({agg_label})...", flush=True)
            try:
                processed_agg = _add_aggregate_loads(
                    states=args.state,
                    path_sb=path_sb,
                    path_raw=path_raw,
                    upgrade_ids=args.upgrade_ids,
                    release=release,
                    s3_base_sb=s3_base_sb,
                    sample=args.sample,
                    workers=args.aggregation_workers,
                    add_monthly=args.add_monthly_loads,
                    add_annual=args.add_annual_loads,
                )
                record_step(run, "add_aggregate_loads", processed=processed_agg)
                upsert_run(path_sb, run)
                upload_manifest(path_sb, s3_base_sb)
            except Exception as exc:
                run.setdefault("warnings", []).append(f"add_aggregate_loads failed: {exc}")
                upsert_run(path_sb, run)
                with contextlib.suppress(Exception):
                    upload_manifest(path_sb, s3_base_sb)
                raise
            gc.collect()

        # ── 3. Upload ─────────────────────────────────────────────────────────
        print("Uploading raw ResStock data to S3...", flush=True)
        try:
            upload(
                state=args.state,
                file_types=args.file_types,
                release=release,
                path_output_dir=args.path_output_dir,
                path_s3_dir=args.path_s3_dir,
            )
            record_step(run, "upload_raw", s3_base=s3_base_raw)
            upsert_run(path_raw, run)
            upload_manifest(path_raw, s3_base_raw)
        except Exception as exc:
            run.setdefault("warnings", []).append(f"upload_raw S3 upload failed: {exc}")
            upsert_run(path_raw, run)
            with contextlib.suppress(Exception):
                upload_manifest(path_raw, s3_base_raw)
            raise

        print("Uploading modified sb ResStock data to S3...", flush=True)
        try:
            upload(
                state=args.state,
                file_types=sb_file_types,
                release=release_sb,
                path_output_dir=args.path_output_dir,
                path_s3_dir=args.path_s3_dir,
            )
            record_step(run, "upload_sb", s3_base=s3_base_sb)
            upsert_run(path_sb, run)
            upload_manifest(path_sb, s3_base_sb)
        except Exception as exc:
            run.setdefault("warnings", []).append(f"upload_sb S3 upload failed: {exc}")
            upsert_run(path_sb, run)
            with contextlib.suppress(Exception):
                upload_manifest(path_sb, s3_base_sb)
            raise

        print("Validating S3 uploads...", flush=True)
        validate_s3_objects(
            label="upload raw (step 3)",
            state=args.state,
            upgrade_ids=args.upgrade_ids,
            file_types=args.file_types,
            s3_base=s3_base_raw,
            local_base=path_raw,
        )
        validate_s3_objects(
            label="upload sb (step 3)",
            state=args.state,
            upgrade_ids=args.upgrade_ids,
            file_types=sb_file_types,
            s3_base=s3_base_sb,
            local_base=path_sb,
        )

        # ── 4. Real-world checks (advisory) ───────────────────────────────────
        # Compares the upgrade-00 stock just written to EBS against EIA-861,
        # EIA-176, and ACS PUMS. Runs after upload, so it can only warn; the
        # results reach S3 with the manifest upload below.
        real_world_warnings: list[str] = []
        if args.real_world_checks:
            print("Running real-world checks...", flush=True)
            real_world = run_post_pipeline_checks(
                states=args.state,
                upgrade_ids=args.upgrade_ids,
                sample=args.sample,
                release=release,
                path_raw=path_raw,
                path_sb=path_sb,
                eia_year=args.real_world_eia_year,
                path_s3_eia861_dir=args.path_s3_eia861_dir,
                path_s3_pums_dir=args.path_s3_pums_dir,
                pums_survey=args.pums_survey,
                pums_year=args.pums_year,
                approx_upgrades=_APPROX_UPGRADES,
            )
            real_world_warnings = real_world.warnings
            record_step(run, "real_world_checks", **real_world.manifest_details())
            if real_world_warnings:
                run.setdefault("warnings", []).extend(real_world_warnings)

        # ── Done ──────────────────────────────────────────────────────────────
        # Finalize the run record before uploading manifests to S3 so the S3
        # copy reflects the completed status, not in_progress.
        finish_run(run)
        upsert_run(path_raw, run)
        upsert_run(path_sb, run)
        upload_manifest(path_raw, s3_base_raw)
        upload_manifest(path_sb, s3_base_sb)
        if real_world_warnings:
            print(
                f"\n{len(real_world_warnings)} real-world check warning(s):",
                flush=True,
            )
            for msg in real_world_warnings:
                print(f"WARNING {msg}", flush=True)
        notify_completed(run, real_world_warnings)
        print("Pipeline complete.", flush=True)

    except Exception as e:
        error_msg = str(e)
        print(f"ERROR: {error_msg}", flush=True)
        fail_run(run, error_msg)
        # Best-effort: record the failure in both manifests (creating directories
        # if needed so pre-flight failures are captured before bsf/clone run).
        for path in (path_raw, path_sb):
            with contextlib.suppress(Exception):
                upsert_run(path, run)
        notify_failed(run)
        sys.exit(1)


if __name__ == "__main__":
    main()
