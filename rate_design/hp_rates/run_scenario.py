"""Entrypoint for running heat pump rate scenarios - Residential (non-LMI)."""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import json
import logging
import os
import random
import sys
import time
from collections.abc import Generator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import dask
import pandas as pd
import polars as pl
import yaml
from cairo.rates_tool.loads import (
    return_buildingstock,
)
from cairo.rates_tool.systemsimulator import (
    MeetRevenueSufficiencySystemWide,
    _initialize_tariffs,
    _return_export_compensation_rate,
    _return_revenue_requirement_target,
)

from utils import get_aws_region
from utils.cairo import (
    _fetch_prototype_ids_by_electric_util,
    _load_supply_marginal_costs,
    add_bulk_tx_and_dist_and_sub_tx_marginal_cost,
    assert_aligned_time_index,
    build_bldg_id_to_load_filepath,
)
from utils.data_prep.marginal_costs.mc_manifest import (
    describe_mc_file,
    repo_git_state,
)
from utils.demand_flex import apply_demand_flex
from utils.mid.patches import (
    BillingKwhTables,
    _return_loads_combined,
    prepare_billing_kwh,
    write_billing_kwh,
)
from utils.pre.generate_precalc_mapping import generate_default_precalc_mapping
from utils.scenario_config import (
    RevenueRequirementConfig,
    _parse_bool,
    _parse_float,
    _parse_int,
    _parse_path_tariffs,
    _parse_path_tariffs_gas,
    _parse_utility_revenue_requirement,
    _resolve_path,
    _resolve_path_or_uri,
    get_residential_customer_count_from_utility_stats,
)
from utils.types import ElectricUtility
from utils.utility_codes import standard_tz

log = logging.getLogger("rates_analysis").getChild("run_scenario")


def _storage_options() -> dict[str, str]:
    return {"aws_region": get_aws_region()}


# Resolve paths relative to this script so the scenario can be run from any CWD.
# Config lives under rate_design/hp_rates/{state}/config/.
PATH_PROJECT = Path(__file__).resolve().parent


def _state_config(state: str) -> Path:
    return PATH_PROJECT / state.lower() / "config"


def assert_output_dir_is_mounted(path_results: Path, mount_root: Path = Path("/data.sb")) -> None:
    """Fail fast if *path_results* lives under an unmounted FUSE mountpoint.

    CAIRO's postprocessing (and our own ``write_billing_kwh``) writes outputs
    with plain ``pathlib``/``open()`` calls, which have no concept of S3 — they
    only work because ``mount_root`` is normally an s3fs FUSE mount that makes
    the bucket look like a local filesystem. If that mount isn't actually
    active, those writes silently succeed against local disk instead of S3,
    which is exactly what happened on 2026-07-22/23 (see the incident writeup
    in the mount-fix plan): a run wrote ~745MB to local disk with no error,
    and it took a manual S3 diff to notice the outputs never landed in the
    bucket. Raise loudly here instead so a broken mount fails the run
    immediately rather than silently.

    No-op when *path_results* doesn't fall under *mount_root* at all (e.g. a
    local scratch output dir passed via ``--output-dir``).
    """
    resolved = path_results.resolve()
    resolved_mount_root = mount_root.resolve()
    try:
        resolved.relative_to(resolved_mount_root)
    except ValueError:
        return
    if not mount_root.is_mount():
        raise RuntimeError(
            f"{mount_root} is not mounted, but the run's output dir is "
            f"{resolved}. Writes would silently land on local disk instead "
            f"of S3. Fix: `sudo mount {mount_root}` (if that fails with "
            "'not empty', clear local contents under it first)."
        )


@contextlib.contextmanager
def _timed(label: str) -> Generator[None, None, None]:
    t0 = time.perf_counter()
    yield
    log.info("TIMING %s: %.1fs", label, time.perf_counter() - t0)


def _scenario_config_from_utility(state: str, utility: str) -> Path:
    return _state_config(state) / "scenarios" / f"scenarios_{utility}.yaml"


@dataclass(slots=True)
class ScenarioSettings:
    """All inputs needed to run one scenario."""

    run_name: str
    run_type: str
    state: str
    utility: str
    path_results: Path
    path_resstock_metadata: Path
    path_resstock_loads: Path
    path_utility_assignment: str | Path
    path_dist_and_sub_tx_mc: str | Path
    path_tariff_maps_electric: Path
    path_tariff_maps_gas: Path
    path_tariffs_electric: dict[str, Path]
    path_tariffs_gas: dict[str, Path]
    rr_total: float
    subclass_rr: dict[str, float] | None
    run_includes_subclasses: bool
    residual_allocation_delivery: str | None
    residual_allocation_supply: str | None
    path_electric_utility_stats: str | Path
    path_supply_energy_mc: str | Path
    path_supply_capacity_mc: str | Path
    year_run: int
    year_dollar_conversion: int
    process_workers: int
    path_bulk_tx_mc: str | Path | None = None
    solar_pv_compensation: str = "net_metering"
    run_includes_supply: bool = False
    sample_size: int | None = None
    elasticity: float | dict[str, float] = 0.0
    # Real (non-zero) supply MC paths used exclusively for Phase 1.75 TOU
    # cost-causation recalibration.  Supplied as CLI args from the Justfile so
    # delivery-only runs (whose path_supply_energy/capacity_mc point to zeros)
    # still share the same TOU windows as supply runs.
    path_tou_supply_energy_mc: str | Path | None = None
    path_tou_supply_capacity_mc: str | Path | None = None
    path_supply_ancillary_mc: str | Path | None = None
    customer_count_override: float | None = None
    kwh_scale_factor: float | None = None
    subclass_config: dict[str, Any] | None = None


def apply_prototype_sample(
    prototype_ids: list[int],
    sample_size: int | None,
    *,
    rng: random.Random | None = None,
) -> list[int]:
    """Optionally take a uniform random sample of prototype IDs.

    When sample_size is None, returns prototype_ids unchanged.
    When sample_size is set, returns a random sample of that size without replacement.
    Raises ValueError if sample_size is not positive or exceeds the number of prototype IDs.
    """
    if sample_size is None:
        return prototype_ids
    if sample_size <= 0:
        raise ValueError(f"sample_size must be positive, got {sample_size}")
    if sample_size > len(prototype_ids):
        raise ValueError(f"sample_size {sample_size} exceeds number of prototype IDs ({len(prototype_ids)})")
    gen = rng if rng is not None else random
    return gen.sample(prototype_ids, sample_size)


def _require_mapping(value: Any, field_name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"Expected mapping for `{field_name}`")
    return value


def _require_value(run: dict[str, Any], field_name: str) -> Any:
    value = run.get(field_name)
    if value is None:
        raise ValueError(f"Missing required field `{field_name}` in run config")
    return value


def _load_run_from_yaml(scenario_config: Path, run_num: str | int) -> dict[str, Any]:
    with scenario_config.open(encoding="utf-8") as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict):
        raise ValueError(f"Invalid YAML format in {scenario_config}: expected top-level map")
    runs = cast(
        dict[str | int, Any],
        _require_mapping(data.get("runs"), "runs"),
    )
    run = runs.get(run_num)
    if run is None and isinstance(run_num, str) and run_num.isdigit():
        run = runs.get(int(run_num))
    if run is None:
        raise ValueError(f"Run {run_num} not found in {scenario_config}")
    run_dict = dict(_require_mapping(run, f"runs[{run_num}]"))
    scenario_subclass_config = data.get("subclass_config")
    if (
        "subclass_config" not in run_dict
        and run_dict.get("run_includes_subclasses")
        and scenario_subclass_config is not None
    ):
        run_dict["subclass_config"] = _require_mapping(
            scenario_subclass_config,
            "subclass_config",
        )
    return run_dict


def _resolve_output_dir(
    run: dict[str, Any],
    run_num: str | int,
    output_dir_override: Path | None,
) -> Path:
    """Determine the CAIRO output root directory.

    When *output_dir_override* is provided (CLI ``--output-dir``), it wins.
    Otherwise ``path_outputs`` from the YAML run dict is required:
    CAIRO creates ``{output_dir}/{timestamp}_{run_name}/``, so we pass
    ``parent(path_outputs)`` as the output root.
    """
    if output_dir_override is not None:
        return output_dir_override
    path_outputs_raw = run.get("path_outputs")
    if not path_outputs_raw:
        raise ValueError(
            f"runs[{run_num}] is missing required key 'path_outputs' and no --output-dir was provided on the CLI."
        )
    return Path(str(path_outputs_raw)).parent


def _build_settings_from_yaml_run(
    run: dict[str, Any],
    run_num: str | int,
    state: str,
    output_dir_override: Path | None,
    run_name_override: str | None,
) -> ScenarioSettings:
    """Build runtime settings from repo YAML scenario config."""
    state = state.upper()
    path_config = _state_config(state)
    utility = str(_require_value(run, "utility")).lower()
    mode = str(run.get("run_type", "precalc"))
    year_run = _parse_int(_require_value(run, "year_run"), "year_run")
    year_dollar_conversion = _parse_int(
        _require_value(run, "year_dollar_conversion"),
        "year_dollar_conversion",
    )
    process_workers = _parse_int(_require_value(run, "process_workers"), "process_workers")
    path_electric_utility_stats = _resolve_path_or_uri(
        str(_require_value(run, "path_electric_utility_stats")),
        path_config,
    )
    solar_pv_compensation = str(_require_value(run, "solar_pv_compensation"))

    path_tariff_maps_electric = _resolve_path(
        str(_require_value(run, "path_tariff_maps_electric")),
        path_config,
    )
    raw_path_tariffs_electric = _require_value(run, "path_tariffs_electric")
    path_tariffs_electric = _parse_path_tariffs(
        raw_path_tariffs_electric,
        path_tariff_maps_electric,
        path_config,
        "electric",
    )
    run_includes_supply = _parse_bool(
        _require_value(run, "run_includes_supply"),
        "run_includes_supply",
    )
    run_includes_subclasses = _parse_bool(
        _require_value(run, "run_includes_subclasses"),
        "run_includes_subclasses",
    )
    residual_allocation_delivery: str | None = run.get("residual_allocation_delivery")
    residual_allocation_supply: str | None = run.get("residual_allocation_supply")
    rr_config: RevenueRequirementConfig = _parse_utility_revenue_requirement(
        _require_value(run, "utility_revenue_requirement"),
        path_config,
        raw_path_tariffs_electric,
        add_supply=run_includes_supply,
        run_includes_subclasses=run_includes_subclasses,
        residual_allocation_delivery=residual_allocation_delivery,
        residual_allocation_supply=residual_allocation_supply,
    )
    if residual_allocation_delivery:
        log.info(
            "Residual allocation: delivery=%s, supply=%s",
            residual_allocation_delivery,
            residual_allocation_supply,
        )
    path_tariff_maps_gas = _resolve_path(
        str(_require_value(run, "path_tariff_maps_gas")),
        path_config,
    )
    path_tariffs_gas = _parse_path_tariffs_gas(
        _require_value(run, "path_tariffs_gas"),
        path_tariff_maps_gas,
        path_config,
    )
    elasticity_raw = run.get("elasticity", 0.0)
    if isinstance(elasticity_raw, dict):
        elasticity: float | dict[str, float] = {
            str(k): _parse_float(v, f"elasticity.{k}") for k, v in elasticity_raw.items()
        }
    else:
        elasticity = _parse_float(elasticity_raw, "elasticity")
    sample_size = _parse_int(run["sample_size"], "sample_size") if "sample_size" in run else None
    path_bulk_tx_mc: str | Path | None = None
    bulk_tx_raw = run.get("path_bulk_tx_mc")
    if bulk_tx_raw and str(bulk_tx_raw).strip():
        path_bulk_tx_mc = _resolve_path_or_uri(str(bulk_tx_raw).strip(), path_config)
    path_supply_ancillary_mc: str | Path | None = None
    ancillary_raw = run.get("path_supply_ancillary_mc")
    if ancillary_raw and str(ancillary_raw).strip():
        path_supply_ancillary_mc = _resolve_path_or_uri(str(ancillary_raw).strip(), path_config)
    subclass_config: dict[str, Any] | None = run.get("subclass_config")
    output_dir = _resolve_output_dir(run, run_num, output_dir_override)
    run_name = run_name_override or run.get("run_name") or f"run_{run_num}"
    return ScenarioSettings(
        run_name=run_name,
        run_type=mode,
        state=state,
        utility=utility,
        path_results=output_dir,
        path_utility_assignment=_resolve_path_or_uri(
            str(_require_value(run, "path_utility_assignment")),
            path_config,
        ),
        path_resstock_metadata=_resolve_path(
            str(_require_value(run, "path_resstock_metadata")),
            path_config,
        ),
        path_resstock_loads=_resolve_path(
            str(_require_value(run, "path_resstock_loads")),
            path_config,
        ),
        path_supply_energy_mc=_resolve_path_or_uri(
            str(_require_value(run, "path_supply_energy_mc")),
            path_config,
        ),
        path_supply_capacity_mc=_resolve_path_or_uri(
            str(_require_value(run, "path_supply_capacity_mc")),
            path_config,
        ),
        path_dist_and_sub_tx_mc=_resolve_path_or_uri(
            str(_require_value(run, "path_dist_and_sub_tx_mc")),
            path_config,
        ),
        path_tariff_maps_electric=path_tariff_maps_electric,
        path_tariff_maps_gas=path_tariff_maps_gas,
        path_tariffs_electric=path_tariffs_electric,
        path_tariffs_gas=path_tariffs_gas,
        rr_total=rr_config.rr_total,
        subclass_rr=rr_config.subclass_rr,
        run_includes_subclasses=rr_config.run_includes_subclasses,
        residual_allocation_delivery=rr_config.residual_allocation_delivery,
        residual_allocation_supply=rr_config.residual_allocation_supply,
        path_electric_utility_stats=path_electric_utility_stats,
        year_run=year_run,
        year_dollar_conversion=year_dollar_conversion,
        process_workers=process_workers,
        solar_pv_compensation=solar_pv_compensation,
        sample_size=sample_size,
        run_includes_supply=run_includes_supply,
        elasticity=elasticity,
        path_bulk_tx_mc=path_bulk_tx_mc,
        path_supply_ancillary_mc=path_supply_ancillary_mc if run_includes_supply else None,
        customer_count_override=rr_config.customer_count_override,
        kwh_scale_factor=rr_config.kwh_scale_factor,
        subclass_config=subclass_config,
    )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=("Run heat-pump scenario using YAML config."))
    parser.add_argument(
        "--scenario-config",
        type=Path,
        default=None,
        help=("Path to YAML scenario config. Required unless --utility is provided."),
    )
    parser.add_argument(
        "--state",
        type=str,
        required=True,
        help="Two-letter state code (e.g. ri, ny). Determines config directory.",
    )
    parser.add_argument(
        "--utility",
        type=str,
        default=None,
        help=(
            "Utility code used to derive scenario config as "
            "{state}/config/scenarios/scenarios_<utility>.yaml. "
            "Required unless --scenario-config is provided."
        ),
    )
    parser.add_argument(
        "--run-num",
        required=True,
        help=(
            "Run key in the YAML `runs` mapping. Accepts a canonical name "
            "(e.g. 'md_bge_default_precalc_delivery') or a legacy integer "
            "(e.g. '1')."
        ),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help=("Output root dir passed to CAIRO. When omitted, uses parent(path_outputs) from the scenario YAML."),
    )
    parser.add_argument(
        "--run-name",
        help="Optional override for run name.",
    )
    parser.add_argument(
        "--num-workers",
        type=int,
        default=None,
        dest="num_workers",
        help=(
            "Number of Dask process workers. When provided, overrides process_workers "
            "from the scenario YAML. When omitted, uses "
            "min(process_workers, os.cpu_count())."
        ),
    )
    parser.add_argument(
        "--path-tou-supply-energy-mc",
        default=None,
        dest="path_tou_supply_energy_mc",
        help=(
            "Real (non-zero) supply energy MC path used only for Phase 1.75 TOU "
            "cost-causation recalibration during demand flex. Passed from the Justfile "
            "so delivery-only runs share the same TOU windows as supply runs."
        ),
    )
    parser.add_argument(
        "--path-tou-supply-capacity-mc",
        default=None,
        dest="path_tou_supply_capacity_mc",
        help=(
            "Real (non-zero) supply capacity MC path used only for Phase 1.75 TOU "
            "cost-causation recalibration during demand flex."
        ),
    )
    parser.add_argument(
        "--path-supply-ancillary-mc",
        default=None,
        dest="path_supply_ancillary_mc",
        help=(
            "Optional path to ancillary supply MC parquet (local or S3). "
            "When provided, ancillary_cost_enduse ($/MWh) is loaded and added as a "
            "third column 'Marginal Ancillary Costs ($/kWh)' in bulk_marginal_costs. "
            "CAIRO sums all supply MC columns automatically."
        ),
    )
    parser.add_argument(
        "--billing-kwh",
        action="store_true",
        default=False,
        dest="billing_kwh",
        help=(
            "Write per-building billing kWh tables (annual summary + hourly 8760) "
            "to the run output directory. Off by default."
        ),
    )
    parser.add_argument(
        "--no-floor-electricity-net",
        action="store_true",
        default=False,
        dest="no_floor_electricity_net",
        help=(
            "Disable the electricity_net floor. By default, negative hourly "
            "electricity_net values (PV export hours) are clipped to 0 so that "
            "electricity_net == grid_cons throughout the pipeline. Pass this flag "
            "to preserve the original (possibly negative) electricity_net."
        ),
    )
    args = parser.parse_args()
    if args.scenario_config is None and args.utility is None:
        parser.error("Provide either --scenario-config or --utility.")
    return args


def _resolve_settings(args: argparse.Namespace) -> ScenarioSettings:
    state = args.state
    scenario_config = args.scenario_config
    if scenario_config is None:
        if args.utility is None:
            raise ValueError("Provide either --scenario-config or --utility.")
        scenario_config = _scenario_config_from_utility(state, args.utility.lower())
    run = _load_run_from_yaml(scenario_config, args.run_num)
    settings = _build_settings_from_yaml_run(
        run=run,
        run_num=args.run_num,
        state=state,
        output_dir_override=args.output_dir,
        run_name_override=args.run_name,
    )
    # TOU supply MC paths come from Justfile CLI args, not from the scenario YAML,
    # so that delivery-only runs (with zero supply MCs) still use real paths for
    # Phase 1.75 cost-causation recalibration.
    if args.path_tou_supply_energy_mc:
        settings.path_tou_supply_energy_mc = args.path_tou_supply_energy_mc
    if args.path_tou_supply_capacity_mc:
        settings.path_tou_supply_capacity_mc = args.path_tou_supply_capacity_mc
    if args.path_supply_ancillary_mc and settings.run_includes_supply:
        settings.path_supply_ancillary_mc = args.path_supply_ancillary_mc
    return settings


# ---------------------------------------------------------------------------
# Main run
# ---------------------------------------------------------------------------


def _load_prototype_ids_for_run(
    path_utility_assignment: str | Path,
    utility: str,
    sample_size: int | None,
) -> list[int]:
    """Load utility assignment, fetch prototype IDs for the utility, optionally sample."""

    path_ua = path_utility_assignment
    storage_opts = _storage_options() if isinstance(path_ua, str) and path_ua.startswith("s3://") else None
    utility_assignment = pl.scan_parquet(str(path_ua), storage_options=storage_opts)
    prototype_ids = _fetch_prototype_ids_by_electric_util(cast(ElectricUtility, utility), utility_assignment)
    log.info(
        ".... Found %s bldgs for utility %s",
        len(prototype_ids),
        utility,
    )
    if sample_size is not None:
        rng = random.Random(42)
        try:
            prototype_ids = apply_prototype_sample(prototype_ids, sample_size, rng=rng)
        except ValueError as e:
            log.warning("%s; exiting.", e)
            sys.exit(1)
        log.info(
            ".... Selected a sample of %s of these for simulation (sample_size=%s)",
            len(prototype_ids),
            sample_size,
        )
    return prototype_ids


def _buildingstock_columns(settings: ScenarioSettings) -> list[str]:
    """Return the list of metadata columns to request from ``return_buildingstock``.

    Always includes the baseline columns needed by CAIRO and post-processing:
    ``applicability``, ``postprocess_group.has_hp``,
    ``postprocess_group.heating_type``, ``postprocess_group.heating_type_v2``,
    and ``in.vintage_acs``.

    When ``subclass_config`` specifies a ``group_col`` other than the defaults
    above, the corresponding ``postprocess_group.<group_col>`` column is appended
    so it is available for tariff-map generation and BAT joins.
    """
    base_cols = [
        "applicability",
        "postprocess_group.has_hp",
        "postprocess_group.heating_type",
        "postprocess_group.heating_type_v2",
        "in.vintage_acs",
    ]
    if settings.subclass_config is not None:
        group_col = settings.subclass_config.get("group_col", "")
        extra_col = f"postprocess_group.{group_col}"
        if group_col and extra_col not in base_cols:
            base_cols.append(extra_col)
    return base_cols


def _build_precalc_period_mapping(
    path_tariffs_electric: dict[str, Path],
) -> pd.DataFrame:
    """Build precalc mapping by concatenating all configured electric tariffs."""
    if not path_tariffs_electric:
        raise ValueError("path_tariffs_electric must contain at least one tariff")
    precalc_parts = [
        generate_default_precalc_mapping(tariff_path=tariff_path, tariff_key=tariff_key)
        for tariff_key, tariff_path in path_tariffs_electric.items()
    ]
    return pd.concat(precalc_parts, ignore_index=True)


def _write_scenario_settings(run_output_dir: Path, settings: ScenarioSettings) -> None:
    """Serialize the resolved ScenarioSettings to the run output directory.

    Writes ``scenario_settings.json`` so downstream tools (e.g.
    ``build_master_bills``) can discover which tariff map and tariffs were used
    without needing to re-parse the scenario YAML.
    """

    def _serialize(obj: object) -> object:
        if isinstance(obj, Path):
            return str(obj)
        raise TypeError(f"Cannot serialize {type(obj)}")

    payload = dataclasses.asdict(settings)
    out_path = run_output_dir / "scenario_settings.json"
    with out_path.open("w") as f:
        json.dump(payload, f, indent=2, default=_serialize)
    log.info(".... Saved scenario settings: %s", out_path)


def _describe_marginal_costs(settings: ScenarioSettings) -> dict[str, Any]:
    """The run's own git state, and what it read from every MC file.

    Each MC record is ``describe_mc_file``: the sha256 of the bytes read, the
    full manifest entry with that sha256 (generator commit, tag, command), and
    whether the generator commit is in this run's history. Hashed before the
    files are loaded, so the record matches what the run read. A file that
    cannot be described is recorded with its error rather than failing the run.
    """
    paths = {
        "dist_and_sub_tx": settings.path_dist_and_sub_tx_mc,
        "bulk_tx": settings.path_bulk_tx_mc,
        "supply_energy": settings.path_supply_energy_mc,
        "supply_capacity": settings.path_supply_capacity_mc,
        "supply_ancillary": settings.path_supply_ancillary_mc,
        "tou_supply_energy": settings.path_tou_supply_energy_mc,
        "tou_supply_capacity": settings.path_tou_supply_capacity_mc,
    }
    described: dict[str, Any] = {}
    for name, path in paths.items():
        if path is None:
            continue
        try:
            described[name] = describe_mc_file(str(path))
        except Exception as exc:
            log.warning("Could not describe MC %s (%s): %s", name, path, exc)
            described[name] = {"path": str(path), "error": str(exc)}
            continue
        if described[name].get("generator_commit_in_run_history") is False:
            log.warning(
                "MC %s (%s) was generated by commit %s, which is not in this run's history",
                name,
                path,
                str(described[name].get("git_commit"))[:12],
            )
    try:
        run_git = repo_git_state()
    except Exception as exc:
        run_git = {"error": str(exc)}
    return {"run_git": run_git, "marginal_costs": described}


def _write_marginal_costs_used(run_output_dir: Path, marginal_costs_used: dict[str, Any]) -> None:
    out_path = run_output_dir / "marginal_costs_used.json"
    with out_path.open("w") as f:
        json.dump(marginal_costs_used, f, indent=2, default=str)
    log.info(".... Saved marginal cost provenance: %s", out_path)


def run(
    settings: ScenarioSettings,
    num_workers: int | None = None,
    *,
    billing_kwh: bool = False,
    floor_electricity_net: bool = True,
) -> Path | None:
    log.info(
        ".... Beginning %s residential (non-LMI) rate scenario simulation: %s",
        settings.state,
        settings.run_name,
    )

    assert_output_dir_is_mounted(settings.path_results)

    _effective_workers = num_workers if num_workers is not None else min(settings.process_workers, os.cpu_count() or 1)
    dask.config.set(scheduler="processes", num_workers=_effective_workers)
    log.info(
        "TIMING workers: %d (yaml=%d, cpu_count=%d)",
        _effective_workers,
        settings.process_workers,
        os.cpu_count() or 1,
    )

    # Phase 1 ---------------------------------------------------------------
    with _timed("_load_prototype_ids_for_run"):
        prototype_ids = _load_prototype_ids_for_run(
            settings.path_utility_assignment,
            settings.utility,
            settings.sample_size,
        )

    with _timed("_initialize_tariffs"):
        tariffs_params, tariff_map_df = _initialize_tariffs(
            tariff_map=settings.path_tariff_maps_electric,
            building_stock_sample=prototype_ids,
            tariff_paths=settings.path_tariffs_electric,
        )

    with _timed("_build_precalc_period_mapping"):
        precalc_mapping = _build_precalc_period_mapping(settings.path_tariffs_electric)

    with _timed("return_buildingstock"):
        if settings.customer_count_override is not None:
            customer_count = settings.customer_count_override
            log.info(
                "Using customer_count_override from RR YAML: %.2f",
                customer_count,
            )
        else:
            customer_count = get_residential_customer_count_from_utility_stats(
                settings.path_electric_utility_stats,
                settings.utility,
                storage_options=_storage_options(),
            )
        customer_metadata = return_buildingstock(
            load_scenario=settings.path_resstock_metadata,
            building_stock_sample=prototype_ids,
            customer_count=customer_count,
            columns=_buildingstock_columns(settings),
        )

    with _timed("build_bldg_id_to_load_filepath"):
        bldg_id_to_load_filepath = build_bldg_id_to_load_filepath(
            path_resstock_loads=settings.path_resstock_loads,
            building_ids=prototype_ids,
        )

    # Every series in the run (loads and MCs) is on the utility's local standard
    # time ("EST" for Eastern utilities). TOU periods are looked up separately.
    run_tz = standard_tz(settings.utility, settings.state)

    with _timed("_return_loads_combined"):
        raw_load_elec, raw_load_gas = _return_loads_combined(
            target_year=settings.year_run,
            building_ids=prototype_ids,
            load_filepath_key=bldg_id_to_load_filepath,
            force_tz=run_tz,
        )

    if settings.kwh_scale_factor is not None:
        log.info(
            "Applying kwh_scale_factor=%.6f to electric loads",
            settings.kwh_scale_factor,
        )
        raw_load_elec = raw_load_elec * settings.kwh_scale_factor

    if floor_electricity_net and "electricity_net" in raw_load_elec.columns:
        neg_mask = raw_load_elec["electricity_net"] < 0
        neg_count = int(neg_mask.sum())
        if neg_count > 0:
            log.info(
                "Flooring %d negative electricity_net hours to 0 "
                "(electricity_net == grid_cons for all downstream calculations)",
                neg_count,
            )
            raw_load_elec["electricity_net"] = raw_load_elec["electricity_net"].clip(lower=0.0)

    # Phase 2 ---------------------------------------------------------------
    # ------------------------------------------------------------------
    # Load marginal costs (needed before demand-flex and revenue calc)
    # ------------------------------------------------------------------
    # Architecture:
    # - Supply MCs: Energy + Capacity (bulk supply, from Cambium or NYISO)
    # - Delivery MCs: Bulk Tx + Dist+Sub-Tx (delivery charges)
    # All MCs are index-aligned to a common 8760-hour DatetimeIndex upon loading.
    # For delivery-only runs (add_supply_revenue_requirement=false), supply MCs
    # are set to zero but still loaded to provide the alignment target index.
    #
    # MC prices are exogenous; load shifting changes total MC dollars, not prices.

    with _timed("describe_marginal_costs"):
        marginal_costs_used = _describe_marginal_costs(settings)

    # Load supply MCs: Energy + Capacity (bulk supply).
    # Both paths are required (enforced by ScenarioSettings dataclass).
    # _load_supply_marginal_costs detects Cambium paths internally and routes
    # to the appropriate loader (e.g. RI uses a Cambium file for both).
    bulk_marginal_costs = _load_supply_marginal_costs(
        settings.path_supply_energy_mc,
        settings.path_supply_capacity_mc,
        settings.year_run,
        ancillary_path=settings.path_supply_ancillary_mc,
        tz=run_tz,
    )

    # Load and combine delivery MCs: Bulk Tx + Dist+Sub-Tx
    # Align to supply MC index to ensure all MCs share the same DatetimeIndex
    dist_and_sub_tx_marginal_costs = add_bulk_tx_and_dist_and_sub_tx_marginal_cost(
        path_dist_and_sub_tx_mc=settings.path_dist_and_sub_tx_mc,
        path_bulk_tx_mc=settings.path_bulk_tx_mc,
        target_index=pd.DatetimeIndex(bulk_marginal_costs.index),
    )

    # Preflight: CAIRO joins loads and MCs by index, so they must share one time
    # zone and the same 8760 hours. Fail loudly rather than misalign silently.
    assert_aligned_time_index(
        raw_load_elec.index,
        {
            "bulk_marginal_costs": bulk_marginal_costs,
            "dist_and_sub_tx_marginal_costs": dist_and_sub_tx_marginal_costs,
        },
    )
    sell_rate = _return_export_compensation_rate(
        year_run=settings.year_run,
        solar_pv_compensation=settings.solar_pv_compensation,
        solar_pv_export_import_ratio=1.0,
        tariff_dict=tariffs_params,
    )

    # FIND TOTAL RESIDUAL AND HOURLY MC's
    # Decomposes the revenue requirement into total marginal costs and residual.
    # RR = total_MC + residual, where total_MC = sum of hourly (MC_price × load)
    # and residual = RR − total_MC (embedded infrastructure costs).
    #
    # The revenue requirement (settings.rr_total) is pre-topped-up: it already
    # includes supply costs when run_includes_supply=True (via supply charges
    # computed externally by compute_rr / compute_subclass_rr).  We do NOT pass
    # delivery_only_rev_req_passed to CAIRO because there is nothing to top up
    # at runtime — the YAML value is the final target.
    #
    # Similarly, subclass RRs (settings.subclass_rr) are pre-topped-up: for
    # supply runs, per-subclass supply costs are derived from run 2 BAT data
    # (via compute_subclass_rr --run-dir-supply), not from raw Cambium prices.

    if isinstance(settings.elasticity, dict):
        demand_flex_enabled = any(v != 0.0 for v in settings.elasticity.values())
    else:
        demand_flex_enabled = settings.elasticity != 0.0

    if demand_flex_enabled:
        flex = apply_demand_flex(
            elasticity=settings.elasticity,
            run_type=settings.run_type,
            year_run=settings.year_run,
            path_tariffs_electric=settings.path_tariffs_electric,
            tou_derivation_dir=_state_config(settings.state) / "tou_derivation",
            raw_load_elec=raw_load_elec,
            customer_metadata=customer_metadata,
            tariff_map_df=tariff_map_df,
            precalc_mapping=precalc_mapping,
            rr_total=settings.rr_total,
            bulk_marginal_costs=bulk_marginal_costs,
            dist_and_sub_tx_marginal_costs=dist_and_sub_tx_marginal_costs,
            path_tou_supply_energy_mc=settings.path_tou_supply_energy_mc,
            path_tou_supply_capacity_mc=settings.path_tou_supply_capacity_mc,
            run_includes_subclasses=settings.run_includes_subclasses,
        )

        revenue_requirement: float | dict[str, float] | None = flex.revenue_requirement_raw
        marginal_system_prices = flex.marginal_system_prices
        _marginal_system_costs = flex.marginal_system_costs
        costs_by_type = flex.costs_by_type

        effective_load_elec = flex.effective_load_elec
        elasticity_tracker = flex.elasticity_tracker
        precalc_mapping = flex.precalc_mapping
        del raw_load_elec
        if settings.run_includes_subclasses and settings.subclass_rr is not None:
            # Per-subclass frozen-residual approach:
            #   new_RR_k = subclass_RR_k + (MC_shifted_k - MC_orig_k)
            # TOU subclasses absorb their own MC delta; non-TOU subclasses are
            # unchanged (calibrated identically to the no-flex run).
            revenue_requirement = {
                k: v + flex.mc_delta_by_tou_tariff.get(k, 0.0) for k, v in settings.subclass_rr.items()
            }
            log.info(
                "Subclass RR (demand-flex, per-subclass frozen residual): %s",
                {k: f"${v:,.0f}" for k, v in revenue_requirement.items()},
            )
    else:
        (
            revenue_requirement,
            marginal_system_prices,
            _marginal_system_costs,
            costs_by_type,
        ) = _return_revenue_requirement_target(
            building_load=raw_load_elec,
            sample_weight=customer_metadata[["bldg_id", "weight"]],
            revenue_requirement_target=settings.rr_total,
            residual_cost=None,
            residual_cost_frac=None,
            bulk_marginal_costs=bulk_marginal_costs,
            distribution_marginal_costs=dist_and_sub_tx_marginal_costs,
            low_income_strategy=None,
        )
        effective_load_elec = raw_load_elec
        elasticity_tracker = pd.DataFrame()
        if settings.run_includes_subclasses:
            revenue_requirement = settings.subclass_rr

    # Phase 3 ---------------------------------------------------------------
    # Precalc calibrates rates against shifted loads so the resulting
    # tariff recovers the (lower) RR from the demand-flex load profile.
    with _timed("bs.simulate"):
        bs = MeetRevenueSufficiencySystemWide(
            run_type=settings.run_type,
            year_run=settings.year_run,
            year_dollar_conversion=settings.year_dollar_conversion,
            process_workers=settings.process_workers,
            building_stock_sample=prototype_ids,
            run_name=settings.run_name,
            output_dir=settings.path_results,
        )
        bs.simulate(
            revenue_requirement=revenue_requirement,
            tariffs_params=tariffs_params,
            tariff_map=tariff_map_df,
            precalc_period_mapping=precalc_mapping,
            customer_metadata=customer_metadata,
            customer_electricity_load=effective_load_elec,
            customer_gas_load=raw_load_gas,
            gas_tariff_map=settings.path_tariff_maps_gas,
            gas_tariff_str_loc=settings.path_tariffs_gas,
            load_cols="total_fuel_electricity",
            marginal_system_prices=marginal_system_prices,
            costs_by_type=costs_by_type,
            solar_pv_compensation=None,
            sell_rate=sell_rate,
            low_income_strategy=None,
            low_income_participation_target=None,
            low_income_bill_assistance_program=None,
        )

    save_file_loc = getattr(bs, "save_file_loc", None)
    if save_file_loc is not None:
        run_output_dir = Path(save_file_loc)
        dist_and_sub_tx_mc_path = run_output_dir / "delivery_all_marginal_costs.csv"
        dist_and_sub_tx_marginal_costs.to_csv(dist_and_sub_tx_mc_path, index=True)
        log.info(".... Saved dist+sub-tx marginal costs: %s", dist_and_sub_tx_mc_path)
        if demand_flex_enabled:
            tracker_path = run_output_dir / "demand_flex_elasticity_tracker.csv"
            elasticity_tracker.to_csv(tracker_path, index=True)
            log.info(".... Saved demand-flex elasticity tracker: %s", tracker_path)
        _write_scenario_settings(run_output_dir, settings)
        _write_marginal_costs_used(run_output_dir, marginal_costs_used)
        billing_kwh_tables: BillingKwhTables | None = None
        if billing_kwh:
            billing_kwh_tables = prepare_billing_kwh(
                effective_load_elec,
                demand_flex_applied=demand_flex_enabled,
                target_year=settings.year_run,
            )
        write_billing_kwh(run_output_dir, billing_kwh_tables)

    log.info(
        ".... Completed %s residential (non-LMI) rate scenario simulation",
        settings.state,
    )

    if save_file_loc is not None:
        return Path(save_file_loc)
    return None


def _write_run_index(settings: ScenarioSettings, output_dir: Path) -> None:
    """Write a run index file so the pipeline can discover the output dir."""
    index_path = settings.path_results / ".runs" / f"{settings.run_name}.path"
    index_path.parent.mkdir(parents=True, exist_ok=True)
    index_path.write_text(str(output_dir))
    log.info(".... Wrote run index: %s", index_path)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )
    args = _parse_args()
    settings = _resolve_settings(args)
    output_dir = run(
        settings,
        num_workers=args.num_workers,
        billing_kwh=args.billing_kwh,
        floor_electricity_net=not args.no_floor_electricity_net,
    )
    if output_dir is not None:
        _write_run_index(settings, output_dir)


if __name__ == "__main__":
    main()
