"""Write electric tariff map CSVs for all runs in a scenario YAML.

Pre-step: run this before run_scenario to generate the tariff_maps/electric CSVs
that each run references via ``path_tariff_maps_electric``.

For each run the script:
1. Loads bldg_ids for the utility from ``path_utility_assignment`` (Polars, no cairo).
2. Loads ``postprocess_group.has_hp`` from ``path_resstock_metadata``, filtered to
   those bldg_ids.
3. Calls ``generate_tariff_map_from_scenario_keys`` with the run's
   ``path_tariffs_electric`` dict to assign a tariff_key per building.
4. Writes the result CSV to ``config_dir / run["path_tariff_maps_electric"]``.

A run whose ``utility`` is in a state's ``excluded_electric_utilities`` list
(``data/resstock/state_configs.yaml``) is an error: those utilities are not
modeled and get no tariff map.

Usage::

    uv run python utils/data_prep/tariffs/mappers/write_tariff_maps_from_scenario.py \\
        --scenario-config rate_design/hp_rates/ri/config/scenarios/scenarios_rie.yaml
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

import polars as pl
import yaml

from data.resstock.utils import get_excluded_electric_utilities
from utils.data_prep.tariffs.mappers.electric_tariff_mapper import generate_tariff_map_from_scenario_keys
from utils.file_io import get_aws_storage_options

_S3_OPTS = get_aws_storage_options()

# Electric utilities we do not model: no tariffs, so no tariff map. Canonical
# per-state lists live in data/resstock/state_configs.yaml under
# excluded_electric_utilities; this is the cross-state union.
EXCLUDED_ELECTRIC_UTILITIES = get_excluded_electric_utilities()


def _to_uri(path: str) -> tuple[str, dict[str, str] | None]:
    """Normalize path to a URI and return matching storage options.

    Handles both ``s3://`` URIs and the ``/data.sb/`` local-mount convention
    (translated to ``s3://data.sb/`` for Polars).
    """
    if path.startswith("s3://"):
        return path, _S3_OPTS
    if path.startswith("/data.sb/"):
        return "s3://" + path.lstrip("/"), _S3_OPTS
    return path, None


def _scan(path: str) -> pl.LazyFrame:
    uri, opts = _to_uri(path)
    return pl.scan_parquet(uri, storage_options=opts) if opts else pl.scan_parquet(uri)


def _process_run(
    run_id: int | str,
    run: dict[str, Any],
    config_dir: Path,
    path_config: Path,
    scenario_subclass_config: dict[str, Any] | None = None,
) -> None:
    missing = [
        k
        for k in (
            "path_tariffs_electric",
            "path_tariff_maps_electric",
            "utility",
            "path_utility_assignment",
            "path_resstock_metadata",
        )
        if k not in run
    ]
    if missing:
        raise KeyError(f"Run {run_id}: missing required keys {missing}")

    path_tariffs_electric: dict[str, str] = run["path_tariffs_electric"]
    if not isinstance(path_tariffs_electric, dict):
        raise TypeError(
            f"Run {run_id}: path_tariffs_electric must be a dict; got {type(path_tariffs_electric).__name__}"
        )

    # subclass_config: run-level overrides scenario-level
    subclass_config: dict[str, Any] | None = run.get("subclass_config", scenario_subclass_config)

    utility: str = run["utility"]
    if utility in EXCLUDED_ELECTRIC_UTILITIES:
        raise ValueError(
            f"Run {run_id}: utility '{utility}' is in excluded_electric_utilities "
            "(data/resstock/state_configs.yaml), so it gets no electric tariff map. "
            "Remove it from that list once it has tariffs."
        )

    def _resolve(val: str) -> str:
        """Return val unchanged if S3 URI or /data.sb/ mount path, else resolve relative to config_dir."""
        if val.startswith("s3://") or val.startswith("/data.sb/"):
            return val
        p = Path(val)
        return str(p if p.is_absolute() else config_dir / p)

    path_ua = _resolve(run["path_utility_assignment"])
    path_meta = _resolve(run["path_resstock_metadata"])

    # Determine which postprocess_group column to select from metadata.
    # For single-key {"all"} runs no subclass_config is needed; fall back to
    # has_hp as a safe default so we don't break non-subclass runs.
    tariff_keys = set(path_tariffs_electric.keys())
    if tariff_keys == {"all"}:
        meta_col = "postprocess_group.has_hp"
    elif subclass_config is not None:
        meta_col = f"postprocess_group.{subclass_config['group_col']}"
    else:
        raise ValueError(
            f"Run {run_id}: subclass_config is required when path_tariffs_electric "
            f"has more than one key (got keys {sorted(tariff_keys)}). "
            "Add a subclass_config block to the run or at the scenario top level."
        )

    # bldg_ids for this utility
    bldg_ids = _scan(path_ua).filter(pl.col("sb.electric_utility") == utility).select("bldg_id")

    # metadata filtered to utility buildings — only pull the columns we need
    bldg_data = _scan(path_meta).select("bldg_id", meta_col).join(bldg_ids, on="bldg_id").collect()

    if bldg_data.is_empty():
        raise ValueError(f"Run {run_id}: no buildings found for utility '{utility}' in {path_ua}")

    result = generate_tariff_map_from_scenario_keys(path_tariffs_electric, bldg_data, subclass_config)

    out_path = path_config / run["path_tariff_maps_electric"]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    result.write_csv(out_path)
    print(f"  run {run_id}: wrote {out_path} ({len(result)} rows)")


def main(scenario_config: Path) -> None:
    config_dir = scenario_config.resolve().parent
    # Walk up until we find the config/ directory (the one that contains tariff_maps/).
    # This works for both scenarios/ and nested subdirs like scenarios/fair_default/.
    path_config = config_dir.parent
    while not (path_config / "tariff_maps").is_dir() and path_config != path_config.parent:
        path_config = path_config.parent

    with scenario_config.open(encoding="utf-8") as fh:
        scenario = yaml.safe_load(fh)

    # Top-level subclass_config applies to all runs unless overridden per-run.
    scenario_subclass_config: dict[str, Any] | None = scenario.get("subclass_config")

    runs: dict[int | str, dict[str, Any]] = scenario.get("runs", {})
    if not runs:
        print(f"No runs found in {scenario_config}", file=sys.stderr)
        sys.exit(1)

    print(f"Writing tariff maps for {len(runs)} run(s) in {scenario_config}")
    errors: list[tuple[int | str, Exception]] = []
    for run_id, run in runs.items():
        try:
            _process_run(run_id, run, config_dir, path_config, scenario_subclass_config)
        except Exception as exc:
            print(f"  run {run_id}: ERROR — {exc}", file=sys.stderr)
            errors.append((run_id, exc))

    if errors:
        print(f"\n{len(errors)} run(s) failed.", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Write electric tariff map CSVs for all runs in a scenario YAML.")
    parser.add_argument(
        "--scenario-config",
        required=True,
        help="Path to scenario YAML (e.g. config/scenarios/scenarios_rie.yaml)",
    )
    args = parser.parse_args()
    main(Path(args.scenario_config))
