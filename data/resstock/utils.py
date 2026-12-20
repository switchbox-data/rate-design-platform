"""General-purpose helpers for the ResStock data pipeline."""

from __future__ import annotations

import argparse
import re
import subprocess
from pathlib import Path

import polars as pl
import yaml

from data.resstock.constants import STATE_CONFIGS_PATH

_AMY_YEAR = re.compile(r"amy(\d{4})", re.IGNORECASE)


def eia_year_for_resstock_release(release: str) -> int:
    """Return the AMY weather year embedded in a ResStock release name.

    EIA-861 and EIA-176 benchmarks should come from the same year as the
    weather the release was simulated on (e.g. 2018 for ``res_2024_amy2018_2``).
    """
    match = _AMY_YEAR.search(release)
    if match is None:
        raise ValueError(
            f"Cannot infer the EIA year from ResStock release {release!r}. "
            "Expected a name containing amyYYYY, such as res_2024_amy2018_2_sb. "
            "Pass --eia-year."
        )
    return int(match.group(1))


def load_state_configs(path: Path | None = None) -> dict[str, dict]:
    """Load per-state configuration from ``state_configs.yaml``.

    Returns a dict keyed by 2-letter state code (e.g. ``"NY"``, ``"RI"``).
    Each value is a dict of state-specific settings (``state_fips``,
    ``add_vulnerability_columns``, ``utility_assignment``, etc.).  See
    ``state_configs.yaml`` for the schema and which fields each state needs.
    """
    p = path or STATE_CONFIGS_PATH
    with p.open() as f:
        return yaml.safe_load(f)


def get_excluded_gas_utilities(
    state: str | None = None,
    *,
    path: Path | None = None,
) -> frozenset[str]:
    """Return excluded gas utility ``std_name``s from ``state_configs.yaml``.

    Canonical source: each state's
    ``utility_assignment.kwargs.excluded_gas_utilities`` list (utilities we do
    not model — zeroed in assignment and mapped to ``null_gas_tariff``).

    Args:
        state: 2-letter state code (e.g. ``"NY"``). If ``None``, return the
            union across all states (for cross-state consumers like the gas
            tariff mapper).
        path: Optional override for the config file path (tests).
    """
    configs = load_state_configs(path)
    if state is not None:
        if state not in configs:
            raise KeyError(f"State {state!r} not found in state_configs.yaml (known: {sorted(configs)})")
        state_codes = [state]
    else:
        state_codes = list(configs)

    excluded: set[str] = set()
    for code in state_codes:
        ua = configs[code].get("utility_assignment") or {}
        kwargs = ua.get("kwargs") or {}
        excluded.update(kwargs.get("excluded_gas_utilities") or [])
    return frozenset(excluded)


def get_excluded_electric_utilities(
    state: str | None = None,
    *,
    path: Path | None = None,
) -> frozenset[str]:
    """Return excluded electric utility ``std_name``s from ``state_configs.yaml``.

    Canonical source: each state's ``excluded_electric_utilities`` list
    (utilities the rate design runs do not model, so they get no electric
    tariff map). The list does not change the utility assignment.

    Args:
        state: 2-letter state code (e.g. ``"NJ"``). If ``None``, return the
            union across all states.
        path: Optional override for the config file path (tests).
    """
    configs = load_state_configs(path)
    if state is not None:
        if state not in configs:
            raise KeyError(f"State {state!r} not found in state_configs.yaml (known: {sorted(configs)})")
        state_codes = [state]
    else:
        state_codes = list(configs)

    excluded: set[str] = set()
    for code in state_codes:
        excluded.update(configs[code].get("excluded_electric_utilities") or [])
    return frozenset(excluded)


def resolve_upgrade_ids(
    states: list[str],
    state_configs: dict[str, dict],
    default: list[str],
) -> list[str]:
    """Return upgrade ids for a run that did not pass ``--upgrade-ids``.

    Each state uses its ``upgrade_ids`` entry, or *default*
    (``resstock.upgrade_ids`` in ``config.yaml``) when it has none. One run
    applies a single list, so the states in the run must agree.
    """
    chosen: dict[str, tuple[str, ...]] = {}
    for state in states:
        raw = state_configs.get(state, {}).get("upgrade_ids", default)
        chosen[state] = tuple(str(upgrade_id) for upgrade_id in raw)
    lists = set(chosen.values())
    if len(lists) != 1:
        detail = ", ".join(f"{state}={' '.join(upgrade_ids)}" for state, upgrade_ids in chosen.items())
        raise ValueError(
            "States in this run have different upgrade_ids ("
            f"{detail}). Pass --upgrade-ids to use one list for the whole run."
        )
    return list(next(iter(lists)))


def normalize_nargs_list(values: list[str]) -> list[str]:
    """Flatten a ``nargs="+"`` list that may contain space-separated entries.

    argparse ``nargs="+"`` stores each shell token as one list element.
    When invoked via a Justfile or wrapper script, multiple values sometimes
    arrive as a single space-separated string (e.g. ``["MD CT"]`` instead of
    ``["MD", "CT"]``).  This function splits each element on whitespace so
    downstream code always gets one value per element.
    """
    return [token for value in values for token in value.split()]


def parse_bool(v: str) -> bool:
    """Parse a string argument as a boolean for use with ``argparse``.

    Accepts ``true``/``1``/``yes`` and ``false``/``0``/``no`` (case-insensitive).
    Raises ``argparse.ArgumentTypeError`` for any other value.
    """
    if v.lower() in ("true", "1", "yes"):
        return True
    if v.lower() in ("false", "0", "no"):
        return False
    raise argparse.ArgumentTypeError(f"Expected a boolean (True/False), got '{v}'")


def upload(
    state: list[str],
    file_types: list[str],
    release: str,
    path_output_dir: str | Path,
    path_s3_dir: str,
) -> None:
    """Sync fetched/modified local files to S3 (data only, not the manifest).

    Raises RuntimeError if any ``aws s3 sync`` command fails, listing every
    failed combination.  All combinations are attempted regardless so a partial
    failure does not silently skip remaining uploads.
    """
    local_base = Path(path_output_dir) / release
    s3_base = f"{path_s3_dir.rstrip('/')}/{release}"

    total_combos = len(file_types) * len(state)
    combo_idx = 0
    failures: list[str] = []
    for file_type in file_types:
        for s in state:
            combo_idx += 1
            local_path = local_base / file_type / f"state={s}"
            s3_path = f"{s3_base}/{file_type}/state={s}/"
            n_files = sum(1 for _ in local_path.rglob("*") if _.is_file()) if local_path.is_dir() else 0
            print(
                f"  [{combo_idx}/{total_combos}] Uploading {file_type}/state={s} ({n_files:,} files) → {s3_path}",
                flush=True,
            )
            result = subprocess.run(
                ["aws", "s3", "sync", str(local_path), s3_path, "--quiet"],
                check=False,
            )
            if result.returncode != 0:
                msg = f"aws s3 sync failed (exit {result.returncode}): {file_type}/state={s} → {s3_path}"
                print(f"    ERROR: {msg}", flush=True)
                failures.append(msg)
            else:
                print("    Done.", flush=True)

    if failures:
        raise RuntimeError(
            f"upload() failed for {len(failures)} combination(s):\n" + "\n".join(f"  - {f}" for f in failures)
        )


def upload_manifest(local_dir: Path, s3_base: str) -> None:
    """Push the manifest to S3 after the run record has been finalized on disk."""
    local_manifest = local_dir / "manifest.yaml"
    s3_manifest = f"{s3_base}/manifest.yaml"
    if not local_manifest.exists():
        return
    print(f"Uploading manifest {local_manifest} → {s3_manifest}", flush=True)
    result = subprocess.run(
        ["aws", "s3", "cp", str(local_manifest), s3_manifest],
        check=False,
    )
    if result.returncode != 0:
        print(
            f"  WARNING: manifest upload exited with code {result.returncode}",
            flush=True,
        )


def select_puma_and_heating_fuel_metadata(metadata: pl.LazyFrame) -> pl.LazyFrame:
    """Select PUMA and heating-fuel columns from ResStock metadata.

    Expects columns ``bldg_id``, ``in.puma``, ``in.heating_fuel``, and
    ``has_natgas_connection`` (added by ``identify_natgas_connection``).

    Returns a LazyFrame with four columns:

    - ``bldg_id``
    - ``puma`` — last 5 characters of ``in.puma`` (zero-padded Census PUMA ID)
    - ``heating_fuel`` — alias of ``in.heating_fuel``
    - ``has_natgas_connection``
    """
    if "has_natgas_connection" not in metadata.collect_schema().names():
        raise ValueError(
            "Missing required column 'has_natgas_connection'. Run identify_natgas_connection first to add this column."
        )

    return metadata.select(
        pl.col("bldg_id"),
        pl.col("in.puma").str.slice(-5).alias("puma"),
        pl.col("in.heating_fuel").alias("heating_fuel"),
        pl.col("has_natgas_connection"),
    )


def select_cell_metadata(metadata: pl.LazyFrame) -> pl.LazyFrame:
    """Select the cell columns (PUMA, county, city) from ResStock metadata.

    Expects ``bldg_id``, ``in.puma``, ``in.county``, ``in.city`` and
    ``has_natgas_connection`` (added by ``identify_natgas_connection``).

    Returns a LazyFrame with five columns:

    - ``bldg_id``
    - ``puma`` — last 5 characters of ``in.puma`` (zero-padded Census PUMA ID)
    - ``county`` — 3-digit county FIPS from the ``in.county`` GISJOIN
      (``G3400010`` is state 34, county 001)
    - ``city`` — ``in.city`` as ResStock writes it
    - ``has_natgas_connection``
    """
    if "has_natgas_connection" not in metadata.collect_schema().names():
        raise ValueError(
            "Missing required column 'has_natgas_connection'. Run identify_natgas_connection first to add this column."
        )

    return metadata.select(
        pl.col("bldg_id"),
        pl.col("in.puma").str.slice(-5).alias("puma"),
        pl.col("in.county").str.slice(4, 3).alias("county"),
        pl.col("in.city").alias("city"),
        pl.col("has_natgas_connection"),
    )
