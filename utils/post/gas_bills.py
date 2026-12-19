"""Compute natural gas bills from ResStock monthly consumption and URDB gas tariff JSONs.

Gas tariffs are tiered (2-5 tiers per period) with monthly seasonal variation.
Rates and tier ceilings are in kWh terms (URDB convention); ResStock gas
consumption is also in kWh, so rates apply directly with no unit conversion.

Buildings mapped to ``null_gas_tariff`` (no gas connection) get zero bills.

A tariff with a ``customer_baseline_excess_charge`` entry (see
:mod:`utils.bills.gas_bills`) also bills each building's use above its own
baseline; that charge is part of ``gas_volumetric_bill``.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from pathlib import Path

import polars as pl

from utils.bills.gas_bills import (
    BASELINE_EXCESS_CHARGE_COL,
    baseline_excess_charges_by_tariff,
    compute_baseline_excess_charges,
)
from utils.post.io import ANNUAL_MONTH, BLDG_ID

GAS_CONSUMPTION_COL = "out.natural_gas.total.energy_consumption"

MONTH_INT_TO_STR: dict[int, str] = {
    1: "Jan",
    2: "Feb",
    3: "Mar",
    4: "Apr",
    5: "May",
    6: "Jun",
    7: "Jul",
    8: "Aug",
    9: "Sep",
    10: "Oct",
    11: "Nov",
    12: "Dec",
}


def _config_root(state: str) -> Path:
    """Return the config directory for a state."""
    return Path(__file__).resolve().parents[2] / "rate_design" / "hp_rates" / state / "config"


def _normalize_tariff_json(data: dict) -> dict:
    """Unwrap the ``items`` envelope used by NY tariffs.

    RI tariffs have top-level keys (energyratestructure, etc.).
    NY tariffs wrap the same dict inside ``{"items": [{...}]}``.
    """
    if "items" in data and isinstance(data["items"], list):
        return data["items"][0]
    return data


def load_gas_tariffs(state: str, path_tariffs_gas: str = "tariffs/gas") -> dict[str, dict]:
    """Load all gas tariff JSONs for *state* from one directory.

    *path_tariffs_gas* is relative to the state config dir, as in a pipeline
    YAML (default ``tariffs/gas``). Returns ``{tariff_key: tariff_dict}`` where
    *tariff_key* is the filename stem (e.g. ``"cenhud"``, ``"null_gas_tariff"``).
    """
    tariff_dir = _config_root(state) / path_tariffs_gas
    if not tariff_dir.is_dir():
        raise FileNotFoundError(f"Gas tariff directory not found: {tariff_dir}")
    tariffs: dict[str, dict] = {}
    for path in sorted(tariff_dir.glob("*.json")):
        with path.open() as f:
            raw = json.load(f)
        tariffs[path.stem] = _normalize_tariff_json(raw)
    return tariffs


def load_gas_tariff_map(state: str, utility: str, upgrade: str) -> pl.DataFrame:
    """Load the gas tariff map CSV for a utility and upgrade.

    Returns a DataFrame with columns ``(bldg_id, tariff_key)``.
    """
    path = _config_root(state) / "tariff_maps" / "gas" / f"{utility}_u{upgrade}.csv"
    return pl.read_csv(path, schema_overrides={BLDG_ID: pl.Int64})


def build_rate_table(tariffs: dict[str, dict]) -> pl.DataFrame:
    """Build a flat rate table from all gas tariff JSONs.

    Returns a DataFrame with columns::

        tariff_key  month  tier  tier_floor_kwh  tier_ceiling_kwh  rate_per_kwh

    *month* is 1-based (Jan=1 .. Dec=12).  *tier* is 1-based.
    The last tier in each period has ``tier_ceiling_kwh = inf``.
    """
    rows: list[dict] = []
    for tariff_key, td in tariffs.items():
        schedule = td["energyweekdayschedule"]  # 12 × 24
        rate_structure = td["energyratestructure"]  # list of periods

        for month_idx in range(12):
            period_idx = schedule[month_idx][0]
            tiers = rate_structure[period_idx]

            floor = 0.0
            for tier_num, tier_def in enumerate(tiers, start=1):
                rate = tier_def.get("rate", 0.0) + tier_def.get("adj", 0.0)
                ceiling = float(tier_def["max"]) if "max" in tier_def else math.inf
                rows.append(
                    {
                        "tariff_key": tariff_key,
                        "month": month_idx + 1,
                        "tier": tier_num,
                        "tier_floor_kwh": floor,
                        "tier_ceiling_kwh": ceiling,
                        "rate_per_kwh": rate,
                    }
                )
                floor = ceiling

    return pl.DataFrame(rows).with_columns(
        pl.col("month").cast(pl.Int8),
        pl.col("tier").cast(pl.Int32),
    )


def build_fixed_charge_table(tariffs: dict[str, dict]) -> pl.DataFrame:
    """Build a lookup table of monthly fixed charges per tariff.

    Returns a DataFrame with columns ``(tariff_key, gas_fixed_charge)``.
    """
    rows = [
        {
            "tariff_key": key,
            "gas_fixed_charge": float(td.get("fixedchargefirstmeter", 0.0)),
        }
        for key, td in tariffs.items()
    ]
    return pl.DataFrame(rows)


def compute_gas_bills(
    load_curve_monthly: pl.LazyFrame,
    gas_tariff_map: pl.DataFrame,
    rate_table: pl.DataFrame,
    fixed_charges: pl.DataFrame,
    tariffs: Mapping[str, Mapping] | None = None,
) -> pl.LazyFrame:
    """Compute per-building per-month gas bills with tiered rates.

    Parameters
    ----------
    load_curve_monthly:
        LazyFrame with ``(bldg_id, month [Int8 1-12],
        out.natural_gas.total.energy_consumption [kWh])``.
    gas_tariff_map:
        DataFrame with ``(bldg_id, tariff_key)``.
    rate_table:
        From :func:`build_rate_table`.
    fixed_charges:
        From :func:`build_fixed_charge_table`.
    tariffs:
        From :func:`load_gas_tariffs`: the tariff JSONs *rate_table* was built
        from. When one of them has a customer baseline excess charge, that
        charge is added to ``gas_volumetric_bill`` for the buildings on it
        (see :func:`utils.bills.gas_bills.compute_baseline_excess_charges`).
        A building the charge cannot be computed for, because a baseline
        month is missing, gets a null bill. With None, or when no tariff has
        the charge, bills are the tiered rates and fixed charge only.

    Returns
    -------
    LazyFrame with 13 rows per building (Jan..Dec + Annual)::

        bldg_id, month [str], gas_fixed_charge, gas_volumetric_bill, gas_total_bill
    """
    consumption = load_curve_monthly.select(
        pl.col(BLDG_ID),
        pl.col("month"),
        pl.col(GAS_CONSUMPTION_COL).fill_null(0.0).alias("gas_kwh"),
    )

    # Join tariff assignment
    with_tariff = consumption.join(gas_tariff_map.lazy(), on=BLDG_ID, how="left")

    # Expand by tiers: each building-month gets one row per tier
    with_tiers = with_tariff.join(rate_table.lazy(), on=["tariff_key", "month"], how="left")

    # Per-tier consumption: clip(min(total, ceiling) - floor, 0)
    monthly_volumetric = (
        with_tiers.with_columns(
            (pl.min_horizontal(pl.col("gas_kwh"), pl.col("tier_ceiling_kwh")) - pl.col("tier_floor_kwh"))
            .clip(lower_bound=0.0)
            .alias("tier_kwh")
        )
        .with_columns((pl.col("tier_kwh") * pl.col("rate_per_kwh")).alias("tier_cost"))
        .group_by(BLDG_ID, "month", "tariff_key")
        .agg(pl.col("tier_cost").sum().alias("gas_volumetric_bill"))
    )

    # Charge on use above each building's own baseline, for the tariffs that have one
    if tariffs is not None and baseline_excess_charges_by_tariff(tariffs):
        baseline_excess = compute_baseline_excess_charges(
            consumption, gas_tariff_map, tariffs, consumption_col="gas_kwh"
        ).select(
            BLDG_ID,
            pl.col("month").cast(consumption.collect_schema()["month"]),
            BASELINE_EXCESS_CHARGE_COL,
        )
        monthly_volumetric = (
            monthly_volumetric.join(baseline_excess, on=[BLDG_ID, "month"], how="left")
            .with_columns(
                (pl.col("gas_volumetric_bill") + pl.col(BASELINE_EXCESS_CHARGE_COL)).alias("gas_volumetric_bill")
            )
            .drop(BASELINE_EXCESS_CHARGE_COL)
        )

    # Join fixed charges
    monthly_bills = monthly_volumetric.join(fixed_charges.lazy(), on="tariff_key", how="left").with_columns(
        (pl.col("gas_fixed_charge") + pl.col("gas_volumetric_bill")).alias("gas_total_bill"),
    )

    # Convert month int to string
    monthly = monthly_bills.select(
        BLDG_ID,
        pl.col("month").replace_strict(MONTH_INT_TO_STR, return_dtype=pl.String).alias("month"),
        "gas_fixed_charge",
        "gas_volumetric_bill",
        "gas_total_bill",
    )

    # Annual row
    annual = (
        monthly.group_by(BLDG_ID)
        .agg(
            pl.col("gas_fixed_charge").sum(),
            pl.col("gas_volumetric_bill").sum(),
            pl.col("gas_total_bill").sum(),
        )
        .with_columns(pl.lit(ANNUAL_MONTH).alias("month"))
        .select(
            BLDG_ID,
            "month",
            "gas_fixed_charge",
            "gas_volumetric_bill",
            "gas_total_bill",
        )
    )

    return pl.concat([monthly, annual])
