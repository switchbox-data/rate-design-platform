"""Small ResStock load-curve frames shared by the load-adjustment tests."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta

import polars as pl
import pytest

from data.resstock.load_curve.adjust_gas_usage import GAS_END_USES
from data.resstock.load_curve.adjust_mf_electricity import NON_HVAC_RELATED_ELECTRICITY_COLS
from data.resstock.load_curve.derived_columns import FUELS, HOURLY_SUFFIXES, derived_cols, is_emissions_column

STALE = -999.0
EMISSIONS_COL = "out.total.lrmer_midcase_25__electricity.co2e_kg"

_HVAC_ELECTRICITY = (
    "heating",
    "heating_fans_pumps",
    "heating_hp_bkup",
    "heating_hp_bkup_fa",
    "cooling",
    "cooling_fans_pumps",
)
_END_USES = {
    # PV is in the multifamily step's list, but it is generation: with_derived_inputs adds it.
    "electricity": (
        *_HVAC_ELECTRICITY,
        *(c.split(".")[2] for c in NON_HVAC_RELATED_ELECTRICITY_COLS if ".pv." not in c),
    ),
    "natural_gas": tuple(e for e in GAS_END_USES if e != "total"),
    "fuel_oil": ("heating", "heating_hp_bkup", "hot_water"),
    "propane": ("heating", "heating_hp_bkup", "range_oven"),
}


def with_derived_inputs(df: pl.DataFrame, suffixes: Iterable[str] = HOURLY_SUFFIXES) -> pl.DataFrame:
    """Add any missing fuel total (0), PV (-1), and derived columns holding stale values."""
    defaults: dict[str, float] = {}
    for suffix in suffixes:
        defaults |= {f"out.{fuel}.total{suffix}": 0.0 for fuel in FUELS}
        defaults[f"out.electricity.pv{suffix}"] = -1.0
        defaults |= dict.fromkeys(derived_cols(suffix), STALE)
    return df.with_columns(pl.lit(v).alias(c) for c, v in defaults.items() if c not in df.columns)


def hourly_frame(bldg_id: int, end_use_kwh: float = 1.0, n_hours: int = 4) -> pl.DataFrame:
    """An hourly file with every column the adjustment steps use.

    Each end use is ``end_use_kwh``, fuel totals are their sums, PV is -1, and the
    derived columns are stale.
    """
    start = datetime(2018, 1, 1)
    data: dict[str, list] = {
        "timestamp": [start + timedelta(hours=h) for h in range(n_hours)],
        "bldg_id": [bldg_id] * n_hours,
        "out.load.heating.energy_delivered.kbtu": [end_use_kwh] * n_hours,
        "out.load.cooling.energy_delivered.kbtu": [end_use_kwh] * n_hours,
        EMISSIONS_COL: [7.0] * n_hours,
    }
    for suffix in HOURLY_SUFFIXES:
        for fuel, end_uses in _END_USES.items():
            data |= {f"out.{fuel}.{end_use}{suffix}": [end_use_kwh] * n_hours for end_use in end_uses}
            data[f"out.{fuel}.total{suffix}"] = [end_use_kwh * len(end_uses)] * n_hours
    return with_derived_inputs(pl.DataFrame(data))


def assert_only_derived_columns_differ(
    after: pl.DataFrame, before: pl.DataFrame, suffixes: Iterable[str] = HOURLY_SUFFIXES
) -> None:
    """Every column of *after* except the three derived ones is exactly what *before* holds.

    *after* may have lost the emissions columns, and no other column.
    """
    derived = {c for suffix in suffixes for c in derived_cols(suffix)}
    assert after.columns in (before.columns, [c for c in before.columns if not is_emissions_column(c)])
    kept = [c for c in after.columns if c not in derived]
    assert after.select(kept).equals(before.select(kept))


def assert_derived_columns_consistent(df: pl.DataFrame, suffixes: Iterable[str] = HOURLY_SUFFIXES) -> None:
    """Check NREL's three formulas in every row, written out independently of the code under test."""
    for suffix in suffixes:
        for row in df.iter_rows(named=True):
            pv = row[f"out.electricity.pv{suffix}"]
            site = sum(
                row[f"out.{fuel}.total{suffix}"] for fuel in ("electricity", "natural_gas", "fuel_oil", "propane")
            )
            assert row[f"out.electricity.net{suffix}"] == pytest.approx(row[f"out.electricity.total{suffix}"] + pv)
            assert row[f"out.site_energy.total{suffix}"] == pytest.approx(site)
            assert row[f"out.site_energy.net{suffix}"] == pytest.approx(site + pv)
