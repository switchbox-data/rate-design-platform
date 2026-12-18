"""Tests for the customer baseline excess charge in the CAIRO gas bill patch.

Uses synthetic hourly gas loads and tariff JSONs written to a temp dir: no S3,
no ResStock mount.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import numpy as np
import pandas as pd
import polars as pl
import pytest

from utils.bills.gas_bills import BASELINE_EXCESS_CHARGE_KEY, DAYS_IN_MONTH
from utils.mid import patches
from utils.mid.patches import (
    _GAS_KWH_TO_THERM,
    _gas_baseline_excess_by_month,
    _monthly_gas_kwh,
    _patched_calculate_gas_bills,
    _read_gas_tariff_jsons,
)
from utils.post.gas_bills import GAS_CONSUMPTION_COL, build_fixed_charge_table, build_rate_table, compute_gas_bills

MONTHS = list(range(1, 13))
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
WINTER = (10, 11, 12, 1, 2, 3, 4, 5)
TIMES = pd.date_range("2025-01-01", periods=8760, freq="h")
MONTH_OF_HOUR = np.asarray(cast(Any, TIMES).month)
EXCESS_RATE = 0.01
ENERGY_RATE = 0.03
FIXED = 9.38

# kWh per day in each month, by building: 11 heats with gas, 22 uses the same every day, 33 uses none.
DAILY_KWH: dict[int, dict[int, float]] = {
    11: {m: (1.0 if 6 <= m <= 9 else 5.0 + 0.1 * m) for m in MONTHS},
    22: dict.fromkeys(MONTHS, 2.0),
    33: dict.fromkeys(MONTHS, 0.0),
}


def _plain_tariff() -> dict:
    schedule = [[0] * 24 for _ in range(12)]
    return {
        "energyratestructure": [[{"rate": ENERGY_RATE, "unit": "kWh"}]],
        "energyweekdayschedule": schedule,
        "energyweekendschedule": schedule,
        "fixedchargefirstmeter": FIXED,
        "fixedchargeunits": "$/month",
    }


def _charged_tariff(entry: object | None = None) -> dict:
    if entry is None:
        entry = {
            "name": "Balancing Charge",
            "baseline_months": [6, 7, 8, 9],
            "rate_unit": "$/kWh",
            "rate_by_month": {str(m): EXCESS_RATE for m in WINTER},
        }
    return _plain_tariff() | {BASELINE_EXCESS_CHARGE_KEY: entry}


def _write_tariffs(tmp_path: Path, tariffs: Mapping[str, dict]) -> dict[str, Path]:
    """Write each tariff in the ``{"items": [...]}`` layout CAIRO reads; return ``{tariff_key: path}``."""
    paths = {}
    for key, tariff in tariffs.items():
        paths[key] = tmp_path / f"{key}.json"
        paths[key].write_text(json.dumps({"items": [tariff]}))
    return paths


def _raw_load(daily_kwh: Mapping[int, Mapping[int, float]] = DAILY_KWH) -> pd.DataFrame:
    """Hourly gas load in therms, shaped like the gas frame from ``_return_loads_combined``."""
    ids = list(daily_kwh)
    hourly_kwh = np.concatenate([np.array([daily_kwh[b][m] / 24 for m in MONTH_OF_HOUR]) for b in ids])
    index = pd.MultiIndex(
        levels=[pd.Index(ids, name="bldg_id"), TIMES],
        codes=[np.repeat(np.arange(len(ids)), 8760), np.tile(np.arange(8760), len(ids))],
        names=["bldg_id", "time"],
    )
    return pd.DataFrame({"load_data": hourly_kwh * _GAS_KWH_TO_THERM}, index=index)


def _monthly_kwh(bldg_id: int, month: int) -> float:
    return DAILY_KWH[bldg_id][month] * DAYS_IN_MONTH[month]


def _expected_excess_charge(bldg_id: int, month: int) -> float:
    """The rule by hand: winter use above the June-September average daily use, at EXCESS_RATE."""
    if month not in WINTER:
        return 0.0
    baseline = sum(_monthly_kwh(bldg_id, m) for m in (6, 7, 8, 9)) / 122
    return max(_monthly_kwh(bldg_id, month) - baseline * DAYS_IN_MONTH[month], 0.0) * EXCESS_RATE


def _run_patch(
    tmp_path: Path, tariffs: Mapping[str, dict], keys: Mapping[int, str], raw_load: pd.DataFrame | None = None
) -> pd.DataFrame:
    ids = list(keys)
    return _patched_calculate_gas_bills(
        None,
        ids,
        _raw_load() if raw_load is None else raw_load,
        2025,
        pd.DataFrame({"bldg_id": ids, "weight": [1.0] * len(ids)}),
        pd.DataFrame({"bldg_id": ids, "tariff_key": list(keys.values())}),
        gas_tariff_str_loc=_write_tariffs(tmp_path, tariffs),
    )


# ---------------------------------------------------------------------------
# Monthly kWh from the hourly load
# ---------------------------------------------------------------------------


def test_monthly_gas_kwh_recovers_resstock_kwh() -> None:
    monthly = _monthly_gas_kwh(_raw_load())

    assert monthly.columns == ["bldg_id", "month", "gas_kwh"]
    assert monthly.height == 3 * 12
    for bldg_id, month, kwh in monthly.iter_rows():
        assert kwh == pytest.approx(_monthly_kwh(bldg_id, month), rel=1e-12, abs=1e-12)


def test_monthly_gas_kwh_follows_the_time_index_not_the_row_position() -> None:
    """A load whose year starts in July still puts each hour in its own month."""
    times = pd.date_range("2025-07-01", periods=8760, freq="h")
    index = pd.MultiIndex(levels=[pd.Index([7], name="bldg_id"), times], codes=[np.zeros(8760, int), np.arange(8760)])
    index.names = ["bldg_id", "time"]
    raw = pd.DataFrame(
        {"load_data": np.where(np.asarray(cast(Any, times).month) == 1, 1.0, 0.0) * _GAS_KWH_TO_THERM}, index=index
    )

    monthly = _monthly_gas_kwh(raw)

    assert monthly.filter(pl.col("month") == 1)["gas_kwh"].item() == pytest.approx(31 * 24)
    assert monthly.filter(pl.col("month") != 1)["gas_kwh"].sum() == pytest.approx(0.0)


def test_monthly_gas_kwh_rejects_a_load_it_cannot_reshape() -> None:
    raw = _raw_load()

    with pytest.raises(ValueError, match="not a whole number of 8,760-hour buildings"):
        _monthly_gas_kwh(raw.iloc[:-1])
    with pytest.raises(ValueError, match=r"indexed by \[bldg_id, time\]"):
        _monthly_gas_kwh(raw.reset_index())
    with pytest.raises(ValueError, match="not one block of 8,760 rows per building"):
        _monthly_gas_kwh(raw.sort_index(level="time"))
    two = _raw_load({11: DAILY_KWH[11], 22: DAILY_KWH[22]})
    shifted = pd.concat([two.iloc[:8760], two.iloc[8760 + 1 :], two.iloc[8760 : 8760 + 1]])
    with pytest.raises(ValueError, match="same 8,760 timestamps for every building"):
        _monthly_gas_kwh(shifted)


# ---------------------------------------------------------------------------
# The charge by building and month
# ---------------------------------------------------------------------------


def test_baseline_excess_by_month_matches_the_rule() -> None:
    tariffs = {"charged": _charged_tariff(), "plain": _plain_tariff()}
    tariff_map = pd.DataFrame({"bldg_id": [11, 22, 33], "tariff_key": ["charged", "charged", "plain"]})

    wide = _gas_baseline_excess_by_month(_raw_load(), tariff_map, tariffs)

    assert list(wide.columns) == MONTHS
    assert sorted(wide.index) == [11, 22, 33]
    for bldg_id in (11, 22):
        for month in MONTHS:
            assert wide.loc[bldg_id, month] == pytest.approx(_expected_excess_charge(bldg_id, month), abs=1e-9)
    assert (wide.loc[33] == 0.0).all()  # not on a charged tariff
    assert wide.loc[11, 1] > 1.0  # the heating home pays something in January
    assert (wide.loc[22].abs() < 1e-9).all()  # the same use every day is never above its baseline


def test_baseline_excess_by_month_refuses_a_tariff_it_was_not_given() -> None:
    tariff_map = pd.DataFrame({"bldg_id": [11, 22, 33], "tariff_key": ["charged", "other", "other"]})

    with pytest.raises(ValueError, match=r"not in tariffs: \['other'\]"):
        _gas_baseline_excess_by_month(_raw_load(), tariff_map, {"charged": _charged_tariff()})


def test_read_gas_tariff_jsons_reads_only_the_keys_in_use(tmp_path: Path) -> None:
    paths = _write_tariffs(tmp_path, {"charged": _charged_tariff(), "plain": _plain_tariff()})
    paths["never_used"] = tmp_path / "does_not_exist.json"

    assert list(_read_gas_tariff_jsons(paths, ["plain", "charged"])) == ["plain", "charged"]
    assert _read_gas_tariff_jsons(paths, ["not_in_paths"]) == {}
    assert _read_gas_tariff_jsons(None, ["plain"]) == {}


# ---------------------------------------------------------------------------
# The patched gas bill function, end to end
# ---------------------------------------------------------------------------


def test_bills_include_the_charge_only_for_buildings_on_a_charged_tariff(tmp_path: Path) -> None:
    tariffs = {"charged": _charged_tariff(), "plain": _plain_tariff()}

    plain = _run_patch(tmp_path, tariffs, {11: "plain", 22: "plain", 33: "plain"})
    mixed = _run_patch(tmp_path, tariffs, {11: "charged", 22: "plain", 33: "charged"})

    assert list(mixed.columns) == [*MONTH_NAMES, "Annual", "weight"]
    assert list(mixed.index) == [11, 22, 33]
    added = mixed[MONTH_NAMES] - plain[MONTH_NAMES]
    for month, name in zip(MONTHS, MONTH_NAMES, strict=True):
        assert added.loc[11, name] == pytest.approx(_expected_excess_charge(11, month), abs=1e-9)
    assert (added.loc[22] == 0.0).all()  # on the plain tariff
    assert (added.loc[33] == 0.0).all()  # on the charged tariff but uses no gas
    assert mixed.loc[11, "Annual"] - plain.loc[11, "Annual"] == pytest.approx(
        sum(_expected_excess_charge(11, m) for m in MONTHS)
    )
    assert mixed.loc[33, "Annual"] == pytest.approx(12 * FIXED)


def test_tariffs_without_the_charge_are_billed_exactly_as_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No tariff has the charge: the baseline code is never reached and the bills are unchanged."""

    def fail(*args: object, **kwargs: object) -> None:
        raise AssertionError("baseline excess code ran for a run without the charge")

    reference = _run_patch(tmp_path, {"plain": _plain_tariff()}, {11: "plain", 22: "plain", 33: "plain"})
    monkeypatch.setattr(patches, "_gas_baseline_excess_by_month", fail)
    monkeypatch.setattr(patches, "_monthly_gas_kwh", fail)

    bills = _run_patch(tmp_path, {"plain": _plain_tariff()}, {11: "plain", 22: "plain", 33: "plain"})

    pd.testing.assert_frame_equal(bills, reference)


def test_charge_is_added_before_the_minimum_charge_floor(tmp_path: Path) -> None:
    """A negative rate gives a credit; the month's bill is then floored at the tariff's minimum charge."""
    credit = {
        "name": "Credit",
        "baseline_months": [6, 7, 8, 9],
        "rate_unit": "$/kWh",
        "rate_by_month": {"1": -1.0},
    }
    tariffs = {"credit": _charged_tariff(credit) | {"mincharge": 0.0, "minchargeunits": "$/month"}}

    bills = _run_patch(tmp_path, tariffs, {11: "credit", 22: "credit", 33: "credit"})

    assert bills.loc[11, "Jan"] == 0.0  # 127 kWh above baseline at -$1.00 would be far below zero
    assert bills.loc[11, "Feb"] > FIXED
    assert bills.loc[22, "Jan"] > FIXED  # no excess, so no credit


def test_charge_equals_the_master_bills_charge(tmp_path: Path) -> None:
    """Both bill paths call the same module: what the charge adds must be the same dollars in each.

    Compared as the difference between a tariff with the charge and the same
    tariff without it, which leaves each path's own energy charge out.
    """
    keys = {11: "t", 22: "t", 33: "t"}
    with_charge, without = {"t": _charged_tariff()}, {"t": _plain_tariff()}

    cairo = _run_patch(tmp_path, with_charge, keys)[MONTH_NAMES] - _run_patch(tmp_path, without, keys)[MONTH_NAMES]

    load_curve_monthly = pl.DataFrame(
        [{"bldg_id": b, "month": m, GAS_CONSUMPTION_COL: _monthly_kwh(b, m)} for b in keys for m in MONTHS],
        schema={"bldg_id": pl.Int64, "month": pl.Int8, GAS_CONSUMPTION_COL: pl.Float64},
    ).lazy()
    tariff_map = pl.DataFrame({"bldg_id": list(keys), "tariff_key": list(keys.values())})

    def master(tariffs: dict[str, dict]) -> pl.DataFrame:
        return (
            compute_gas_bills(
                load_curve_monthly, tariff_map, build_rate_table(tariffs), build_fixed_charge_table(tariffs), tariffs
            )
            .collect()
            .sort("bldg_id", "month")
        )

    master_added = master(with_charge).with_columns(
        (pl.col("gas_total_bill") - master(without)["gas_total_bill"]).alias("added")
    )
    for bldg_id in keys:
        for name in MONTH_NAMES:
            in_master = master_added.filter((pl.col("bldg_id") == bldg_id) & (pl.col("month") == name))["added"].item()
            assert cairo.loc[bldg_id, name] == pytest.approx(in_master, abs=1e-9)
    assert cairo.loc[11].sum() > 10.0


# ---------------------------------------------------------------------------
# Never bill a charged tariff without the charge
# ---------------------------------------------------------------------------


def _forbid_cairo_fallback(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []

    def original(*args: object, **kwargs: object) -> str:
        calls.append("called")
        return "billed by CAIRO without the charge"

    monkeypatch.setattr(patches, "_orig_calculate_gas_bills", original)
    return calls


def test_failure_with_a_charged_tariff_is_raised_not_handed_to_cairo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _forbid_cairo_fallback(monkeypatch)

    def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("vectorized billing broke")

    monkeypatch.setattr(patches, "_vectorized_calculate_gas_bills", boom)

    with pytest.raises(RuntimeError, match="vectorized billing broke"):
        _run_patch(tmp_path, {"charged": _charged_tariff()}, {11: "charged", 22: "charged", 33: "charged"})
    assert calls == []


def test_failure_without_a_charged_tariff_still_falls_back_to_cairo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _forbid_cairo_fallback(monkeypatch)

    def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("vectorized billing broke")

    monkeypatch.setattr(patches, "_vectorized_calculate_gas_bills", boom)

    result = _run_patch(tmp_path, {"plain": _plain_tariff()}, {11: "plain", 22: "plain", 33: "plain"})

    assert result == "billed by CAIRO without the charge"
    assert calls == ["called"]


def test_charged_tariff_no_building_uses_does_not_change_the_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only the tariffs in the map count: another utility's charged tariff in the same folder does not."""
    calls = _forbid_cairo_fallback(monkeypatch)

    def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("vectorized billing broke")

    monkeypatch.setattr(patches, "_vectorized_calculate_gas_bills", boom)
    tariffs = {"plain": _plain_tariff(), "charged": _charged_tariff()}

    assert (
        _run_patch(tmp_path, tariffs, {11: "plain", 22: "plain", 33: "plain"}) == "billed by CAIRO without the charge"
    )
    assert calls == ["called"]


@pytest.mark.parametrize("entry", [{}, {"rate": 0.01}, "0.01", None])
def test_malformed_entry_is_raised_not_handed_to_cairo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry: object
) -> None:
    calls = _forbid_cairo_fallback(monkeypatch)
    tariff = _plain_tariff() | {BASELINE_EXCESS_CHARGE_KEY: entry}

    with pytest.raises(ValueError, match="charged customer_baseline_excess_charge: "):
        _run_patch(tmp_path, {"charged": tariff}, {11: "charged", 22: "charged", 33: "charged"})
    assert calls == []


def test_gas_load_the_charge_cannot_be_computed_from_is_raised(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _forbid_cairo_fallback(monkeypatch)

    with pytest.raises(ValueError, match="not a whole number of 8,760-hour buildings"):
        _run_patch(tmp_path, {"charged": _charged_tariff()}, {11: "charged"}, raw_load=_raw_load().iloc[: 8760 + 5])
    assert calls == []


def test_null_charge_is_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    """If the shared calculation cannot produce a charge, no bill is written without it."""
    monthly = _monthly_gas_kwh(_raw_load()).filter(~((pl.col("bldg_id") == 11) & (pl.col("month") == 9)))
    monkeypatch.setattr(patches, "_monthly_gas_kwh", lambda raw_load: monthly)
    tariff_map = pd.DataFrame({"bldg_id": [11, 22, 33], "tariff_key": ["charged"] * 3})

    with pytest.raises(ValueError, match=r"could not be computed for buildings \[11\]"):
        _gas_baseline_excess_by_month(_raw_load(), tariff_map, {"charged": _charged_tariff()})
