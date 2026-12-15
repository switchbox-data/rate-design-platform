"""Tests for utils.cairo (Cambium loader and related)."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from utils.cairo import (
    FLEX_SHIFT_MIN_PERIOD_ABS_KWH,
    _load_cambium_marginal_costs,
    apply_runtime_tou_demand_response,
    assign_hourly_periods,
    process_residential_hourly_demand_response_shift,
)


def _write_cambium_csv(path: Path, year: int = 2025) -> pd.DataFrame:
    """Write a synthetic Cambium CSV: 5 metadata rows, then a header and 8760 hourly rows in $/MWh."""
    data = pd.DataFrame(
        {
            "timestamp": pd.date_range(f"{year}-01-01", periods=8760, freq="h"),
            "energy_cost_enduse": np.arange(8760, dtype=float) % 97 + 10.0,
            "capacity_cost_enduse": np.where(np.arange(8760) % 24 == 18, 500.0, 0.0),
            "other_col": 1.0,
        }
    )
    with path.open("w") as f:
        for i in range(5):
            f.write(f"metadata_{i},value\n")
        data.to_csv(f, index=False)
    return data


def test_load_cambium_marginal_costs_csv_output_contract(tmp_path: Path) -> None:
    """A Cambium CSV loads to 8760 EST-indexed rows in $/kWh with the two cost columns."""
    raw = _write_cambium_csv(tmp_path / "cambium.csv")

    df = _load_cambium_marginal_costs(tmp_path / "cambium.csv", 2019, tz="EST")

    assert df.shape == (8760, 2)
    assert df.index.name == "time"
    assert str(getattr(df.index, "tz", None)) == "EST"
    assert df.index[0].year == 2019 and df.index[-1].year == 2019
    assert list(df.columns) == [
        "Marginal Energy Costs ($/kWh)",
        "Marginal Capacity Costs ($/kWh)",
    ]
    # $/MWh -> $/kWh; the year shift reorders hours but keeps every value.
    assert df["Marginal Energy Costs ($/kWh)"].sum() == pytest.approx(raw["energy_cost_enduse"].sum() / 1000)
    assert df["Marginal Capacity Costs ($/kWh)"].sum() == pytest.approx(raw["capacity_cost_enduse"].sum() / 1000)


def test_load_cambium_marginal_costs_csv_and_parquet_same_result(tmp_path: Path) -> None:
    """The same data as CSV and as Parquet loads to the same dataframe."""
    raw = _write_cambium_csv(tmp_path / "cambium.csv")
    raw[["timestamp", "energy_cost_enduse", "capacity_cost_enduse"]].to_parquet(
        tmp_path / "cambium.parquet", index=False
    )

    df_csv = _load_cambium_marginal_costs(tmp_path / "cambium.csv", 2019, tz="EST")
    df_parquet = _load_cambium_marginal_costs(tmp_path / "cambium.parquet", 2019, tz="EST")

    pd.testing.assert_frame_equal(df_csv, df_parquet)


def _build_single_season_tou_tariff() -> dict:
    schedule = [[1 if h >= 20 else 0 for h in range(24)] for _ in range(12)]
    return {
        "items": [
            {
                "energyratestructure": [
                    [{"rate": 0.10, "adj": 0.0, "unit": "kWh"}],
                    [{"rate": 0.30, "adj": 0.0, "unit": "kWh"}],
                ],
                "energyweekdayschedule": schedule,
                "energyweekendschedule": schedule,
            }
        ]
    }


def _build_seasonal_tou_tariff() -> dict:
    schedule = []
    for month in range(1, 13):
        if month in {1, 2, 3, 4, 5, 10, 11, 12}:  # winter
            schedule.append([1 if h >= 20 else 0 for h in range(24)])
        else:  # summer
            schedule.append([3 if h >= 20 else 2 for h in range(24)])
    return {
        "items": [
            {
                "energyratestructure": [
                    [{"rate": 0.10, "adj": 0.0, "unit": "kWh"}],  # winter offpeak
                    [{"rate": 0.30, "adj": 0.0, "unit": "kWh"}],  # winter peak
                    [{"rate": 0.12, "adj": 0.0, "unit": "kWh"}],  # summer offpeak
                    [{"rate": 0.36, "adj": 0.0, "unit": "kWh"}],  # summer peak
                ],
                "energyweekdayschedule": schedule,
                "energyweekendschedule": schedule,
            }
        ]
    }


def test_runtime_demand_response_shifts_only_tou_customers() -> None:
    idx = pd.MultiIndex.from_product(
        [[1, 2], pd.date_range("2025-01-01", periods=24, freq="h", tz="EST")],
        names=["bldg_id", "time"],
    )
    raw = pd.DataFrame({"electricity_net": 1.0}, index=idx)
    tariff = _build_single_season_tou_tariff()

    shifted, tracker = apply_runtime_tou_demand_response(
        raw_load_elec=raw,
        tou_bldg_ids=[1],
        tou_tariff=tariff,
        demand_elasticity=-0.1,
    )

    pd.testing.assert_series_equal(
        raw.loc[2, "electricity_net"],
        shifted.loc[2, "electricity_net"],
        check_names=False,
    )
    assert shifted.loc[1, "electricity_net"].sum() == pytest.approx(raw.loc[1, "electricity_net"].sum())
    periods = assign_hourly_periods(pd.DatetimeIndex(raw.loc[1].index), tariff).rename("energy_period")
    before = raw.loc[1].assign(energy_period=periods.values).groupby("energy_period")["electricity_net"].sum()
    after = shifted.loc[1].assign(energy_period=periods.values).groupby("energy_period")["electricity_net"].sum()
    assert after.loc[1] < before.loc[1]
    assert not tracker.empty


def test_runtime_demand_response_infers_seasonal_wrapper() -> None:
    winter = pd.date_range("2025-01-03", periods=24, freq="h", tz="EST")
    summer = pd.date_range("2025-07-03", periods=24, freq="h", tz="EST")
    times = winter.append(summer)
    idx = pd.MultiIndex.from_product([[1], times], names=["bldg_id", "time"])
    raw = pd.DataFrame({"electricity_net": 1.0}, index=idx)
    tariff = _build_seasonal_tou_tariff()

    shifted, tracker = apply_runtime_tou_demand_response(
        raw_load_elec=raw,
        tou_bldg_ids=[1],
        tou_tariff=tariff,
        demand_elasticity=-0.1,
        season_specs=None,
    )

    assert shifted["electricity_net"].sum() == pytest.approx(raw["electricity_net"].sum())
    assert not tracker.empty
    assert any(col.startswith("season_1_period_") for col in tracker.columns)
    assert any(col.startswith("season_2_period_") for col in tracker.columns)


def test_flex_shift_near_zero_period_net_does_not_explode_hourly_values() -> None:
    """PV-style netting: tiny positive period sum must not amplify hourly shifts."""
    hourly = pd.DataFrame(
        {
            "bldg_id": [1, 1, 1, 1],
            "energy_period": [0, 0, 1, 1],
            "electricity_net": [500.0, -499.5, 10.0, 10.0],
        }
    )
    period_rate = pd.Series(
        [0.10, 0.30],
        index=pd.Index([0, 1], name="energy_period"),
        name="rate",
    )
    shifted, hourly_shift, _tracker = process_residential_hourly_demand_response_shift(
        hourly,
        period_rate,
        demand_elasticity=-0.1,
        min_period_abs_kwh=1.0,
    )
    assert np.all(np.isfinite(shifted))
    assert np.all(np.isfinite(hourly_shift))
    assert float(np.nanmax(np.abs(shifted))) < 1e6
    assert float(np.nanmax(np.abs(hourly_shift))) < 1e6
    assert shifted.sum() == pytest.approx(hourly["electricity_net"].sum())


def test_flex_shift_negative_period_net_stays_finite() -> None:
    hourly = pd.DataFrame(
        {
            "bldg_id": [1, 1, 1, 1],
            "energy_period": [0, 0, 1, 1],
            "electricity_net": [-2.0, -1.0, 50.0, 50.0],
        }
    )
    period_rate = pd.Series(
        [0.10, 0.25],
        index=pd.Index([0, 1], name="energy_period"),
        name="rate",
    )
    shifted, hourly_shift, _ = process_residential_hourly_demand_response_shift(
        hourly,
        period_rate,
        demand_elasticity=-0.1,
        min_period_abs_kwh=FLEX_SHIFT_MIN_PERIOD_ABS_KWH,
    )
    assert np.all(np.isfinite(shifted))
    assert np.all(np.isfinite(hourly_shift))
    assert shifted.sum() == pytest.approx(hourly["electricity_net"].sum())
