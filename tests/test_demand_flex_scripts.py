"""The demand-flex calibration and validation scripts run on a small load set.

Both scripts pick out one season's hours from a (bldg_id, time) load frame.
Under pandas 3 that step raised AttributeError, so neither script could run.
These tests call the two functions that hold that step.
"""

from __future__ import annotations

import pandas as pd
import pytest

from utils.data_prep.tariffs.electric.compute_tou import Season, SeasonTouSpec
from utils.post.validate_demand_flex_shift import reproduce_shift
from utils.pre.calibrate_demand_flex_elasticity import diagnose_season

WINTER_OFFPEAK, WINTER_PEAK, SUMMER_OFFPEAK, SUMMER_PEAK = 1, 2, 3, 4
PEAK_HOURS = [17, 18]
BLDG_IDS = [1, 2]


def _specs() -> list[SeasonTouSpec]:
    return [
        SeasonTouSpec(
            season=Season(name="winter", months=[1]), base_rate=0.10, peak_hours=PEAK_HOURS, peak_offpeak_ratio=2.0
        ),
        SeasonTouSpec(
            season=Season(name="summer", months=[7]), base_rate=0.20, peak_hours=PEAK_HOURS, peak_offpeak_ratio=2.5
        ),
    ]


def _times() -> pd.DatetimeIndex:
    winter = pd.date_range("2018-01-01", periods=48, freq="h")
    summer = pd.date_range("2018-07-01", periods=48, freq="h")
    return pd.DatetimeIndex(list(winter) + list(summer), name="time")


def _period_map(times: pd.DatetimeIndex) -> pd.Series:
    periods = []
    for ts in times:
        peak = ts.hour in PEAK_HOURS
        if ts.month == 1:
            periods.append(WINTER_PEAK if peak else WINTER_OFFPEAK)
        else:
            periods.append(SUMMER_PEAK if peak else SUMMER_OFFPEAK)
    return pd.Series(periods, index=times, name="energy_period")


def _period_rate() -> pd.Series:
    return pd.Series(
        {WINTER_OFFPEAK: 0.10, WINTER_PEAK: 0.20, SUMMER_OFFPEAK: 0.20, SUMMER_PEAK: 0.50},
        name="rate",
    ).rename_axis("energy_period")


def _loads(times: pd.DatetimeIndex) -> pd.DataFrame:
    """Each building uses its bldg_id in kWh every hour, so period totals are easy to state."""
    index = pd.MultiIndex.from_product([BLDG_IDS, times], names=["bldg_id", "time"])
    kwh = [float(bldg_id) for bldg_id, _ in index]
    return pd.DataFrame({"electricity_net": kwh}, index=index)


def test_reproduce_shift_moves_load_out_of_peak_and_keeps_each_buildings_total() -> None:
    times = _times()
    loads = _loads(times)

    shifted = reproduce_shift(loads, _period_rate(), _period_map(times), _specs(), elasticity=-0.1)

    assert len(shifted) == len(loads)
    assert set(shifted["season"]) == {"winter", "summer"}
    # Only the hours of the season's own months are in each season's rows.
    assert set(shifted.loc[shifted["season"] == "winter", "month"]) == {1}
    assert set(shifted.loc[shifted["season"] == "summer", "month"]) == {7}

    totals = shifted.groupby(["bldg_id", "season"])[["electricity_net_orig", "electricity_net_shifted"]].sum()
    assert totals["electricity_net_shifted"].to_numpy() == pytest.approx(totals["electricity_net_orig"].to_numpy())

    peak = shifted[shifted["hour_of_day"].isin(PEAK_HOURS)]
    assert (peak["electricity_net_shifted"] < peak["electricity_net_orig"]).all()


def test_reproduce_shift_skips_a_season_with_zero_elasticity() -> None:
    times = _times()

    shifted = reproduce_shift(
        _loads(times), _period_rate(), _period_map(times), _specs(), elasticity={"winter": 0.0, "summer": -0.1}
    )

    assert set(shifted["season"]) == {"summer"}
    assert set(shifted["month"]) == {7}


def test_diagnose_season_reports_the_summer_peak_reduction() -> None:
    times = _times()
    summer = _specs()[1]

    result = diagnose_season(
        utility="test",
        season_spec=summer,
        loads_df=_loads(times),
        period_rate=_period_rate(),
        period_map=_period_map(times),
        elasticity=-0.1,
        hp_weights={1: 1.0, 2: 1.0},
        total_weighted_customers=100.0,
        hp_weighted_customers=2.0,
        mc_df=None,
    )

    # Two days of two peak hours, at 1 kWh and 2 kWh per hour: (1 + 2) * 4 = 12 kWh.
    assert result.season == "summer"
    assert result.hp_bldg_count == 2
    assert result.hp_peak_kwh_orig == pytest.approx(12.0)
    # Summer load is 48 h * 3 kWh = 144 kWh, 12 of it at $0.50 and 132 at $0.20,
    # so the equivalent flat rate is (12 * 0.50 + 132 * 0.20) / 144 = 0.225.
    assert result.p_flat == pytest.approx(0.225)
    # Peak demand scales by (0.50 / 0.225) ** -0.1.
    expected_peak = 12.0 * (0.50 / 0.225) ** -0.1
    assert result.hp_peak_kwh_shifted == pytest.approx(expected_peak)
    assert result.peak_reduction_pct == pytest.approx((1 - expected_peak / 12.0) * 100)
