"""Tests for the multi-year top-N probability-of-peak allocation."""

from __future__ import annotations

from datetime import datetime

import numpy as np
import polars as pl
import pytest

from utils.data_prep.marginal_costs.methods.pop_kde import label_hour_types
from utils.data_prep.marginal_costs.methods.top_n_load_share import top_n_load_share
from utils.data_prep.marginal_costs.methods.top_n_pop import probability_of_peak_top_n, top_n_pop


def _year(year: int, seed: int = 0, base: float = 100.0) -> pl.DataFrame:
    ts = pl.datetime_range(datetime(year, 1, 1), datetime(year, 12, 31, 23), "1h", eager=True)
    rng = np.random.default_rng(seed)
    return pl.DataFrame({"timestamp": ts, "load_mw": base + rng.uniform(0, 10, len(ts))})


def _spike(frame: pl.DataFrame, when: datetime, hours: int, level: float) -> pl.DataFrame:
    """Raise ``hours`` consecutive hours from ``when`` far above the rest."""
    end = pl.lit(when) + pl.duration(hours=hours)
    in_window = (pl.col("timestamp") >= pl.lit(when)) & (pl.col("timestamp") < end)
    return frame.with_columns(pl.when(in_window).then(level).otherwise(pl.col("load_mw")).alias("load_mw"))


def _cell(cells: pl.DataFrame, month: int, daytype: str, hour: int) -> float:
    row = cells.filter((pl.col("month") == month) & (pl.col("daytype") == daytype) & (pl.col("hour") == hour))
    return float(row["probability_of_peak"].item())


def test_cells_sum_to_one_and_8760_recovers_annual_cost() -> None:
    load = pl.concat([_year(2023, 1), _year(2024, 2), _year(2025, 3)])
    cells = probability_of_peak_top_n(load, 150)
    assert cells.height == 576
    assert float(cells["probability_of_peak"].sum()) == pytest.approx(1.0)
    out = top_n_pop(load, 57.74, 150, 2025, output_column="bulk_tx_cost_enduse")
    assert out.height == 8760
    assert out.columns == ["timestamp", "bulk_tx_cost_enduse"]
    assert out.schema["timestamp"] == pl.Datetime("us")
    assert float(out["bulk_tx_cost_enduse"].sum()) == pytest.approx(57.74)


def test_one_year_matches_plain_top_n_by_cell() -> None:
    load = _year(2025, 7)
    cells = probability_of_peak_top_n(load, 50)
    plain = label_hour_types(top_n_load_share(load, 1.0, 50, output_column="share"))
    expected = plain.group_by("month", "daytype", "hour").agg(pl.col("share").sum())
    for month, daytype, hour, share in expected.filter(pl.col("share") > 0).iter_rows():
        assert _cell(cells, month, daytype, hour) == pytest.approx(share)


def test_each_year_counts_equally_whatever_its_load_level() -> None:
    # Weekday spikes: 2023-07-12, 2024-01-17 and 2025-08-13 are Wednesdays.
    y2023 = _spike(_year(2023, 1), datetime(2023, 7, 12, 16), 1, 1_000.0)
    y2024 = _spike(_year(2024, 2), datetime(2024, 1, 17, 7), 1, 100_000.0)  # extreme year
    y2025 = _spike(_year(2025, 3), datetime(2025, 8, 13, 17), 1, 1_000.0)
    cells = probability_of_peak_top_n(pl.concat([y2023, y2024, y2025]), 1)
    assert _cell(cells, 7, "weekday", 16) == pytest.approx(1 / 3)
    assert _cell(cells, 1, "weekday", 7) == pytest.approx(1 / 3)
    assert _cell(cells, 8, "weekday", 17) == pytest.approx(1 / 3)


def test_leap_year_history_on_a_non_leap_calendar() -> None:
    load = _spike(_year(2024, 4), datetime(2024, 2, 29, 12), 1, 1_000.0)
    out = top_n_pop(load, 10.0, 1, 2025)
    assert out.height == 8760
    assert float(out["mc_total_per_kwh"].sum()) == pytest.approx(10.0)
    # Feb 29 2024 is a Thursday: its share lands on the 19 February 2025 weekdays
    # (20 weekdays less Presidents' Day, Feb 17).
    feb_noon = out.filter((pl.col("timestamp").dt.month() == 2) & (pl.col("timestamp").dt.hour() == 12))
    assert int((feb_noon["mc_total_per_kwh"] > 0).sum()) == 19


def test_holidays_count_as_weekend() -> None:
    # 2025-07-04 is a Friday and a federal holiday.
    load = _spike(_year(2025, 5), datetime(2025, 7, 4, 15), 1, 1_000.0)
    cells = probability_of_peak_top_n(load, 1)
    assert _cell(cells, 7, "weekend_holiday", 15) == pytest.approx(1.0)
    assert _cell(cells, 7, "weekday", 15) == 0.0


def test_rejects_zone_aware_and_short_or_duplicated_load() -> None:
    load = _year(2025)
    with pytest.raises(ValueError, match="tz-aware"):
        probability_of_peak_top_n(load.with_columns(pl.col("timestamp").dt.replace_time_zone("EST")), 10)
    with pytest.raises(ValueError, match="at least"):
        probability_of_peak_top_n(load.head(8000), 10)
    with pytest.raises(ValueError, match="duplicate"):
        probability_of_peak_top_n(pl.concat([load, load.head(1)]), 10)
