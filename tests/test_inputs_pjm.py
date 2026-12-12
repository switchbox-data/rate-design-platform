"""Tests for the PJM NITS rate and the PJM load reader."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import polars as pl
import pytest

from utils.data_prep.marginal_costs.inputs import InputContext
from utils.data_prep.marginal_costs.inputs.generic import hive_load
from utils.data_prep.marginal_costs.inputs.pjm import (
    NITS_CSV_PATH,
    compute_blended_nits_rate,
    load_hourly_demand_standard,
    load_nits_rates,
    pjm_hive_load,
    pjm_nits,
)
from utils.data_prep.marginal_costs.supply_utils import build_cairo_8760_timestamps


def test_blended_nits_rate_day_weight() -> None:
    rates = pl.DataFrame(
        {
            "year": [2025, 2025, 2024, 2024],
            "zone": ["BGE", "BGE", "BGE", "BGE"],
            "effective_date": ["2025-01-01", "2025-06-01", "2024-01-01", "2024-06-01"],
            "nits_rate_kw_yr": [10.0, 20.0, 1.0, 4.0],
        }
    )

    assert compute_blended_nits_rate(rates, "BGE", 2025) == pytest.approx((151 * 10 + 214 * 20) / 365)
    assert compute_blended_nits_rate(rates, "BGE", 2024) == pytest.approx((152 * 1 + 214 * 4) / 366)


def test_load_nits_rates_reads_the_committed_csv() -> None:
    rates = load_nits_rates(NITS_CSV_PATH)
    assert {"year", "zone", "effective_date", "nits_rate_kw_yr"} <= set(rates.columns)
    assert rates.height > 0


def test_pjm_nits_blends_the_utility_zone() -> None:
    ctx = InputContext(utility="bge", year=2025, load_year=2025, storage_options={})
    resolved = pjm_nits({"path": str(NITS_CSV_PATH), "year": 2025}, ctx, "annual_cost_kw_year")
    assert resolved.value > 0
    assert resolved.meta["nits_dollar_year"] == 2025
    assert resolved.inputs[0]["role"] == "nits_rates"


def test_pjm_hive_load_fills_a_leading_gap_with_zero(tmp_path: Path) -> None:
    year = 2025
    clock = build_cairo_8760_timestamps(year).with_columns(pl.col("timestamp").cast(pl.Datetime("us")))
    frame = clock.slice(1).with_columns(pl.lit(10.0).alias("load_mw"))
    partition = tmp_path / "utility=bge" / f"year={year}"
    partition.mkdir(parents=True)
    frame.write_parquet(partition / "data.parquet")
    ctx = InputContext(utility="bge", year=year, load_year=year, storage_options={})
    entry = {"path": str(tmp_path), "load_year": year}

    pjm = pjm_hive_load(entry, ctx, "load")
    hive = hive_load(entry, ctx, "load")

    assert pjm.value["load_mw"][0] == 0.0
    assert hive.value["load_mw"][0] == pytest.approx(10.0)
    assert pjm.meta["load_source"] == "pjm_utility"


def _write_aware_year(base: Path, utility: str, year: int, load: pl.Expr | float = 10.0) -> None:
    """One local-year partition stored zone-aware in America/New_York, like the PJM pipeline."""
    ts = pl.datetime_range(
        pl.datetime(year, 1, 1, time_zone="America/New_York"),
        pl.datetime(year, 12, 31, 23, time_zone="America/New_York"),
        "1h",
        eager=True,
    )
    frame = pl.DataFrame({"timestamp": ts}).with_columns(
        (load if isinstance(load, pl.Expr) else pl.lit(load)).cast(pl.Float64).alias("load_mw")
    )
    partition = base / f"utility={utility}" / f"year={year}"
    partition.mkdir(parents=True)
    frame.write_parquet(partition / "data.parquet")


def test_standard_time_loader_moves_an_edt_peak_back_one_hour(tmp_path: Path) -> None:
    """A 17:00 EDT July peak is hour 16 in standard time; a January hour is unchanged."""
    peak = pl.datetime(2025, 7, 15, 17, time_zone="America/New_York")
    winter = pl.datetime(2025, 1, 15, 8, time_zone="America/New_York")
    load = (
        pl.when(pl.col("timestamp") == peak)
        .then(1_000.0)
        .when(pl.col("timestamp") == winter)
        .then(500.0)
        .otherwise(10.0)
    )
    _write_aware_year(tmp_path, "bge", 2025, load)
    frame = load_hourly_demand_standard("bge", 2025, str(tmp_path), "EST")
    assert frame.schema["timestamp"] == pl.Datetime("us")
    assert frame.height == 8760
    top = frame.sort("load_mw", descending=True).head(2)["timestamp"].to_list()
    assert top == [datetime(2025, 7, 15, 16), datetime(2025, 1, 15, 8)]


def test_standard_time_loader_keeps_leap_day_and_own_dates(tmp_path: Path) -> None:
    _write_aware_year(tmp_path, "bge", 2024)
    frame = load_hourly_demand_standard("bge", 2024, str(tmp_path), "EST")
    assert frame.height == 8784
    assert frame["timestamp"].min() == datetime(2024, 1, 1)
    assert frame["timestamp"].max() == datetime(2024, 12, 31, 23)
    assert frame["load_mw"].null_count() == 0


def test_pjm_hive_load_history_years(tmp_path: Path) -> None:
    for year in (2023, 2024, 2025):
        _write_aware_year(tmp_path, "bge", year)
    ctx = InputContext(utility="bge", year=2025, load_year=2025, storage_options={}, state="md")
    resolved = pjm_hive_load({"path": str(tmp_path), "history_years": [2023, 2024, 2025]}, ctx, "load")
    years = resolved.value["timestamp"].dt.year().value_counts().sort("timestamp").rows()
    assert years == [(2023, 8760), (2024, 8784), (2025, 8760)]
    assert resolved.meta == {
        "history_years": [2023, 2024, 2025],
        "load_year": 2025,
        "load_source": "pjm_utility",
        "load_tz": "EST",
    }
    assert len(resolved.inputs) == 3


def test_pjm_hive_load_labels_load_source(tmp_path: Path) -> None:
    """``load_source`` relabels the manifest for another tree with the same layout."""
    _write_aware_year(tmp_path, "pepco", 2025)
    ctx = InputContext(utility="pepco", year=2025, load_year=2025, storage_options={}, state="md")
    entry = {"path": str(tmp_path), "history_years": [2025], "load_source": "pjm_md_jurisdiction"}
    assert pjm_hive_load(entry, ctx, "load").meta["load_source"] == "pjm_md_jurisdiction"
    single = pjm_hive_load({"path": str(tmp_path), "load_year": 2025, "load_source": "x"}, ctx, "load")
    assert single.meta == {"load_year": 2025, "load_source": "x"}


def test_pjm_hive_load_history_needs_state(tmp_path: Path) -> None:
    ctx = InputContext(utility="bge", year=2025, load_year=2025, storage_options={})
    with pytest.raises(ValueError, match="state"):
        pjm_hive_load({"path": str(tmp_path), "history_years": [2025]}, ctx, "load")
