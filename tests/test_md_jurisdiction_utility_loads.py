"""Unit tests for the Maryland-only utility load builder (PJM PEPCO − loss factor × Pepco DC)."""

import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from data.pjm.hourly_demand.build_md_jurisdiction_utility_loads import subtract_jurisdiction

UTC = ZoneInfo("UTC")
TZ = "America/New_York"


def _hours(start_utc: datetime, n: int) -> list[datetime]:
    return [start_utc + timedelta(hours=h) for h in range(n)]


def _pjm(stamps: list[datetime], load: float = 1000.0) -> pl.DataFrame:
    return pl.DataFrame(
        {"timestamp": stamps, "load_mw": [load] * len(stamps), "interpolated": [False] * len(stamps)}
    ).with_columns(pl.col("timestamp").dt.convert_time_zone(TZ))


def _sales(stamps: list[datetime], values: list[float]) -> pl.DataFrame:
    return pl.DataFrame({"timestamp": stamps, "sales_mw": values}).with_columns(
        pl.col("timestamp").dt.convert_time_zone(TZ)
    )


def test_subtracts_loss_adjusted_sales():
    stamps = _hours(datetime(2024, 7, 16, 4, tzinfo=UTC), 3)
    out = subtract_jurisdiction(_pjm(stamps), _sales(stamps, [100.0, 200.0, 300.0]), loss_factor=1.06)
    assert out["load_mw"].to_list() == pytest.approx([894.0, 788.0, 682.0])
    assert out["interpolated"].to_list() == [False, False, False]


def test_fills_one_missing_hour_and_flags_it():
    # Fall back 2024-11-03: EDT 01:00 is 05:00 UTC, EST 01:00 is 06:00 UTC (the hour the portal omits).
    stamps = _hours(datetime(2024, 11, 3, 4, tzinfo=UTC), 4)
    sales = _sales([stamps[0], stamps[1], stamps[3]], [100.0, 110.0, 130.0])
    out = subtract_jurisdiction(_pjm(stamps), sales, loss_factor=1.0)
    assert out["load_mw"].to_list() == pytest.approx([900.0, 890.0, 880.0, 870.0])
    assert out["interpolated"].to_list() == [False, False, True, False]


def test_more_than_one_missing_hour_raises():
    stamps = _hours(datetime(2024, 7, 16, 4, tzinfo=UTC), 4)
    sales = _sales([stamps[0], stamps[3]], [100.0, 100.0])
    with pytest.raises(ValueError, match="have no retail sales"):
        subtract_jurisdiction(_pjm(stamps), sales, loss_factor=1.06)


def test_nonpositive_result_raises():
    stamps = _hours(datetime(2024, 7, 16, 4, tzinfo=UTC), 2)
    with pytest.raises(ValueError, match="nonpositive"):
        subtract_jurisdiction(_pjm(stamps), _sales(stamps, [500.0, 1000.0]), loss_factor=1.06)


def test_keeps_pjm_interpolated_flag():
    stamps = _hours(datetime(2024, 7, 16, 4, tzinfo=UTC), 2)
    pjm = _pjm(stamps).with_columns(pl.Series("interpolated", [True, False]))
    out = subtract_jurisdiction(pjm, _sales(stamps, [100.0, 100.0]), loss_factor=1.06)
    assert out["interpolated"].to_list() == [True, False]
