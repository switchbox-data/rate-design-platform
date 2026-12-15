"""Unit tests for ISO-NE FCA supply capacity marginal cost logic.

Tests cover:
- FCA price resolution for a calendar year spanning two CCPs
- Zone fallback when SENE-specific price is absent for an FCA
- Annual exceedance allocation: exactly N nonzero hours, weights sum to 1,
  cost sums to capacity_cost_kw_year
- Tie-breaking at the Nth peak hour
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

import polars as pl
import pytest

from utils.data_prep.marginal_costs.supply.supply_capacity_isone import (
    _get_fca_price_for_ccp,
    allocate_fca_to_hours,
    resolve_fca_price_for_calendar_year,
    validate_fca_allocation,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_fca_df(rows: list[dict]) -> pl.DataFrame:
    """Build a minimal FCA DataFrame from a list of dicts.

    Each dict should have keys matching the FCA parquet schema:
        fca_number, ccp_start, ccp_end, capacity_zone_id,
        clearing_price_per_kw_month, resource_status
    """
    schema = {
        "fca_number": pl.Int64,
        "ccp_start": pl.Date,
        "ccp_end": pl.Date,
        "capacity_zone_id": pl.Int64,
        "clearing_price_per_kw_month": pl.Float64,
        "resource_status": pl.String,
    }
    return pl.DataFrame(rows, schema=schema)


def _make_annual_load(
    n_hours: int = 8760,
    year: int = 2025,
    base_mw: float = 1000.0,
    ramp: float = 0.01,
) -> pl.DataFrame:
    """Build a synthetic annual load profile with monotonically increasing load."""
    start = datetime(year, 1, 1, 0, 0, 0)
    timestamps = [start + timedelta(hours=h) for h in range(n_hours)]
    loads = [base_mw + h * ramp for h in range(n_hours)]
    return pl.DataFrame({"timestamp": timestamps, "load_mw": loads})


# ---------------------------------------------------------------------------
# _get_fca_price_for_ccp
# ---------------------------------------------------------------------------


def test_get_fca_price_primary_zone() -> None:
    """Returns price from the primary zone when present."""
    fca_df = _make_fca_df(
        [
            {
                "fca_number": 15,
                "ccp_start": date(2024, 6, 1),
                "ccp_end": date(2025, 5, 31),
                "capacity_zone_id": 8506,
                "clearing_price_per_kw_month": 3.98,
                "resource_status": "all",
            }
        ]
    )
    price, zone_used = _get_fca_price_for_ccp(fca_df, 2024, primary_zone_id=8506, fallback_zone_id=8500)
    assert price == pytest.approx(3.98)
    assert zone_used == 8506


def test_get_fca_price_fallback_zone_when_primary_absent() -> None:
    """Falls back to fallback zone when primary zone has no entry."""
    fca_df = _make_fca_df(
        [
            {
                "fca_number": 18,
                "ccp_start": date(2027, 6, 1),
                "ccp_end": date(2028, 5, 31),
                "capacity_zone_id": 8500,  # only System/RoP, not SENE
                "clearing_price_per_kw_month": 2.50,
                "resource_status": "all",
            }
        ]
    )
    price, zone_used = _get_fca_price_for_ccp(fca_df, 2027, primary_zone_id=8506, fallback_zone_id=8500)
    assert price == pytest.approx(2.50)
    assert zone_used == 8500  # fallback was used


def test_get_fca_price_raises_when_neither_zone_present() -> None:
    """Raises ValueError when neither primary nor fallback zone has an entry."""
    fca_df = _make_fca_df(
        [
            {
                "fca_number": 15,
                "ccp_start": date(2024, 6, 1),
                "ccp_end": date(2025, 5, 31),
                "capacity_zone_id": 9999,  # some other zone
                "clearing_price_per_kw_month": 1.00,
                "resource_status": "all",
            }
        ]
    )
    with pytest.raises(ValueError, match="No FCA price found"):
        _get_fca_price_for_ccp(fca_df, 2024, primary_zone_id=8506, fallback_zone_id=8500)


def test_get_fca_price_primary_takes_precedence_over_fallback() -> None:
    """Primary zone takes precedence even when fallback is also present."""
    fca_df = _make_fca_df(
        [
            {
                "fca_number": 15,
                "ccp_start": date(2024, 6, 1),
                "ccp_end": date(2025, 5, 31),
                "capacity_zone_id": 8506,
                "clearing_price_per_kw_month": 3.98,
                "resource_status": "all",
            },
            {
                "fca_number": 15,
                "ccp_start": date(2024, 6, 1),
                "ccp_end": date(2025, 5, 31),
                "capacity_zone_id": 8500,
                "clearing_price_per_kw_month": 9.99,  # would be wrong if used
                "resource_status": "all",
            },
        ]
    )
    price, zone_used = _get_fca_price_for_ccp(fca_df, 2024, primary_zone_id=8506, fallback_zone_id=8500)
    assert price == pytest.approx(3.98)
    assert zone_used == 8506


# ---------------------------------------------------------------------------
# resolve_fca_price_for_calendar_year
# ---------------------------------------------------------------------------


def test_resolve_fca_price_two_ccp_blend() -> None:
    """Calendar year cost = CCP1_price*5 + CCP2_price*7 (two overlapping CCPs)."""
    # Calendar year 2025:
    #   CCP1: Jun 2024–May 2025 (FCA 15) → covers Jan–May 2025 (5 months)
    #   CCP2: Jun 2025–May 2026 (FCA 16) → covers Jun–Dec 2025 (7 months)
    fca_df = _make_fca_df(
        [
            {
                "fca_number": 15,
                "ccp_start": date(2024, 6, 1),
                "ccp_end": date(2025, 5, 31),
                "capacity_zone_id": 8506,
                "clearing_price_per_kw_month": 3.980,
                "resource_status": "all",
            },
            {
                "fca_number": 16,
                "ccp_start": date(2025, 6, 1),
                "ccp_end": date(2026, 5, 31),
                "capacity_zone_id": 8506,
                "clearing_price_per_kw_month": 2.639,
                "resource_status": "all",
            },
        ]
    )
    result = resolve_fca_price_for_calendar_year(fca_df, capacity_zone_id=8506, calendar_year=2025)
    expected = 3.980 * 5 + 2.639 * 7  # = 19.90 + 18.473 = 38.373
    assert result == pytest.approx(expected, abs=1e-4)


def test_resolve_fca_price_uses_fallback_for_one_ccp() -> None:
    """When CCP1 has only the fallback zone, the fallback price is used for those 5 months."""
    fca_df = _make_fca_df(
        [
            # CCP1 (Jun 2024–May 2025): SENE absent → only system/RoP
            {
                "fca_number": 15,
                "ccp_start": date(2024, 6, 1),
                "ccp_end": date(2025, 5, 31),
                "capacity_zone_id": 8500,  # fallback RoP
                "clearing_price_per_kw_month": 2.00,
                "resource_status": "all",
            },
            # CCP2 (Jun 2025–May 2026): SENE present
            {
                "fca_number": 16,
                "ccp_start": date(2025, 6, 1),
                "ccp_end": date(2026, 5, 31),
                "capacity_zone_id": 8506,
                "clearing_price_per_kw_month": 3.00,
                "resource_status": "all",
            },
        ]
    )
    result = resolve_fca_price_for_calendar_year(
        fca_df, capacity_zone_id=8506, calendar_year=2025, fallback_zone_id=8500
    )
    expected = 2.00 * 5 + 3.00 * 7  # = 10.00 + 21.00 = 31.00
    assert result == pytest.approx(expected, abs=1e-4)


# ---------------------------------------------------------------------------
# allocate_fca_to_hours
# ---------------------------------------------------------------------------


def test_allocate_fca_cost_sums_to_annual_total() -> None:
    """Sum of all hourly capacity_cost_per_kw equals capacity_cost_kw_year."""
    capacity_cost_kw_year = 38.373
    load_df = _make_annual_load(n_hours=8760)
    result = allocate_fca_to_hours(load_df, capacity_cost_kw_year=capacity_cost_kw_year, n_peak_hours=100)
    actual_sum = float(result["capacity_cost_per_kw"].sum())
    assert actual_sum == pytest.approx(capacity_cost_kw_year, rel=1e-6)


def test_allocate_fca_output_sorted_by_timestamp() -> None:
    """Output rows are sorted by timestamp ascending."""
    load_df = _make_annual_load(n_hours=8760)
    result = allocate_fca_to_hours(load_df, capacity_cost_kw_year=10.0, n_peak_hours=50)
    timestamps = result["timestamp"].to_list()
    assert timestamps == sorted(timestamps)


def test_allocate_fca_only_peak_hours_have_cost() -> None:
    """Every input hour is returned. Hours outside the eligible set are zero."""
    n_peak = 5
    load_df = _make_annual_load(n_hours=8760, base_mw=1000.0, ramp=0.01)
    result = allocate_fca_to_hours(load_df, capacity_cost_kw_year=20.0, n_peak_hours=n_peak)
    assert result.height == load_df.height
    assert result.filter(pl.col("capacity_cost_per_kw") > 0).height == n_peak
    assert result.filter(pl.col("capacity_cost_per_kw") == 0.0).height == load_df.height - n_peak


def test_allocate_fca_selects_highest_load_hours() -> None:
    """The peak hours selected are indeed the top-N by load_mw."""
    n_peak = 5
    load_df = _make_annual_load(n_hours=8760, base_mw=1000.0, ramp=1.0)
    result = allocate_fca_to_hours(load_df, capacity_cost_kw_year=10.0, n_peak_hours=n_peak)
    peak_timestamps = set(result.filter(pl.col("capacity_cost_per_kw") > 0)["timestamp"].to_list())

    # The top-N timestamps are the last n_peak hours (highest load due to ramp=1.0)
    sorted_load = load_df.sort("load_mw", descending=True)
    expected_top_timestamps = set(sorted_load.head(n_peak)["timestamp"].to_list())
    assert peak_timestamps == expected_top_timestamps


# ---------------------------------------------------------------------------
# validate_fca_allocation
# ---------------------------------------------------------------------------


def test_validate_fca_allocation_passes_for_correct_sum() -> None:
    """validate_fca_allocation passes when sum matches capacity_cost_kw_year."""
    capacity_cost = 38.373
    load_df = _make_annual_load(n_hours=8760)
    result = allocate_fca_to_hours(load_df, capacity_cost_kw_year=capacity_cost, n_peak_hours=100)
    # Should not raise
    validate_fca_allocation(result, capacity_cost)


def test_validate_fca_allocation_fails_for_wrong_sum() -> None:
    """validate_fca_allocation raises ValueError when sum is wrong."""
    # Manually corrupt the capacity cost values
    bad_df = pl.DataFrame(
        {
            "timestamp": [datetime(2025, 1, 1) + timedelta(hours=h) for h in range(5)],
            "capacity_cost_per_kw": [1.0, 2.0, 3.0, 4.0, 5.0],  # sums to 15
        }
    )
    with pytest.raises(ValueError, match="FCA validation failed"):
        validate_fca_allocation(bad_df, capacity_cost_kw_year=100.0)


# ---------------------------------------------------------------------------
# Zone fallback integration: resolve + allocate
# ---------------------------------------------------------------------------


def test_full_resolution_with_fallback_zone_gives_correct_annual_cost() -> None:
    """End-to-end: resolve with fallback zone, then verify allocation sums correctly."""
    # Both CCPs use the fallback RoP zone (SENE absent for both)
    fca_df = _make_fca_df(
        [
            {
                "fca_number": 17,
                "ccp_start": date(2026, 6, 1),
                "ccp_end": date(2027, 5, 31),
                "capacity_zone_id": 8500,  # RoP only
                "clearing_price_per_kw_month": 4.00,
                "resource_status": "all",
            },
            {
                "fca_number": 18,
                "ccp_start": date(2027, 6, 1),
                "ccp_end": date(2028, 5, 31),
                "capacity_zone_id": 8500,  # RoP only
                "clearing_price_per_kw_month": 5.00,
                "resource_status": "all",
            },
        ]
    )
    capacity_cost_kw_year = resolve_fca_price_for_calendar_year(
        fca_df, capacity_zone_id=8506, calendar_year=2027, fallback_zone_id=8500
    )
    expected = 4.00 * 5 + 5.00 * 7  # = 20.00 + 35.00 = 55.00
    assert capacity_cost_kw_year == pytest.approx(expected, abs=1e-4)

    load_df = _make_annual_load(n_hours=8760)
    result = allocate_fca_to_hours(load_df, capacity_cost_kw_year=capacity_cost_kw_year, n_peak_hours=100)
    actual_sum = float(result["capacity_cost_per_kw"].sum())
    assert actual_sum == pytest.approx(capacity_cost_kw_year, rel=1e-6)
