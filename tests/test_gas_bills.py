"""Unit tests for post-hoc gas bill calculation.

Uses synthetic data — no S3, no real data, runs in milliseconds.
"""

from __future__ import annotations

import math

import polars as pl
import pytest

from utils.post.gas_bills import (
    GAS_CONSUMPTION_COL,
    _normalize_tariff_json,
    build_fixed_charge_table,
    build_rate_table,
    compute_gas_bills,
)
from utils.post.io import ANNUAL_MONTH, BLDG_ID

# ---------------------------------------------------------------------------
# Tariff fixtures
# ---------------------------------------------------------------------------


def _make_tiered_tariff(
    *,
    fixed: float = 20.0,
    periods: list[list[dict]],
    schedule_map: dict[int, int],
) -> dict:
    """Build a minimal URDB-like gas tariff dict.

    *periods*: list of period definitions, each a list of tier dicts with
      ``rate`` and optionally ``max``.
    *schedule_map*: month (0-based) → period index.
    """
    schedule = [[schedule_map.get(m, 0)] * 24 for m in range(12)]
    return {
        "energyratestructure": periods,
        "energyweekdayschedule": schedule,
        "energyweekendschedule": schedule,
        "fixedchargefirstmeter": fixed,
        "fixedchargeunits": "$/month",
    }


def _make_null_tariff() -> dict:
    schedule = [[0] * 24 for _ in range(12)]
    return {
        "energyratestructure": [[{"rate": 0.0, "unit": "kWh"}]],
        "energyweekdayschedule": schedule,
        "energyweekendschedule": schedule,
        "fixedchargefirstmeter": 0.0,
        "fixedchargeunits": "$/month",
    }


def _make_flat_tariff(rate: float = 0.08, fixed: float = 15.0) -> dict:
    """Single-tier flat rate for all months (RI-style)."""
    schedule_map = dict.fromkeys(range(12), 0)
    return _make_tiered_tariff(
        fixed=fixed,
        periods=[[{"rate": rate, "unit": "kWh"}]],
        schedule_map=schedule_map,
    )


@pytest.fixture()
def two_tier_tariff() -> dict[str, dict]:
    """Two periods: winter (months 1-3, 10-12) and summer (months 4-9).

    Winter: 2 tiers — first 100 kWh at $0.05, rest at $0.10.
    Summer: 2 tiers — first 100 kWh at $0.04, rest at $0.08.
    """
    winter_period = [
        {"rate": 0.05, "unit": "kWh", "max": 100},
        {"rate": 0.10, "unit": "kWh"},
    ]
    summer_period = [
        {"rate": 0.04, "unit": "kWh", "max": 100},
        {"rate": 0.08, "unit": "kWh"},
    ]
    schedule_map = {
        0: 0,
        1: 0,
        2: 0,  # Jan-Mar → winter (period 0)
        3: 1,
        4: 1,
        5: 1,
        6: 1,
        7: 1,
        8: 1,  # Apr-Sep → summer (period 1)
        9: 0,
        10: 0,
        11: 0,  # Oct-Dec → winter (period 0)
    }
    tariff = _make_tiered_tariff(
        fixed=20.0,
        periods=[winter_period, summer_period],
        schedule_map=schedule_map,
    )
    return {"two_tier": tariff, "null_gas_tariff": _make_null_tariff()}


@pytest.fixture()
def flat_tariff() -> dict[str, dict]:
    return {
        "flat_gas": _make_flat_tariff(rate=0.08, fixed=15.0),
        "null_gas_tariff": _make_null_tariff(),
    }


# ---------------------------------------------------------------------------
# Synthetic load data
# ---------------------------------------------------------------------------


def _make_load_curves(bldg_ids: list[int], monthly_kwh: float) -> pl.LazyFrame:
    """Build a synthetic load_curve_monthly LazyFrame (12 rows per building)."""
    rows = [{BLDG_ID: bid, "month": m, GAS_CONSUMPTION_COL: monthly_kwh} for bid in bldg_ids for m in range(1, 13)]
    return pl.DataFrame(
        rows,
        schema={
            BLDG_ID: pl.Int64,
            "month": pl.Int8,
            GAS_CONSUMPTION_COL: pl.Float64,
        },
    ).lazy()


# ---------------------------------------------------------------------------
# Tests: build_rate_table
# ---------------------------------------------------------------------------


class TestBuildRateTable:
    def test_tiered_structure(self, two_tier_tariff: dict[str, dict]) -> None:
        rt = build_rate_table(two_tier_tariff)

        # Two tariffs × 12 months; two_tier has 2 tiers/month, null has 1 tier/month
        assert rt.height == 2 * 12 + 1 * 12

        # Check winter month (Jan=1) for two_tier
        jan = rt.filter((pl.col("tariff_key") == "two_tier") & (pl.col("month") == 1)).sort("tier")
        assert jan.height == 2
        assert jan["tier_floor_kwh"][0] == 0.0
        assert jan["tier_ceiling_kwh"][0] == 100.0
        assert jan["rate_per_kwh"][0] == pytest.approx(0.05)
        assert jan["tier_floor_kwh"][1] == 100.0
        assert math.isinf(jan["tier_ceiling_kwh"][1])
        assert jan["rate_per_kwh"][1] == pytest.approx(0.10)

    def test_summer_period(self, two_tier_tariff: dict[str, dict]) -> None:
        rt = build_rate_table(two_tier_tariff)
        jun = rt.filter((pl.col("tariff_key") == "two_tier") & (pl.col("month") == 6)).sort("tier")
        assert jun["rate_per_kwh"][0] == pytest.approx(0.04)
        assert jun["rate_per_kwh"][1] == pytest.approx(0.08)

    def test_null_tariff_zero_rate(self, two_tier_tariff: dict[str, dict]) -> None:
        rt = build_rate_table(two_tier_tariff)
        null_rows = rt.filter(pl.col("tariff_key") == "null_gas_tariff")
        assert null_rows.height == 12
        assert (null_rows["rate_per_kwh"] == 0.0).all()


class TestBuildFixedChargeTable:
    def test_values(self, two_tier_tariff: dict[str, dict]) -> None:
        fc = build_fixed_charge_table(two_tier_tariff)
        fc_dict = {r["tariff_key"]: r["gas_fixed_charge"] for r in fc.iter_rows(named=True)}
        assert fc_dict["two_tier"] == pytest.approx(20.0)
        assert fc_dict["null_gas_tariff"] == pytest.approx(0.0)


# ---------------------------------------------------------------------------
# Tests: compute_gas_bills
# ---------------------------------------------------------------------------


class TestComputeGasBills:
    def test_tiered_bill_calculation(self, two_tier_tariff: dict[str, dict]) -> None:
        """150 kWh/month in winter: first 100 at $0.05 + next 50 at $0.10 = $10/month."""
        rt = build_rate_table(two_tier_tariff)
        fc = build_fixed_charge_table(two_tier_tariff)
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["two_tier"]})
        lc = _make_load_curves([1], monthly_kwh=150.0)

        result = compute_gas_bills(lc, tariff_map, rt, fc).collect()

        assert result.height == 13  # 12 months + Annual

        # January (winter): 100 * 0.05 + 50 * 0.10 = 10.0
        jan = result.filter(pl.col("month") == "Jan")
        assert jan["gas_volumetric_bill"][0] == pytest.approx(10.0)
        assert jan["gas_fixed_charge"][0] == pytest.approx(20.0)
        assert jan["gas_total_bill"][0] == pytest.approx(30.0)

        # June (summer): 100 * 0.04 + 50 * 0.08 = 8.0
        jun = result.filter(pl.col("month") == "Jun")
        assert jun["gas_volumetric_bill"][0] == pytest.approx(8.0)
        assert jun["gas_total_bill"][0] == pytest.approx(28.0)

        # Annual: 6 winter months * 30 + 6 summer months * 28 = 180 + 168 = 348
        annual = result.filter(pl.col("month") == ANNUAL_MONTH)
        assert annual["gas_total_bill"][0] == pytest.approx(348.0)
        assert annual["gas_fixed_charge"][0] == pytest.approx(240.0)  # 12 * 20
        assert annual["gas_volumetric_bill"][0] == pytest.approx(108.0)  # 6*10 + 6*8

    def test_flat_tariff(self, flat_tariff: dict[str, dict]) -> None:
        """200 kWh/month at flat $0.08 + $15 fixed = $31/month."""
        rt = build_rate_table(flat_tariff)
        fc = build_fixed_charge_table(flat_tariff)
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["flat_gas"]})
        lc = _make_load_curves([1], monthly_kwh=200.0)

        result = compute_gas_bills(lc, tariff_map, rt, fc).collect()

        jan = result.filter(pl.col("month") == "Jan")
        assert jan["gas_volumetric_bill"][0] == pytest.approx(16.0)
        assert jan["gas_fixed_charge"][0] == pytest.approx(15.0)
        assert jan["gas_total_bill"][0] == pytest.approx(31.0)

        annual = result.filter(pl.col("month") == ANNUAL_MONTH)
        assert annual["gas_total_bill"][0] == pytest.approx(12 * 31.0)

    def test_null_gas_tariff_zero_bill(self, two_tier_tariff: dict[str, dict]) -> None:
        """Buildings with null_gas_tariff get zero gas bills."""
        rt = build_rate_table(two_tier_tariff)
        fc = build_fixed_charge_table(two_tier_tariff)
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["null_gas_tariff"]})
        lc = _make_load_curves([1], monthly_kwh=500.0)

        result = compute_gas_bills(lc, tariff_map, rt, fc).collect()

        assert (result["gas_total_bill"] == 0.0).all()
        assert (result["gas_fixed_charge"] == 0.0).all()
        assert (result["gas_volumetric_bill"] == 0.0).all()

    def test_consumption_below_first_tier(self, two_tier_tariff: dict[str, dict]) -> None:
        """50 kWh/month in winter: all in tier 1 at $0.05 = $2.50."""
        rt = build_rate_table(two_tier_tariff)
        fc = build_fixed_charge_table(two_tier_tariff)
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["two_tier"]})
        lc = _make_load_curves([1], monthly_kwh=50.0)

        result = compute_gas_bills(lc, tariff_map, rt, fc).collect()
        jan = result.filter(pl.col("month") == "Jan")
        assert jan["gas_volumetric_bill"][0] == pytest.approx(2.5)

    def test_multiple_buildings(self, two_tier_tariff: dict[str, dict]) -> None:
        """Multiple buildings with different tariffs."""
        rt = build_rate_table(two_tier_tariff)
        fc = build_fixed_charge_table(two_tier_tariff)
        tariff_map = pl.DataFrame(
            {
                BLDG_ID: [1, 2],
                "tariff_key": ["two_tier", "null_gas_tariff"],
            }
        )
        lc = _make_load_curves([1, 2], monthly_kwh=150.0)

        result = compute_gas_bills(lc, tariff_map, rt, fc).collect()
        assert result.height == 26  # 2 buildings * 13 rows

        # Building 1, 150 kWh/month: winter 100*0.05 + 50*0.10 = $10 x 6 months,
        # summer 100*0.04 + 50*0.08 = $8 x 6 months, plus $20 x 12 fixed = $348.
        b1_annual = result.filter((pl.col(BLDG_ID) == 1) & (pl.col("month") == ANNUAL_MONTH))
        assert b1_annual["gas_total_bill"][0] == pytest.approx(348.0)

        # Building 2 has zero bills
        b2 = result.filter(pl.col(BLDG_ID) == 2)
        assert (b2["gas_total_bill"] == 0.0).all()

    def test_zero_consumption(self, flat_tariff: dict[str, dict]) -> None:
        """Zero gas consumption still pays fixed charge."""
        rt = build_rate_table(flat_tariff)
        fc = build_fixed_charge_table(flat_tariff)
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["flat_gas"]})
        lc = _make_load_curves([1], monthly_kwh=0.0)

        result = compute_gas_bills(lc, tariff_map, rt, fc).collect()
        jan = result.filter(pl.col("month") == "Jan")
        assert jan["gas_volumetric_bill"][0] == pytest.approx(0.0)
        assert jan["gas_fixed_charge"][0] == pytest.approx(15.0)
        assert jan["gas_total_bill"][0] == pytest.approx(15.0)


# ---------------------------------------------------------------------------
# Tests: _normalize_tariff_json
# ---------------------------------------------------------------------------


class TestNormalizeTariffJson:
    def test_items_wrapper(self) -> None:
        raw = {"items": [{"energyratestructure": [[{"rate": 0.05}]]}]}
        result = _normalize_tariff_json(raw)
        assert "energyratestructure" in result
        assert "items" not in result

    def test_top_level(self) -> None:
        raw = {"energyratestructure": [[{"rate": 0.05}]]}
        result = _normalize_tariff_json(raw)
        assert result is raw


# ---------------------------------------------------------------------------
# Tests: customer baseline excess charge (utils.bills.gas_bills)
# ---------------------------------------------------------------------------

_WINTER = (10, 11, 12, 1, 2, 3, 4, 5)
_MONTH_STR = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
_DAYS = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]


def _with_baseline_excess(tariff: dict, rate: float = 0.01) -> dict:
    """*tariff* plus a charge on October-May use above the June-September baseline."""
    return tariff | {
        "customer_baseline_excess_charge": {
            "name": "Balancing Charge",
            "baseline_months": [6, 7, 8, 9],
            "rate_unit": "$/kWh",
            "rate_by_month": {str(m): rate for m in _WINTER},
        }
    }


def _seasonal_load_curves(use_by_bldg: dict[int, tuple[float, float]], months: range = range(1, 13)) -> pl.LazyFrame:
    """Monthly gas use from ``{bldg_id: (kWh per summer day, kWh per winter day)}``, summer = June-September."""
    rows = [
        {BLDG_ID: bid, "month": m, GAS_CONSUMPTION_COL: (summer if 6 <= m <= 9 else winter) * _DAYS[m - 1]}
        for bid, (summer, winter) in use_by_bldg.items()
        for m in months
    ]
    return pl.DataFrame(rows, schema={BLDG_ID: pl.Int64, "month": pl.Int8, GAS_CONSUMPTION_COL: pl.Float64}).lazy()


def _bills(lc: pl.LazyFrame, tariff_map: pl.DataFrame, tariffs: dict[str, dict], *, pass_tariffs: bool) -> pl.DataFrame:
    return (
        compute_gas_bills(
            lc,
            tariff_map,
            build_rate_table(tariffs),
            build_fixed_charge_table(tariffs),
            tariffs if pass_tariffs else None,
        )
        .collect()
        .sort(BLDG_ID, "month")
    )


class TestBaselineExcessCharge:
    def test_tariffs_without_the_charge_are_billed_exactly_as_before(self, two_tier_tariff, flat_tariff):
        """Passing the tariff JSONs changes nothing when none of them has the charge."""
        tariffs = {**two_tier_tariff, **flat_tariff}
        lc = _seasonal_load_curves({1: (1.0, 10.0), 2: (3.0, 3.0), 3: (0.0, 0.0)})
        tariff_map = pl.DataFrame({BLDG_ID: [1, 2, 3], "tariff_key": ["two_tier", "flat_gas", "null_gas_tariff"]})

        without = _bills(lc, tariff_map, tariffs, pass_tariffs=False)
        with_tariffs = _bills(lc, tariff_map, tariffs, pass_tariffs=True)

        assert with_tariffs.equals(without)
        assert without.height == 3 * 13

    def test_charge_is_added_to_the_volumetric_bill(self):
        """1 kWh a day in summer, 5 in winter, $0.08/kWh, $0.01/kWh on the winter excess."""
        tariffs = {"charged": _with_baseline_excess(_make_flat_tariff(rate=0.08, fixed=15.0))}
        lc = _seasonal_load_curves({1: (1.0, 5.0)})
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["charged"]})

        result = _bills(lc, tariff_map, tariffs, pass_tariffs=True)

        jan = result.filter(pl.col("month") == "Jan")
        # 155 kWh at $0.08, plus (155 - 31) kWh above baseline at $0.01
        assert jan["gas_volumetric_bill"][0] == pytest.approx(155 * 0.08 + 124 * 0.01)
        assert jan["gas_fixed_charge"][0] == pytest.approx(15.0)
        assert jan["gas_total_bill"][0] == pytest.approx(15.0 + 155 * 0.08 + 124 * 0.01)

        jul = result.filter(pl.col("month") == "Jul")
        assert jul["gas_volumetric_bill"][0] == pytest.approx(31 * 0.08)  # baseline months are not charged

        winter_days = 365 - 122
        annual = result.filter(pl.col("month") == ANNUAL_MONTH)
        assert annual["gas_volumetric_bill"][0] == pytest.approx(
            (122 + 5 * winter_days) * 0.08 + 4 * winter_days * 0.01
        )
        assert annual["gas_total_bill"][0] == pytest.approx(
            annual["gas_fixed_charge"][0] + annual["gas_volumetric_bill"][0]
        )
        assert result.height == 13

    def test_total_is_fixed_plus_volumetric_in_every_row(self):
        tariffs = {"charged": _with_baseline_excess(_make_flat_tariff()), "null_gas_tariff": _make_null_tariff()}
        lc = _seasonal_load_curves({1: (1.0, 5.0), 2: (2.0, 2.0), 3: (0.0, 0.0)})
        tariff_map = pl.DataFrame({BLDG_ID: [1, 2, 3], "tariff_key": ["charged", "charged", "null_gas_tariff"]})

        result = _bills(lc, tariff_map, tariffs, pass_tariffs=True)

        diff = (result["gas_total_bill"] - result["gas_fixed_charge"] - result["gas_volumetric_bill"]).abs()
        assert diff.max() == pytest.approx(0.0, abs=1e-9)
        assert result.null_count().sum_horizontal().item() == 0

    def test_only_buildings_on_the_charged_tariff_change(self, flat_tariff):
        """The same use on a tariff without the charge, and on the null tariff, is billed as before."""
        base = _make_flat_tariff(rate=0.08, fixed=15.0)
        tariffs = {**flat_tariff, "charged": _with_baseline_excess(base)}
        lc = _seasonal_load_curves({1: (1.0, 5.0), 2: (1.0, 5.0), 3: (1.0, 5.0)})
        tariff_map = pl.DataFrame({BLDG_ID: [1, 2, 3], "tariff_key": ["charged", "flat_gas", "null_gas_tariff"]})

        without = _bills(lc, tariff_map, tariffs, pass_tariffs=False)
        with_charge = _bills(lc, tariff_map, tariffs, pass_tariffs=True)

        others = pl.col(BLDG_ID) != 1
        assert with_charge.filter(others).equals(without.filter(others))
        added = with_charge.filter(~others)["gas_total_bill"] - without.filter(~others)["gas_total_bill"]
        monthly_excess = [0.0 if 6 <= m <= 9 else 4.0 * d * 0.01 for m, d in zip(range(1, 13), _DAYS, strict=True)]
        by_month = dict(zip(with_charge.filter(~others)["month"].to_list(), added.to_list(), strict=True))
        for name, expected in zip(_MONTH_STR, monthly_excess, strict=True):
            assert by_month[name] == pytest.approx(expected)
        assert by_month[ANNUAL_MONTH] == pytest.approx(sum(monthly_excess))

    def test_charge_stacks_on_tiered_rates(self, two_tier_tariff):
        """Tiers price the month's use; the charge is on use above the building's own baseline."""
        tariffs = {"charged": _with_baseline_excess(two_tier_tariff["two_tier"])}
        lc = _seasonal_load_curves({1: (1.0, 5.0)})
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["charged"]})

        jan = _bills(lc, tariff_map, tariffs, pass_tariffs=True).filter(pl.col("month") == "Jan")

        # Winter tiers: first 100 kWh at $0.05, the next 55 at $0.10
        assert jan["gas_volumetric_bill"][0] == pytest.approx(100 * 0.05 + 55 * 0.10 + 124 * 0.01)

    def test_missing_baseline_month_gives_a_null_bill_not_a_wrong_one(self):
        tariffs = {"charged": _with_baseline_excess(_make_flat_tariff())}
        lc = _seasonal_load_curves({1: (1.0, 5.0)}, months=range(1, 9))  # January-August: no September
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["charged"]})

        result = _bills(lc, tariff_map, tariffs, pass_tariffs=True)

        jan = result.filter(pl.col("month") == "Jan")
        assert jan["gas_volumetric_bill"][0] is None
        assert jan["gas_total_bill"][0] is None
        jul = result.filter(pl.col("month") == "Jul")
        assert jul["gas_total_bill"][0] is not None

    def test_month_column_can_be_any_integer_type(self):
        tariffs = {"charged": _with_baseline_excess(_make_flat_tariff(rate=0.08, fixed=15.0))}
        lc = _seasonal_load_curves({1: (1.0, 5.0)}).with_columns(pl.col("month").cast(pl.Int64))
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["charged"]})

        jan = _bills(lc, tariff_map, tariffs, pass_tariffs=True).filter(pl.col("month") == "Jan")

        assert jan["gas_volumetric_bill"][0] == pytest.approx(155 * 0.08 + 124 * 0.01)

    def test_malformed_entry_is_an_error(self):
        tariffs = {"charged": _make_flat_tariff() | {"customer_baseline_excess_charge": {"rate": 0.01}}}
        lc = _seasonal_load_curves({1: (1.0, 5.0)})
        tariff_map = pl.DataFrame({BLDG_ID: [1], "tariff_key": ["charged"]})

        with pytest.raises(ValueError, match="charged customer_baseline_excess_charge: missing"):
            compute_gas_bills(lc, tariff_map, build_rate_table(tariffs), build_fixed_charge_table(tariffs), tariffs)


class TestLoadGasTariffsDir:
    """`load_gas_tariffs` reads the directory it is given, default tariffs/gas."""

    def test_md_cy2025_dir_is_read(self) -> None:
        from utils.post.gas_bills import load_gas_tariffs

        cy2025 = load_gas_tariffs("md", "tariffs/gas/cy2025")
        assert {"bge_residential", "washington_gas_heating", "null_gas_tariff"} <= set(cy2025)
        # Jan 2025 BGE Schedule D: delivery + commodity + EmPOWER + Rider 7, at 29.3 kWh/therm.
        # Delivery and Rider 7 are before Maryland's 2% gross receipts tax (filed value x 0.98).
        jan = cy2025["bge_residential"]["energyratestructure"][0][0]["rate"]
        assert jan == pytest.approx((0.8963 * 0.98 + 0.6230 + 0.1087 - 0.0001 * 0.98) / 29.3, abs=1e-6)

    def test_missing_dir_raises(self) -> None:
        from utils.post.gas_bills import load_gas_tariffs

        with pytest.raises(FileNotFoundError):
            load_gas_tariffs("md", "tariffs/gas/does_not_exist")
