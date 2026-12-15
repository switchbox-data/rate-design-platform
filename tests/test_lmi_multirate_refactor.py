"""Tests for multi-rate LMI refactor.

Covers:
  - _sample_participation (NY): p100, uniform sub-rate, and idempotency of raw tiers
  - _apply_credits with lmi_tier already in master (second-rate column addition)
  - _sample_ri_participation (RI): p100 and uniform sub-rate
  - apply_ri_lmi_to_master on small local metadata, utility and CPI files (no S3)
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from utils.post.apply_ny_lmi_to_master_bills import (
    _apply_credits,
    _sample_participation,
)
from utils.post.apply_ri_lmi_discounts_to_bills import (
    _sample_ri_participation,
    apply_ri_lmi_to_master,
)
from utils.post.lmi_common import get_ny_eap_credits_df, load_ny_eap_config

MONTHS = [
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
    "Annual",
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_ny_raw_tiers(
    bldg_ids: list[int],
    tiers: list[int],
    fpl_pcts: list[float] | None = None,
) -> pl.DataFrame:
    """Minimal raw-tier DataFrame (NY schema: bldg_id, elec_lmi_tier, gas_lmi_tier, is_lmi_elec, is_lmi_gas, fpl_pct)."""
    if fpl_pcts is None:
        fpl_pcts = [50.0] * len(bldg_ids)
    return pl.DataFrame(
        {
            "bldg_id": bldg_ids,
            "elec_lmi_tier": tiers,
            "gas_lmi_tier": tiers,
            "is_lmi_elec": [t > 0 for t in tiers],
            "is_lmi_gas": [t > 0 for t in tiers],
            "fpl_pct": fpl_pcts,
        }
    )


def _make_ri_raw_tiers(
    bldg_ids: list[int],
    tiers: list[int],
    fpl_pcts: list[float] | None = None,
) -> pl.DataFrame:
    """Minimal raw-tier DataFrame (RI schema: bldg_id, lmi_tier_raw, gas_lmi_tier_raw, is_lmi_elec, is_lmi_gas, fpl_pct)."""
    if fpl_pcts is None:
        fpl_pcts = [50.0] * len(bldg_ids)
    gas_tiers = [
        (2 if fpl <= 138 else (1 if fpl <= 185 else 0)) if t > 0 else 0 for t, fpl in zip(tiers, fpl_pcts, strict=False)
    ]
    return pl.DataFrame(
        {
            "bldg_id": bldg_ids,
            "lmi_tier_raw": tiers,
            "gas_lmi_tier_raw": gas_tiers,
            "is_lmi_elec": [t > 0 for t in tiers],
            "is_lmi_gas": [g > 0 for g in gas_tiers],
            "fpl_pct": fpl_pcts,
        }
    )


def _make_master_bills(
    bldg_ids: list[int],
    elec_bill: float = 100.0,
    gas_bill: float = 50.0,
    electric_utility: str = "coned",
    gas_utility: str = "kedny",
    heats_with_elec: bool = True,
    heats_with_gas: bool = False,
) -> pl.DataFrame:
    """Minimal master bills DataFrame with monthly + Annual rows."""
    rows: list[dict] = []
    for bid in bldg_ids:
        for m in MONTHS:
            bill = elec_bill if m != "Annual" else elec_bill * 12
            gbill = gas_bill if m != "Annual" else gas_bill * 12
            rows.append(
                {
                    "bldg_id": bid,
                    "sb.electric_utility": electric_utility,
                    "sb.gas_utility": gas_utility,
                    "month": m,
                    "weight": 1.0,
                    "elec_total_bill": bill,
                    "gas_total_bill": gbill,
                    "heats_with_electricity": heats_with_elec,
                    "heats_with_natgas": heats_with_gas,
                    "heats_with_oil": False,
                    "heats_with_propane": False,
                    "elec_fixed_charge": 0.0,
                    "elec_delivery_bill": bill,
                    "elec_supply_bill": 0.0,
                }
            )
    return pl.DataFrame(rows)


# ---------------------------------------------------------------------------
# NY: _sample_participation
# ---------------------------------------------------------------------------


def test_sample_participation_p100() -> None:
    """At p100 every eligible building participates."""
    raw = _make_ny_raw_tiers([1, 2, 3], [1, 2, 0])
    result = _sample_participation(raw, 1.0, "uniform", 42)
    assert set(result.columns) == {
        "bldg_id",
        "elec_lmi_tier",
        "gas_lmi_tier",
        "is_lmi_elec",
        "is_lmi_gas",
        "participates",
    }
    # tier 1 and 2 are eligible → both participate
    by_id = {r["bldg_id"]: r for r in result.iter_rows(named=True)}
    assert by_id[1]["participates"] is True
    assert by_id[2]["participates"] is True
    # tier 0 is ineligible → does not participate
    assert by_id[3]["participates"] is False


def test_sample_participation_uniform_subrate() -> None:
    """At sub-100% uniform, ~half of eligible buildings participate."""
    n = 100
    bldg_ids = list(range(n))
    raw = _make_ny_raw_tiers(bldg_ids, [1] * n)
    result = _sample_participation(raw, 0.5, "uniform", 42)
    n_part = result.filter(pl.col("participates"))["bldg_id"].n_unique()
    # Allow ±10 buildings around 50
    assert 40 <= n_part <= 60


def test_sample_participation_ineligible_never_participates() -> None:
    """Ineligible buildings (tier 0) must never participate regardless of rate."""
    raw = _make_ny_raw_tiers([1, 2, 3], [0, 0, 0])
    for rate in (1.0, 0.5, 0.0):
        result = _sample_participation(raw, rate, "uniform", 42)
        assert result["participates"].sum() == 0


def test_sample_participation_preserves_raw_tier() -> None:
    """_sample_participation must not mutate elec_lmi_tier (raw eligibility)."""
    raw = _make_ny_raw_tiers([1, 2, 3], [1, 3, 0])
    result = _sample_participation(raw, 0.5, "uniform", 42)
    by_id = {r["bldg_id"]: r for r in result.iter_rows(named=True)}
    assert by_id[1]["elec_lmi_tier"] == 1
    assert by_id[2]["elec_lmi_tier"] == 3
    assert by_id[3]["elec_lmi_tier"] == 0


# ---------------------------------------------------------------------------
# NY: _apply_credits – second-rate call (lmi_tier already in master)
# ---------------------------------------------------------------------------


def test_apply_credits_second_rate_no_duplicate_shared_cols() -> None:
    """Second _apply_credits call must add rate-specific cols without duplicating shared LMI cols."""
    credits_df = get_ny_eap_credits_df(load_ny_eap_config())
    master = _make_master_bills([1, 2, 3], electric_utility="coned", gas_utility="kedny")

    # First rate (p100)
    tier_info_100 = _sample_participation(
        _make_ny_raw_tiers([1, 2, 3], [1, 2, 0]),
        1.0,
        "uniform",
        42,
    )
    master_after_100 = _apply_credits(master, tier_info_100, 100, credits_df, "monthly")
    assert "elec_lmi_tier" in master_after_100.columns
    assert "gas_lmi_tier" in master_after_100.columns
    assert "is_lmi_elec" in master_after_100.columns
    assert "is_lmi_gas" in master_after_100.columns
    assert "is_lmi_any" in master_after_100.columns
    assert "elec_total_bill_lmi_100" in master_after_100.columns

    # Second rate (p40) – shared cols already present
    tier_info_40 = _sample_participation(
        _make_ny_raw_tiers([1, 2, 3], [1, 2, 0]),
        0.4,
        "uniform",
        42,
    )
    master_after_40 = _apply_credits(master_after_100, tier_info_40, 40, credits_df, "monthly")
    assert "elec_lmi_tier" in master_after_40.columns
    assert "gas_lmi_tier" in master_after_40.columns
    assert "is_lmi_elec" in master_after_40.columns
    assert "is_lmi_gas" in master_after_40.columns
    assert "is_lmi_any" in master_after_40.columns
    assert "elec_total_bill_lmi_100" in master_after_40.columns
    assert "elec_total_bill_lmi_40" in master_after_40.columns
    # No duplicate column names
    assert len(master_after_40.columns) == len(set(master_after_40.columns))


def test_apply_credits_shared_cols_consistent_across_rates() -> None:
    """elec_lmi_tier and is_lmi_elec must be identical regardless of which rate added them."""
    credits_df = get_ny_eap_credits_df(load_ny_eap_config())
    master = _make_master_bills([10, 20, 30], electric_utility="nyseg", gas_utility="nyseg")
    raw = _make_ny_raw_tiers([10, 20, 30], [1, 3, 0])

    tier_100 = _sample_participation(raw, 1.0, "uniform", 42)
    after_100 = _apply_credits(master, tier_100, 100, credits_df, "monthly")
    lmi_tier_100 = after_100.filter(pl.col("month") == "Annual").sort("bldg_id")["elec_lmi_tier"].to_list()

    tier_40 = _sample_participation(raw, 0.4, "uniform", 42)
    after_40 = _apply_credits(after_100, tier_40, 40, credits_df, "monthly")
    lmi_tier_40 = after_40.filter(pl.col("month") == "Annual").sort("bldg_id")["elec_lmi_tier"].to_list()

    assert lmi_tier_100 == lmi_tier_40


# ---------------------------------------------------------------------------
# RI: _sample_ri_participation
# ---------------------------------------------------------------------------


def test_sample_ri_participation_p100() -> None:
    """At p100 every eligible RI building participates."""
    raw = _make_ri_raw_tiers([1, 2, 3], [1, 2, 0])
    result = _sample_ri_participation(raw, 1.0, "uniform", 42)
    assert set(result.columns) == {
        "bldg_id",
        "elec_lmi_tier",
        "gas_lmi_tier",
        "lmi_tier_raw",
        "gas_lmi_tier_raw",
        "is_lmi_elec",
        "is_lmi_gas",
        "participates",
    }
    by_id = {r["bldg_id"]: r for r in result.iter_rows(named=True)}
    assert by_id[1]["participates"] is True
    assert by_id[2]["participates"] is True
    assert by_id[3]["participates"] is False


def test_sample_ri_participation_lmi_tier_zero_for_nonparticipants() -> None:
    """lmi_tier (participation-adjusted) must be 0 for non-participants."""
    raw = _make_ri_raw_tiers([1, 2], [2, 2])
    # Force 0% participation via sub-rate on only 2 buildings: seed chosen to exclude both
    result = _sample_ri_participation(raw, 0.0, "uniform", 42)
    assert result["elec_lmi_tier"].to_list() == [0, 0]


def test_sample_ri_participation_lmi_tier_raw_preserved() -> None:
    """lmi_tier_raw must always reflect raw eligibility regardless of participation."""
    raw = _make_ri_raw_tiers([1, 2, 3], [3, 1, 0])
    result = _sample_ri_participation(raw, 0.5, "uniform", 42)
    by_id = {r["bldg_id"]: r for r in result.iter_rows(named=True)}
    assert by_id[1]["lmi_tier_raw"] == 3
    assert by_id[2]["lmi_tier_raw"] == 1
    assert by_id[3]["lmi_tier_raw"] == 0


# ---------------------------------------------------------------------------
# RI: apply_ri_lmi_to_master on local inputs (no S3)
# ---------------------------------------------------------------------------


def _write_ri_inputs(root: Path) -> Path:
    """Local ResStock metadata, utility assignment and CPI files for apply_ri_lmi_to_master.

    One-person households at 50/100/200/400% of the 2024 FPL ($15,060), with CPI
    flat so incomes are not inflated. Bldg 2 has no gas utility; bldg 5 is in
    another electric utility and must be ignored.
    """
    meta_dir = root / "metadata" / "state=RI" / "upgrade=00"
    meta_dir.mkdir(parents=True)
    pl.DataFrame(
        {
            "bldg_id": [1, 2, 3, 4, 5],
            "in.occupants": ["1"] * 5,
            "in.representative_income": [7530.0, 15060.0, 30120.0, 60240.0, 1000.0],
        }
    ).write_parquet(meta_dir / "metadata-sb.parquet")
    util_dir = root / "metadata_utility" / "state=RI"
    util_dir.mkdir(parents=True)
    pl.DataFrame(
        {
            "bldg_id": [1, 2, 3, 4, 5],
            "sb.electric_utility": ["rie", "rie", "rie", "rie", "other"],
            "sb.gas_utility": ["rie", None, "rie", "rie", "rie"],
        }
    ).write_parquet(util_dir / "utility_assignment.parquet")
    cpi_path = root / "cpi.parquet"
    pl.DataFrame({"year": [2019, 2024], "value": [100.0, 100.0]}).write_parquet(cpi_path)
    return cpi_path


def _apply_ri(tmp_path: Path, rates: list[float]) -> pl.DataFrame:
    cpi_path = _write_ri_inputs(tmp_path)
    return apply_ri_lmi_to_master(
        _make_master_bills([1, 2, 3, 4], elec_bill=100.0, gas_bill=50.0),
        utility="rie",
        state_upper="RI",
        upgrade="00",
        path_resstock_release=str(tmp_path),
        lmi_fpl_year=2024,
        lmi_cpi_s3_path=str(cpi_path),
        participation_rates=rates,
        participation_mode="uniform",
        seed=42,
        opts={},
    )


def test_ri_master_bills_full_participation_discounts_by_tier(tmp_path: Path) -> None:
    """At p100 every eligible building gets its LIDR+ / LIDR tier discount."""
    jan = _apply_ri(tmp_path, [1.0]).filter(pl.col("month") == "Jan").sort("bldg_id")
    # Electric LIDR+: 50% FPL -> tier 3 (60%), 100% -> tier 2 (30%), 200% -> tier 1 (10%), 400% -> none.
    assert jan["elec_lmi_tier"].to_list() == [3, 2, 1, 0]
    assert jan["elec_total_bill_lmi_100"].to_list() == pytest.approx([40.0, 70.0, 90.0, 100.0])
    assert jan["applied_discount_elec_100"].to_list() == [True, True, True, False]
    # Gas LIDR: bldg 1 (<=138% FPL) gets 30%; bldg 2 has no gas service; bldg 3 is above 185%.
    assert jan["gas_lmi_tier"].to_list() == [2, 0, 0, 0]
    assert jan["gas_total_bill_lmi_100"].to_list() == pytest.approx([35.0, 50.0, 50.0, 50.0])
    assert jan["applied_discount_gas_100"].to_list() == [True, False, False, False]
    assert jan["is_lmi_any"].to_list() == [True, True, True, False]


def test_ri_master_bills_two_rates_add_one_column_set_each(tmp_path: Path) -> None:
    """A second rate adds its own bill and flag columns; the shared tier columns appear once."""
    result = _apply_ri(tmp_path, [1.0, 0.4])
    for col in ("elec_lmi_tier", "gas_lmi_tier", "is_lmi_elec", "is_lmi_gas", "is_lmi_any"):
        assert result.columns.count(col) == 1
    for pct in (100, 40):
        for col in (
            f"elec_total_bill_lmi_{pct}",
            f"gas_total_bill_lmi_{pct}",
            f"applied_discount_elec_{pct}",
            f"applied_discount_gas_{pct}",
        ):
            assert col in result.columns

    jan = result.filter(pl.col("month") == "Jan").sort("bldg_id")
    # round(3 eligible x 0.4) = 1 electric participant.
    assert jan["applied_discount_elec_40"].sum() == 1
    elec_mult = {1: 0.4, 2: 0.7, 3: 0.9, 4: 1.0}
    for row in jan.iter_rows(named=True):
        expected = 100.0 * elec_mult[row["bldg_id"]] if row["applied_discount_elec_40"] else 100.0
        assert row["elec_total_bill_lmi_40"] == pytest.approx(expected)
        expected_gas = 35.0 if row["applied_discount_gas_40"] else 50.0
        assert row["gas_total_bill_lmi_40"] == pytest.approx(expected_gas)
