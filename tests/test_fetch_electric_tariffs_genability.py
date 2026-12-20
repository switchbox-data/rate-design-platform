import pytest

import utils.data_prep.tariffs.electric.fetch_electric_tariffs_genability as genability
from utils.data_prep.tariffs.electric.fetch_electric_tariffs_genability import (
    filter_config_by_tariff_keys,
    rate_is_a_tax,
)


def test_filter_config_by_tariff_keys_selects_exact_key() -> None:
    config: dict[str, dict[str, str | int]] = {
        "bge": {
            "bge": "default",
            "bge_rd": 3350180,
        },
        "pepco": {"pepco": "default"},
    }

    assert filter_config_by_tariff_keys(config, {"bge_rd"}) == {"bge": {"bge_rd": 3350180}}


def test_filter_config_by_tariff_keys_rejects_unknown_key() -> None:
    with pytest.raises(ValueError, match="not found"):
        filter_config_by_tariff_keys({"bge": {"bge": "default"}}, {"bge_rd"})


# --- Taxes are left out of the URDB JSON --------------------------------------


@pytest.mark.parametrize(
    "rate",
    [
        {"rate_name": "Franchise Tax", "charge_class": None},  # Easton: no charge class
        {"rate_name": "Franchise Tax Surcharge", "charge_class": None},  # Hagerstown
        {"rate_name": "Energy Charge Component - Gross Receipts Tax - Winter", "charge_class": ["DISTRIBUTION"]},
        {"rate_name": "Transmission Charge Component - Gross Receipts Tax", "charge_class": ["TRANSMISSION"]},
        {"rate_name": "Delivery Tax Surcharge", "charge_class": ["DISTRIBUTION"]},
        {"rate_name": "Montgomery County Surcharge", "charge_class": ["TAX"]},  # by class, not by name
        {"rate_name": "State and Local Taxes", "charge_class": ["OTHER"]},
        {"rate_name": "Gross Earnings Tax", "charge_class": "TAX,OTHER"},
    ],
)
def test_rate_is_a_tax(rate: dict) -> None:
    assert rate_is_a_tax(rate)


@pytest.mark.parametrize(
    "rate",
    [
        {"rate_name": "Customer Charge", "charge_class": ["DISTRIBUTION"]},
        # A credit that returns tax savings is a revenue offset, not a tax.
        {"rate_name": "Excess Deferred Income Tax Credit - R", "charge_class": None},
        {"rate_name": "Tax Sur-Credit", "charge_class": None},
        # Only the rate's own name counts: BGE's group is "Miscellaneous Taxes and Surcharges".
        {
            "rate_name": "Universal Service Charge",
            "rate_group_name": "Miscellaneous Taxes and Surcharges",
            "charge_class": ["DISTRIBUTION", "NON_BYPASSABLE"],
        },
        {"rate_name": "Syntax Charge", "charge_class": None},
        {"rate_name": None, "charge_class": None},
    ],
)
def test_rate_is_not_a_tax(rate: dict) -> None:
    assert not rate_is_a_tax(rate)


def test_iter_rates_leaves_out_taxes_but_follows_a_rider_named_for_taxes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A tax with bands is dropped; a rider pointer is followed whatever its name, and its rates checked one by one."""
    monkeypatch.setattr(genability._ru_mod, "rate_is_applied_to_scenario", lambda rate, scenario, library: True)
    monkeypatch.setattr(genability._ru_mod, "rate_is_applied_to_datetime", lambda rate, dt: True)
    rider = {
        "rates": [
            {"tariff_rate_id": 10, "rate_name": "Universal Service Charge", "rate_bands": [{}], "charge_class": None},
            {"tariff_rate_id": 11, "rate_name": "Franchise Tax", "rate_bands": [{}], "charge_class": ["TAX"]},
        ]
    }

    class _Tariffs:
        def get_tariff(self, rider_id: int) -> dict:
            assert rider_id == 669
            return rider

    class _Library:
        tariffs = _Tariffs()

    tariff = {
        "rates": [
            {"tariff_rate_id": 1, "rate_name": "Energy Charge", "rate_bands": [{}], "charge_class": ["DISTRIBUTION"]},
            {"tariff_rate_id": 2, "rate_name": "Franchise Tax Surcharge", "rate_bands": [{}], "charge_class": None},
            {"tariff_rate_id": 3, "rate_name": "Miscellaneous Taxes and Surcharges", "rate_bands": [], "rider_id": 669},
        ]
    }
    kept = [rate["rate_name"] for rate in genability._iter_rates_dedup(tariff, None, _Library(), None)]
    assert kept == ["Energy Charge", "Universal Service Charge"]


@pytest.mark.parametrize(
    ("name", "carries_tax"),
    [
        ("Delivery Service Customer Charge", True),
        ("Delivery Service Charge", True),  # Schedule R
        ("Delivery Service Charge - Summer On-Peak", True),  # Schedule RD
        ("Transmission Rate Adjustments", True),  # Schedule R
        ("Transmission Rate Adjustment - Winter Off-Peak", True),  # Schedule RD
        # Zero today, and a credit against base rates rather than a base rate.
        ("Delivery Service Charge Offset - Summer On-Peak", False),
        ("Customer Charge Offset", False),
        # No filing says these carry the tax, so they are left as fetched.
        ("EmPOWER Md. Charge", False),
        ("Universal Service Charge", False),
        ("Envir Srchg", False),
        ("Generation Charge - Summer On-Peak", False),
    ],
)
def test_bge_rate_names_that_carry_the_gross_receipts_tax(name: str, carries_tax: bool) -> None:
    for tariff_key in ("bge", "bge_rd"):
        tax = genability.EMBEDDED_REVENUE_TAXES[tariff_key]
        assert tax.rate == 0.02
        assert bool(tax.rate_name.fullmatch(name)) is carries_tax


@pytest.mark.parametrize(
    ("tariff_key", "name", "carries_tax"),
    [
        ("poted", "Fixed Distribution Charge", True),
        ("poted", "Energy Charge", True),
        ("poted", "EmPower MD Charge", True),
        ("poted", "Cogeneration PURPA Surcharge", True),
        # No filing found for these.
        ("poted", "Transmission Charge", False),
        ("poted", "Universal Service Program Surcharge", False),
        ("poted", "Electric Supply Charge", False),
        ("poted", "Energy Cost Adjustment Surcharge", False),
        ("dpl", "Transmission Rate", True),
        ("dpl", "Demand Resource Surcharge", True),
        # Delmarva's distribution rates: no source shows the tax in them.
        ("dpl", "Customer Charge", False),
        ("dpl", "Distribution Charge - Summer", False),
        ("dpl", "EmPower MD Charge", False),
    ],
)
def test_poted_and_dpl_rate_names_that_carry_the_gross_receipts_tax(
    tariff_key: str, name: str, carries_tax: bool
) -> None:
    tax = genability.EMBEDDED_REVENUE_TAXES[tariff_key]
    assert tax.rate == 0.02
    assert bool(tax.rate_name.fullmatch(name)) is carries_tax


def test_band_amount_is_before_the_active_revenue_tax(monkeypatch: pytest.MonkeyPatch) -> None:
    names = {1: "Delivery Service Charge", 2: "EmPOWER Md. Charge"}

    class _Tariffs:
        def get_rate(self, rate_id: int) -> dict:
            return {"rate_name": names[rate_id]}

    class _Library:
        tariffs = _Tariffs()

    monkeypatch.setattr(genability, "_original_rate_band_get_amount_at_datetime", lambda band, library, dt: 0.05)
    monkeypatch.setattr(genability, "_active_revenue_tax", [])
    monkeypatch.setattr(genability, "_revenue_tax_rate_names", set())
    amount = genability._rate_band_amount_before_revenue_tax

    # No tax for the tariff being converted: every rate is as fetched.
    assert amount({"tariff_rate_id": 1}, _Library(), None) == 0.05

    genability._active_revenue_tax.append(genability.EMBEDDED_REVENUE_TAXES["bge"])
    assert amount({"tariff_rate_id": 1}, _Library(), None) == pytest.approx(0.049)
    assert amount({"tariff_rate_id": 2}, _Library(), None) == 0.05
    assert genability._revenue_tax_rate_names == {"Delivery Service Charge"}


def test_committed_md_snapshots_taxes_recognised() -> None:
    """In Maryland's stored Arcadia tariffs, the rates read as taxes are exactly the ones checked by hand.

    Maryland only, on purpose: it is the one state whose URDB files come from
    the Arcadia-to-URDB route (fetch-default-electric-tariffs), where taxes are
    recognised by name. A new utility or state on that route will add names
    here; that is the point, since each one needs a look at the filed tariff.
    """
    import json
    from pathlib import Path

    snapshots = (
        Path(__file__).resolve().parents[1] / "rate_design/hp_rates/md/config/rev_requirement/top-ups/default_tariffs"
    )
    taxes: set[str] = set()
    looks_like_a_tax_but_is_kept: set[str] = set()
    for path in sorted(snapshots.glob("*.json")):
        for tariff in json.loads(path.read_text()):
            for rate in tariff.get("rates", []):
                if not rate.get("rateBands"):
                    continue
                name = rate.get("rateName") or ""
                if rate_is_a_tax({"rate_name": name, "charge_class": rate.get("chargeClass")}):
                    taxes.add(name)
                elif "tax" in name.lower():
                    looks_like_a_tax_but_is_kept.add(name)
    assert taxes == {
        "Customer Charge Component - Gross Receipts Tax",
        "Delivery Tax Surcharge",
        "Energy Charge Component - Gross Receipts Tax - Summer",
        "Energy Charge Component - Gross Receipts Tax - Winter",
        "Franchise Tax",
        "Franchise Tax Surcharge",
        "Local Tax",
        "Montgomery County Surcharge",
        "Montgomery Fuel Energy Tax",
        "Prince George County Tax",
        "Public Service Company Franchise Tax",
        "Transmission Charge Component - Gross Receipts Tax",
    }
    assert looks_like_a_tax_but_is_kept == set()
