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


def _library(names: dict[int, str]):
    class _Tariffs:
        def get_rate(self, rate_id: int) -> dict:
            return {"rate_name": names[rate_id]}

    class _Library:
        tariffs = _Tariffs()

    return _Library()


def _write_corrections(path, **overrides) -> None:
    import yaml

    entry = {
        "rate_name": "Power Cost Adjustment",
        "from": "2025-05-01",
        "to": "2026-05-01",
        "arcadia_rate": 0.015,
        "rate": 0.02449,
        "reason": "The rates page gives $0.02449 from May 1, 2025.",
        "sources": [{"document": "Rates page", "shows": "$0.02449/kWh", "source_url": "https://example.org"}],
    } | overrides
    path.write_text(yaml.safe_dump({"tariff_key": "choptank", "corrections": [entry]}))


def test_tariff_correction_replaces_the_rate_inside_its_dates(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import datetime

    path = tmp_path / "choptank_tariff_corrections.yaml"
    _write_corrections(path)
    corrections = genability.load_tariff_corrections(path, "choptank")
    library = _library({1: "Power Cost Adjustment", 2: "Energy Charge"})
    monkeypatch.setattr(genability, "_original_rate_band_get_amount_at_datetime", lambda band, library, dt: 0.015)
    monkeypatch.setattr(genability, "_active_revenue_tax", [])
    monkeypatch.setattr(genability, "_active_corrections", corrections)
    monkeypatch.setattr(genability, "_amount_lookups", [])
    amount = genability._rate_band_amount_before_revenue_tax

    assert amount({"tariff_rate_id": 1}, library, datetime(2025, 4, 30, 23, 30)) == 0.015
    assert not corrections[0].used
    assert amount({"tariff_rate_id": 1}, library, datetime(2025, 5, 1, 0, 30)) == 0.02449
    assert corrections[0].used
    # The end date is the first day the correction no longer applies; another rate is never touched.
    assert amount({"tariff_rate_id": 1}, library, datetime(2026, 5, 1, 0, 30)) == 0.015
    assert amount({"tariff_rate_id": 2}, library, datetime(2025, 6, 1, 0, 30)) == 0.015
    # What Arcadia gave is kept next to the corrected rate, for the components file.
    assert genability._amount_lookups[1] == (0.02449, 0.02449, 0.0, 0.015)
    assert genability._amount_lookups[0] == (0.015, 0.015, 0.0, None)


def test_tariff_correction_stops_the_fetch_when_arcadia_has_changed(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import datetime

    path = tmp_path / "choptank_tariff_corrections.yaml"
    _write_corrections(path)
    monkeypatch.setattr(genability, "_original_rate_band_get_amount_at_datetime", lambda band, library, dt: 0.02449)
    monkeypatch.setattr(genability, "_active_revenue_tax", [])
    monkeypatch.setattr(genability, "_active_corrections", genability.load_tariff_corrections(path, "choptank"))
    with pytest.raises(ValueError, match=r"gives 0\.02449 now"):
        genability._rate_band_amount_before_revenue_tax(
            {"tariff_rate_id": 1}, _library({1: "Power Cost Adjustment"}), datetime(2025, 6, 1, 0, 30)
        )


def test_tariff_correction_goes_in_before_the_revenue_tax_comes_out(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import datetime

    path = tmp_path / "bge_tariff_corrections.yaml"
    _write_corrections(path, rate_name="Delivery Service Charge", arcadia_rate=0.05, rate=0.06)
    path.write_text(path.read_text().replace("tariff_key: choptank", "tariff_key: bge"))
    monkeypatch.setattr(genability, "_original_rate_band_get_amount_at_datetime", lambda band, library, dt: 0.05)
    monkeypatch.setattr(genability, "_active_revenue_tax", [genability.EMBEDDED_REVENUE_TAXES["bge"]])
    monkeypatch.setattr(genability, "_revenue_tax_rate_names", set())
    monkeypatch.setattr(genability, "_active_corrections", genability.load_tariff_corrections(path, "bge"))
    monkeypatch.setattr(genability, "_amount_lookups", [])
    amount = genability._rate_band_amount_before_revenue_tax(
        {"tariff_rate_id": 1}, _library({1: "Delivery Service Charge"}), datetime(2025, 6, 1, 0, 30)
    )
    assert amount == pytest.approx(0.06 * 0.98)
    assert genability._amount_lookups == [(0.06, pytest.approx(0.0588), 0.02, 0.05)]


def test_tariff_correction_can_name_the_rate_group(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import datetime

    path = tmp_path / "choptank_tariff_corrections.yaml"
    _write_corrections(
        path, rate_name="Customer Charge", rate_group="Revenue Deferral Mechanism", arcadia_rate=0.05, rate=0.0
    )

    class _Tariffs:
        def get_rate(self, rate_id: int) -> dict:
            group = {1: "Distribution Service Charge", 2: "Revenue Deferral Mechanism"}[rate_id]
            return {"rate_name": "Customer Charge", "rate_group_name": group}

    class _Library:
        tariffs = _Tariffs()

    amounts = {1: 8.44, 2: 0.05}
    monkeypatch.setattr(
        genability,
        "_original_rate_band_get_amount_at_datetime",
        lambda band, library, dt: amounts[band["tariff_rate_id"]],
    )
    monkeypatch.setattr(genability, "_active_revenue_tax", [])
    monkeypatch.setattr(genability, "_active_corrections", genability.load_tariff_corrections(path, "choptank"))
    amount = genability._rate_band_amount_before_revenue_tax
    # The base customer charge has the same name and is left alone; a rate of 0 is a valid correction.
    assert amount({"tariff_rate_id": 1}, _Library(), datetime(2025, 6, 1, 0, 30)) == 8.44
    assert amount({"tariff_rate_id": 2}, _Library(), datetime(2025, 6, 1, 0, 30)) == 0.0


def test_tariff_correction_can_make_a_rate_a_fixed_charge(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A customer charge Arcadia files as a minimum bill is handed to the converter as a fixed charge."""
    from datetime import datetime

    path = tmp_path / "choptank_tariff_corrections.yaml"
    _write_corrections(path, rate_name="Minimum Charge", arcadia_rate=5.0, rate=5.0, charge_type="FIXED_PRICE")
    monkeypatch.setattr(genability, "_active_corrections", genability.load_tariff_corrections(path, "choptank"))
    monkeypatch.setattr(genability._ru_mod, "rate_is_applied_to_scenario", lambda rate, scenario, library: True)
    monkeypatch.setattr(genability._ru_mod, "rate_is_applied_to_datetime", lambda rate, dt: True)
    band = {"rate_amount": 5.0}
    tariff = {
        "rates": [
            {"tariff_rate_id": 1, "rate_name": "Minimum Charge", "charge_type": "MINIMUM", "rate_bands": [band]},
            {
                "tariff_rate_id": 2,
                "rate_name": "Energy Charge",
                "charge_type": "CONSUMPTION_BASED",
                "rate_bands": [band],
            },
        ]
    }

    def kinds(dt: datetime) -> dict[str, str]:
        return {r["rate_name"]: r["charge_type"] for r in genability._iter_rates_dedup(tariff, None, None, dt)}

    assert kinds(datetime(2025, 4, 30, 12)) == {"Minimum Charge": "MINIMUM", "Energy Charge": "CONSUMPTION_BASED"}
    assert kinds(datetime(2025, 5, 1, 12)) == {"Minimum Charge": "FIXED_PRICE", "Energy Charge": "CONSUMPTION_BASED"}
    # The stored rate is not changed, only the copy the converter gets.
    assert tariff["rates"][0]["charge_type"] == "MINIMUM"

    _write_corrections(path, charge_type="DEMAND_BASED")
    with pytest.raises(ValueError, match="only FIXED_PRICE is supported"):
        genability.load_tariff_corrections(path, "choptank")


def test_tariff_corrections_file_must_be_complete_and_for_the_tariff(tmp_path) -> None:
    path = tmp_path / "choptank_tariff_corrections.yaml"
    _write_corrections(path)
    with pytest.raises(ValueError, match="is for tariff key 'choptank', not 'smeco'"):
        genability.load_tariff_corrections(path, "smeco")
    _write_corrections(path, sources=[])
    with pytest.raises(ValueError, match="correction 1 is missing sources"):
        genability.load_tariff_corrections(path, "choptank")
    _write_corrections(path, to="2025-05-01")
    with pytest.raises(ValueError, match="on or before it starts"):
        genability.load_tariff_corrections(path, "choptank")


def test_committed_md_tariff_corrections_load() -> None:
    """Every Maryland tariff corrections file in the repo is complete. Maryland only: no other state has one."""
    from pathlib import Path

    folder = (
        Path(__file__).resolve().parents[1] / "rate_design/hp_rates/md/config/rev_requirement/top-ups/rate_corrections"
    )
    paths = sorted(folder.glob(f"*{genability.TARIFF_CORRECTIONS_SUFFIX}"))
    assert paths
    for path in paths:
        assert genability.load_tariff_corrections(path, path.name.removesuffix(genability.TARIFF_CORRECTIONS_SUFFIX))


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
