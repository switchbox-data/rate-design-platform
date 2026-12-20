"""Tests for utils/data_prep/tariffs/electric/classify_charges.py."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from utils.data_prep.tariffs.electric.classify_charges import classify_entry

CONFIG_ROOT = Path(__file__).resolve().parents[1] / "rate_design" / "hp_rates"


def _percentage(rate_name: str) -> dict:
    return {"rate_name": rate_name, "charge_type": "QUANTITY", "charge_unit": "%"}


class TestPercentageCharges:
    """A percentage of the bill keeps its own exclusion reason; only the rest is exclude_percentage."""

    @pytest.mark.parametrize(
        "rate_name",
        [
            "GRT Distribution - Zone J",
            "Gross Earnings Tax",
            "Rate for Cities and Incorporated Villages - Transportation",
        ],
    )
    def test_a_tax_is_exclude_tax(self, rate_name):
        result = classify_entry(_percentage(rate_name), "coned")
        assert result["decision"] == "exclude_tax"
        assert result["master_type"] == "Tax pass-through"

    @pytest.mark.parametrize("rate_name", ["Revenue Decoupling Mechanism", "Delivery Service Adjustment"])
    def test_a_reconciliation_is_exclude_trueup(self, rate_name):
        assert classify_entry(_percentage(rate_name), "psegli")["decision"] == "exclude_trueup"

    @pytest.mark.parametrize(
        "rate_name",
        ["Shoreham Property Tax (SPT) Settlement Factors", "New York State Assessment"],
    )
    def test_a_charge_that_would_be_kept_is_exclude_percentage(self, rate_name):
        result = classify_entry(_percentage(rate_name), "psegli")
        assert result["decision"] == "exclude_percentage"
        assert result["master_type"] == "Percentage of bill"
        assert result["_exclude_reason"].startswith("Not a tax. Would be add_to_drr")

    def test_an_unrecognised_percentage_is_exclude_percentage_without_a_reason(self):
        result = classify_entry(_percentage("Some New Percentage Rider"), "coned")
        assert result["decision"] == "exclude_percentage"
        assert "_exclude_reason" not in result

    def test_a_per_kw_solar_charge_is_eligibility_gated(self):
        entry = {"rate_name": "Customer Benefit Contribution", "charge_type": "QUANTITY", "charge_unit": "$/kW"}
        assert classify_entry(entry, "coned")["decision"] == "exclude_eligibility"


def test_tax_lines_are_exclude_tax_in_every_decision_file():
    """exclude_tax is the list of tax lines to add back, so no tax may sit under another decision.

    Covers the charge_decisions.json files in the repo today (CT, MD, NJ, NY, RI). The
    "Tax pass-through" master type is the marker; a new state that labels its taxes
    differently would not be caught here.
    """
    paths = sorted(CONFIG_ROOT.glob("*/config/rev_requirement/top-ups/charge_decisions/*_charge_decisions.json"))
    assert paths
    wrong = [
        f"{path.name}: {entry.get('rate_name')} is {entry.get('decision')}"
        for path in paths
        for entry in json.loads(path.read_text()).values()
        if (entry.get("master_type") == "Tax pass-through") != (entry.get("decision") == "exclude_tax")
    ]
    assert not wrong, "\n".join(wrong)
