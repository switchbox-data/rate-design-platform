"""Connecticut's hand-built Eversource tariffs are the filed rates before the gross earnings tax.

Scope: the eight custom Eversource tariffs listed in
``ct_eversource_tariff_summary.yaml`` (proposed Rate 1, the Rate 6 variants and
the Synapse TOU rate), which no script generates. The summary holds the filed
values, with the tax; the JSONs hold them before it. A new custom tariff, or a
second Connecticut utility, needs its own entry here.
"""

from __future__ import annotations

import json

import pytest
import yaml

from utils import get_project_root

PATH_ELECTRIC = get_project_root() / "rate_design/hp_rates/ct/config/tariffs/electric"
GROSS_EARNINGS_TAX = 0.068
# Tariff file stem -> block of the summary file.
BLOCKS = {
    "rate1_proposed": "rate1_proposed",
    "rate6": "rate6_filed",
    "rate6_ratemc": "rate6_ratemc",
    "rate6_fixed_ratemc": "rate6_fixed_ratemc",
    "rate6_ratemc_trans": "rate6_ratemc_trans",
    "rate6_ratemc_mfc0_trans": "rate6_ratemc_mfc0_trans",
    "rate6_fixed_ratemc_trans": "rate6_fixed_ratemc_trans",
    "synapse_tou": "synapse_tou",
}
# Exhibit CLP-RATES-2.4 prints proposed Rate 1 before the tax: use those figures.
PRINTED_BEFORE_TAX = {"rate1_proposed": {"fixed": 11.52, "distribution": 0.11367}}


def _rates(path) -> tuple[float, set[float]]:
    item = json.loads(path.read_text())["items"][0]
    rates = {round(tier["rate"], 8) for period in item["energyratestructure"] for tier in period}
    return item["fixedchargefirstmeter"], rates


@pytest.mark.parametrize("stem", sorted(BLOCKS))
def test_custom_tariff_is_the_filed_rate_before_the_gross_earnings_tax(stem: str) -> None:
    summary = yaml.safe_load((PATH_ELECTRIC / "ct_eversource_tariff_summary.yaml").read_text())
    block = summary[BLOCKS[stem]]
    supply = list(summary["supply_commodity"].values())
    printed = PRINTED_BEFORE_TAX.get(stem)

    def before_tax(total: float, distribution: float) -> float:
        tax = distribution - printed["distribution"] if printed else distribution * GROSS_EARNINGS_TAX
        return round(total - tax, 8)

    tiers = [v for v in block.values() if isinstance(v, dict)]
    delivery = {before_tax(t["delivery_total"], t["distribution"]) for t in tiers}
    with_supply: set[float] = set()
    for t in tiers:
        if "delivery_supply_total" in t:
            with_supply.add(before_tax(t["delivery_supply_total"], t["distribution"]))
        else:
            with_supply.update(before_tax(t["delivery_total"] + s, t["distribution"]) for s in supply)
    fixed = printed["fixed"] if printed else round(block["fixed_charge_per_month"] * (1 - GROSS_EARNINGS_TAX), 8)

    fixed_delivery, rates_delivery = _rates(PATH_ELECTRIC / f"ct_eversource_{stem}.json")
    fixed_supply, rates_supply = _rates(PATH_ELECTRIC / f"ct_eversource_{stem}_supply.json")
    assert fixed_delivery == fixed_supply == fixed
    assert rates_delivery == delivery
    # A supply file has a period for each season of the supply price that a block meets.
    assert rates_supply <= with_supply
    assert len(rates_supply) >= len(rates_delivery)


def test_proposed_rate_1_printed_figures_are_the_filed_ones_less_the_tax() -> None:
    """$11.52 and $0.11367 are what $12.36 and $0.12196 leave after 6.8%, to the exhibit's rounding."""
    assert round(12.36 * (1 - GROSS_EARNINGS_TAX), 2) == 11.52
    assert round(0.12196 * (1 - GROSS_EARNINGS_TAX), 5) == 0.11367
