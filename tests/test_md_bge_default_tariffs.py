"""BGE's hand-built default tariffs are the sum of the charges in the monthly-rate files.

Scope: Maryland, BGE only. ``bge_default*.json`` (testimony, April 2025 to March
2026 rates) and ``bge_default_cy2025*.json`` (report, calendar 2025) were written
by hand and no recipe regenerates them, so this is what ties them to
``bge_monthly_rates_{2025,cy2025}.yaml``, including the 2% gross receipts tax
taken out of those files. Pepco's hand-built calendar-2025 tariffs are not
covered: they average two charges by hand.
"""

from __future__ import annotations

import json

import pytest
import yaml

from utils import get_project_root

PATH_CONFIG = get_project_root() / "rate_design/hp_rates/md/config"
DELIVERY = (
    ("already_in_drr", "core_delivery_rate"),
    ("add_to_drr", "transmission_rate_adjustment"),
    ("add_to_drr", "empower_maryland_charge"),
    ("add_to_drr", "environmental_surcharge"),
)
SUPPLY = ("add_to_srr", "supply_commodity_bundled")


@pytest.mark.parametrize(("stem", "year"), [("bge_default", "2025"), ("bge_default_cy2025", "cy2025")])
@pytest.mark.parametrize("with_supply", [False, True])
def test_bge_default_tariff_is_the_sum_of_its_monthly_rates(stem: str, year: str, with_supply: bool) -> None:
    path_rates = PATH_CONFIG / f"rev_requirement/top-ups/monthly_rates/bge_monthly_rates_{year}.yaml"
    monthly = yaml.safe_load(path_rates.read_text())
    assert monthly["embedded_revenue_tax_removed"]["rate"] == 0.02
    path_tariff = PATH_CONFIG / f"tariffs/electric/{stem}{'_supply' if with_supply else ''}.json"
    item = json.loads(path_tariff.read_text())["items"][0]
    # The fixed charge is the $10.00 customer charge of the 2026 rate year before the 2% tax.
    assert item["fixedchargefirstmeter"] == 9.8
    parts = DELIVERY + ((SUPPLY,) if with_supply else ())
    for month in range(1, 13):
        expected = 0.0
        for section, charge in parts:
            rates = monthly[section]["charges"][charge]["monthly_rates"]
            (rate,) = [v for k, v in rates.items() if int(k[5:]) == month]
            expected += rate
        (period,) = set(item["energyweekdayschedule"][month - 1])
        (tier,) = item["energyratestructure"][period]
        assert tier["rate"] == pytest.approx(expected, abs=1e-8), (stem, month)
