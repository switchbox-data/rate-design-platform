"""The rates behind each value of a URDB tariff built from a tariff book."""

from __future__ import annotations

from datetime import datetime, timedelta
from math import inf

import pytest

from utils.data_prep.tariffs.electric.tariff_components import (
    ComponentLog,
    component_problems,
    tariff_components,
)

_DISTRIBUTION = {"rate_name": "Energy Charge", "charge_class": ["DISTRIBUTION"], "charge_period": "MONTHLY"}
_SUPPLY = {"rate_name": "Supply Rate", "charge_class": "SUPPLY,CONTRACTED", "charge_period": "MONTHLY"}
_CUSTOMER = {"rate_name": "Customer Charge", "charge_class": ["DISTRIBUTION"], "charge_period": "MONTHLY"}
_YEAR = 2025


def _hours() -> list[datetime]:
    """One moment for every hour of every day, the way the converter samples energy rates."""
    start = datetime(_YEAR, 1, 1, 0, 30)
    return [start + timedelta(hours=h) for h in range(365 * 24)]


def _log(supply_rate_from_july_16: float = 0.11, tax: float = 0.02) -> ComponentLog:
    """A year of one tariff: a taxed delivery rate, and a supply rate that changes on July 16."""
    log = ComponentLog()
    for dt in _hours():
        log.note_energy_sample(dt)
        log.add_energy(dt, {**_DISTRIBUTION, "tariff_rate_id": 1}, [(inf, 0.05, 0.05 * (1 - tax), tax, None)])
        # A new tariff version on July 1 gives the supply rate a new id and the same amount.
        rate_id = 2 if dt < datetime(_YEAR, 7, 1) else 3
        supply = 0.10 if dt < datetime(_YEAR, 7, 16) else supply_rate_from_july_16
        log.add_energy(dt, {**_SUPPLY, "tariff_rate_id": rate_id}, [(inf, supply, supply, 0.0, None)])
    for month in range(1, 13):
        for day in (1, 15):
            dt = datetime(_YEAR, month, day, 0, 30)
            log.note_fixed_sample(dt)
            log.add_fixed(
                dt,
                {**_CUSTOMER, "tariff_rate_id": 4},
                as_fetched=10.0,
                before_tax=10.0 * (1 - tax),
                revenue_tax=tax,
                monthly=10.0 * (1 - tax),
            )
    return log


def _urdb() -> dict:
    """What the converter builds from ``_log()``.

    July averages two supply rates. Of its 23 weekdays 11 are before the 16th
    and of its 8 weekend days 4 are, so weekdays and weekends are two periods.
    """
    july_weekdays = round(0.049 + (11 * 0.10 + 12 * 0.11) / 23, 6)
    july_weekends = round(0.049 + (4 * 0.10 + 4 * 0.11) / 8, 6)
    return {
        "fixedchargefirstmeter": 9.8,
        "energyratestructure": [
            [{"rate": 0.149, "unit": "kWh"}],
            [{"rate": july_weekdays, "unit": "kWh"}],
            [{"rate": 0.159, "unit": "kWh"}],
            [{"rate": july_weekends, "unit": "kWh"}],
        ],
        "energyweekdayschedule": [[0 if month < 6 else 1 if month == 6 else 2] * 24 for month in range(12)],
        "energyweekendschedule": [[0 if month < 6 else 3 if month == 6 else 2] * 24 for month in range(12)],
    }


def test_components_add_up_to_each_tariff_value() -> None:
    components = tariff_components(_urdb(), _log())
    checked, problems = component_problems(components, _urdb(), "x_default.json")
    assert problems == []
    assert checked == 5  # the fixed charge and four energy periods

    fixed = components["fixedchargefirstmeter"]["components"]["customer_charge"]
    assert fixed == {
        "rate_name": "Customer Charge",
        "charge_class": ["DISTRIBUTION"],
        "as_fetched": 10.0,
        "revenue_tax": 0.02,
        "before_tax": 9.8,
        "in_tariff": 9.8,
    }
    first = components["energyratestructure"][0]
    assert first["months"] == [1, 2, 3, 4, 5, 6]
    assert first["tiers"][0]["components"]["energy_charge"]["before_tax"] == pytest.approx(0.049)
    # The same rate under a new id is still one component.
    assert list(components["energyratestructure"][2]["tiers"][0]["components"]) == ["energy_charge", "supply_rate"]


def test_a_rate_that_changes_inside_a_month_is_two_components_with_shares() -> None:
    july = tariff_components(_urdb(), _log())["energyratestructure"][1]
    assert (july["months"], july["days"]) == ([7], "weekdays")
    parts = july["tiers"][0]["components"]
    assert list(parts) == ["energy_charge", "supply_rate", "supply_rate_2"]
    # July 2025 has 23 weekdays, 11 of them before the 16th.
    assert parts["supply_rate"]["as_fetched"] == 0.10
    assert parts["supply_rate"]["share"] == pytest.approx(11 / 23)
    assert parts["supply_rate_2"]["as_fetched"] == 0.11
    assert parts["supply_rate_2"]["in_tariff"] == pytest.approx(0.11 * 12 / 23)
    assert "share" not in parts["energy_charge"]


def test_a_tariff_value_that_is_not_the_sum_of_its_components_is_reported() -> None:
    components = tariff_components(_urdb(), _log())
    edited = _urdb()
    edited["energyratestructure"][0][0]["rate"] = 0.150
    edited["fixedchargefirstmeter"] = 10.0
    _checked, problems = component_problems(components, edited, "x_default.json")
    assert len(problems) == 2
    assert "fixedchargefirstmeter: the tariff holds 10.0, its components add up to 9.8" in problems[0]
    assert "energy period 0, tier 0: the tariff holds 0.15" in problems[1]


def test_a_component_whose_tax_was_not_taken_out_is_reported() -> None:
    components = tariff_components(_urdb(), _log())
    components["fixedchargefirstmeter"]["components"]["customer_charge"]["before_tax"] = 10.0
    _checked, problems = component_problems(components, _urdb(), "x_default.json")
    assert any("before_tax 10.0 is not as_fetched 10.0 with a revenue tax of 0.02 taken out" in p for p in problems)


def test_a_different_number_of_periods_is_reported() -> None:
    components = tariff_components(_urdb(), _log())
    edited = _urdb()
    edited["energyratestructure"].pop()
    _checked, problems = component_problems(components, edited, "x_default.json")
    assert problems == ["x_default.json: the tariff has 3 energy period(s), the components 4"]


def test_tiers_take_each_rate_band_for_their_limit() -> None:
    log = ComponentLog()
    tiered = {"rate_name": "Energy Charge", "charge_class": ["DISTRIBUTION"], "charge_period": "MONTHLY"}
    flat = {"rate_name": "Rider", "charge_class": ["DISTRIBUTION"], "charge_period": "MONTHLY"}
    for dt in _hours():
        log.note_energy_sample(dt)
        log.add_energy(
            dt, {**tiered, "tariff_rate_id": 1}, [(500.0, 0.08, 0.08, 0.0, None), (inf, 0.06, 0.06, 0.0, None)]
        )
        log.add_energy(dt, {**flat, "tariff_rate_id": 2}, [(inf, 0.01, 0.01, 0.0, None)])
    log.note_fixed_sample(datetime(_YEAR, 1, 1))
    urdb = {
        "fixedchargefirstmeter": 0.0,
        "energyratestructure": [[{"rate": 0.09, "max": 500.0, "unit": "kWh"}, {"rate": 0.07, "unit": "kWh"}]],
        "energyweekdayschedule": [[0] * 24] * 12,
        "energyweekendschedule": [[0] * 24] * 12,
    }
    components = tariff_components(urdb, log)
    tiers = components["energyratestructure"][0]["tiers"]
    assert [t["components"]["energy_charge"]["as_fetched"] for t in tiers] == [0.08, 0.06]
    assert tiers[0]["max"] == 500.0 and "max" not in tiers[1]
    assert component_problems(components, urdb, "x")[1] == []


def test_a_corrected_rate_keeps_what_arcadia_gave() -> None:
    log = ComponentLog()
    rate = {"rate_name": "Power Cost Adjustment", "charge_class": ["SUPPLY"], "charge_period": "MONTHLY"}
    for dt in _hours():
        log.note_energy_sample(dt)
        log.add_energy(dt, {**rate, "tariff_rate_id": 1}, [(inf, 0.02449, 0.02449, 0.0, 0.015)])
    log.note_fixed_sample(datetime(_YEAR, 1, 1))
    urdb = {
        "fixedchargefirstmeter": 0.0,
        "energyratestructure": [[{"rate": 0.02449, "unit": "kWh"}]],
        "energyweekdayschedule": [[0] * 24] * 12,
        "energyweekendschedule": [[0] * 24] * 12,
    }
    part = tariff_components(urdb, log)["energyratestructure"][0]["tiers"][0]["components"]["power_cost_adjustment"]
    assert part["arcadia_rate"] == 0.015
    assert part["as_fetched"] == 0.02449
