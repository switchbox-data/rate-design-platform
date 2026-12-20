"""Tests for utils/data_prep/tariffs/electric/create_custom_flat_tariff.py."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from utils import get_project_root
from utils.data_prep.tariffs.electric.create_custom_flat_tariff import before_tax_rates, build_tariffs

CONFIG = {
    "label": "x",
    "utility": "bge",
    "fixed_charge": 10.0,
    "delivery": {"delivery_service": 0.031, "transmission": 0.015, "energy_efficiency": 0.007},
    "supply_rate": 0.117,
}


def test_rates_are_as_written_without_an_embedded_tax() -> None:
    fixed, delivery = before_tax_rates(CONFIG)
    assert fixed == 10.0
    assert delivery == pytest.approx(0.053)


def test_embedded_revenue_tax_comes_out_of_the_named_values_only() -> None:
    config = {
        **CONFIG,
        "embedded_revenue_tax": {"rate": 0.02, "in": ["fixed_charge", "delivery_service", "transmission"]},
    }
    fixed, delivery = before_tax_rates(config)
    assert fixed == pytest.approx(9.8)
    assert delivery == pytest.approx(0.031 * 0.98 + 0.015 * 0.98 + 0.007)
    delivery_tariff, supply_tariff = build_tariffs(config)
    assert delivery_tariff["items"][0]["fixedchargefirstmeter"] == 9.8
    assert supply_tariff["items"][0]["energyratestructure"][0][0]["rate"] == pytest.approx(0.05208 + 0.117)


def test_embedded_revenue_tax_rejects_an_unknown_name() -> None:
    config = {**CONFIG, "embedded_revenue_tax": {"rate": 0.02, "in": ["distribution"]}}
    with pytest.raises(ValueError, match="distribution"):
        before_tax_rates(config)


def test_committed_md_custom_tariffs_match_their_configs() -> None:
    """Every Maryland custom-rate JSON is what its config builds today.

    Scope: Maryland only, the one state with a ``custom_rates/`` directory. A
    state that adds one with a different layout may need its own check.
    """
    path_electric = get_project_root() / "rate_design/hp_rates/md/config/tariffs/electric"
    configs = sorted((path_electric / "custom_rates").glob("*.yaml"))
    assert configs
    for path_config in configs:
        config = yaml.safe_load(path_config.read_text())
        for tariff, suffix in zip(build_tariffs(config), ("", "_supply"), strict=True):
            path_json = Path(path_electric / f"{config['utility']}_{config['label']}{suffix}.json")
            assert json.loads(path_json.read_text()) == tariff, path_json.name
