"""Default upgrade ids for a ResStock `_sb` release run."""

from __future__ import annotations

import pytest
import yaml

from data.resstock.constants import CONFIG_PATH, STATE_CONFIGS_PATH, _get_config_value
from data.resstock.utils import resolve_upgrade_ids

_DEFAULT = ["0", "1", "2", "3", "4", "5"]


def test_state_list_replaces_the_release_catalog() -> None:
    ids = resolve_upgrade_ids(
        ["NY"],
        {"NY": {"upgrade_ids": ["0", "2"]}},
        _DEFAULT,
    )
    assert ids == ["0", "2"]


def test_missing_state_list_uses_the_release_catalog() -> None:
    ids = resolve_upgrade_ids(["MD"], {"MD": {"state_fips": "24"}}, _DEFAULT)
    assert ids == _DEFAULT


def test_states_that_agree_share_one_list() -> None:
    configs = {
        "NY": {"upgrade_ids": ["0", "2"]},
        "RI": {"upgrade_ids": ["0", "2"]},
    }
    assert resolve_upgrade_ids(["NY", "RI"], configs, _DEFAULT) == ["0", "2"]


def test_states_that_disagree_need_an_explicit_list() -> None:
    configs = {
        "NY": {"upgrade_ids": ["0", "2"]},
        "MD": {},
    }
    with pytest.raises(ValueError, match="--upgrade-ids"):
        resolve_upgrade_ids(["NY", "MD"], configs, _DEFAULT)


def test_cli_key_gives_each_state_its_padded_upgrade_ids() -> None:
    """``state_upgrade_ids_padded.<STATE>`` follows the config files, whatever they hold."""
    state_configs = yaml.safe_load(STATE_CONFIGS_PATH.read_text())
    default = yaml.safe_load(CONFIG_PATH.read_text())["resstock"]["upgrade_ids"]
    for state, config in state_configs.items():
        expected = " ".join(str(u).zfill(2) for u in config.get("upgrade_ids", default))
        assert _get_config_value(f"state_upgrade_ids_padded.{state}") == expected


def test_cli_key_rejects_a_state_without_a_config() -> None:
    with pytest.raises(KeyError, match="not found"):
        _get_config_value("state_upgrade_ids_padded.ZZ")
