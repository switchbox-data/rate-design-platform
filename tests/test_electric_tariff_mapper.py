"""Tests for electric tariff mapper."""

from pathlib import Path

import polars as pl
import pytest
import yaml

from data.resstock.utils import get_excluded_electric_utilities
from utils.data_prep.tariffs.mappers import write_tariff_maps_from_scenario
from utils.data_prep.tariffs.mappers.electric_tariff_mapper import generate_tariff_map_from_scenario_keys


def _bldg_data_has_hp() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "bldg_id": [1, 2, 3, 4],
            "postprocess_group.has_hp": ["true", "false", "true", "false"],
        }
    )


def _bldg_data_heating_type_v2() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "bldg_id": [1, 2, 3, 4, 5],
            "postprocess_group.heating_type_v2": [
                "heat_pump",
                "electrical_resistance",
                "natgas",
                "delivered_fuels",
                "other",
            ],
        }
    )


def test_generate_tariff_map_all_key():
    """{"all"} key assigns a single tariff stem to every building."""
    bldg_data = pl.DataFrame(
        {
            "bldg_id": [10, 20, 30],
            "postprocess_group.has_hp": [True, False, True],
        }
    )
    result = generate_tariff_map_from_scenario_keys(
        {"all": "tariffs/electric/util_default.json"},
        bldg_data,
    )
    assert result.columns == ["bldg_id", "tariff_key"]
    assert result["tariff_key"].to_list() == ["util_default"] * 3


def test_generate_tariff_map_two_way_subclass_config():
    """Two-subclass config (hp / non-hp via has_hp) assigns correct stems."""
    subclass_config = {
        "group_col": "has_hp",
        "selectors": {"hp": "true", "non-hp": "false"},
    }
    path_tariffs = {
        "hp": "tariffs/electric/util_hp.json",
        "non-hp": "tariffs/electric/util_nonhp.json",
    }
    result = generate_tariff_map_from_scenario_keys(path_tariffs, _bldg_data_has_hp(), subclass_config).sort("bldg_id")

    assert result["tariff_key"].to_list() == [
        "util_hp",
        "util_nonhp",
        "util_hp",
        "util_nonhp",
    ]


def test_generate_tariff_map_two_way_multi_value_selectors():
    """Two-subclass config with comma-separated multi-value selectors collapses five
    heating_type_v2 values into two tariff keys."""
    subclass_config = {
        "group_col": "heating_type_v2",
        "selectors": {
            "electric_heating": "heat_pump,electrical_resistance",
            "non_electric_heating": "natgas,delivered_fuels,other",
        },
    }
    path_tariffs = {
        "electric_heating": "tariffs/electric/util_elec_heating.json",
        "non_electric_heating": "tariffs/electric/util_non_elec_heating.json",
    }
    result = generate_tariff_map_from_scenario_keys(path_tariffs, _bldg_data_heating_type_v2(), subclass_config).sort(
        "bldg_id"
    )

    assert result["tariff_key"].to_list() == [
        "util_elec_heating",
        "util_elec_heating",
        "util_non_elec_heating",
        "util_non_elec_heating",
        "util_non_elec_heating",
    ]


def test_generate_tariff_map_three_way_subclass_config():
    """Three-subclass config correctly handles N-ary (N > 2) selectors."""
    bldg_data = pl.DataFrame(
        {
            "bldg_id": [1, 2, 3, 4, 5, 6],
            "postprocess_group.rate_class": ["res", "res", "sml", "sml", "lrg", "lrg"],
        }
    )
    subclass_config = {
        "group_col": "rate_class",
        "selectors": {
            "residential": "res",
            "small_commercial": "sml",
            "large_commercial": "lrg",
        },
    }
    path_tariffs = {
        "residential": "tariffs/electric/util_res.json",
        "small_commercial": "tariffs/electric/util_sml.json",
        "large_commercial": "tariffs/electric/util_lrg.json",
    }
    result = generate_tariff_map_from_scenario_keys(path_tariffs, bldg_data, subclass_config).sort("bldg_id")

    assert result["tariff_key"].to_list() == [
        "util_res",
        "util_res",
        "util_sml",
        "util_sml",
        "util_lrg",
        "util_lrg",
    ]


def test_generate_tariff_map_missing_subclass_config_raises():
    """Multi-key path_tariffs_electric without subclass_config raises ValueError."""
    path_tariffs = {
        "key_a": "tariffs/electric/util_a.json",
        "key_b": "tariffs/electric/util_b.json",
    }
    bldg_data = pl.DataFrame({"bldg_id": [1], "postprocess_group.has_hp": ["true"]})
    with pytest.raises(ValueError, match="subclass_config is required"):
        generate_tariff_map_from_scenario_keys(path_tariffs, bldg_data)


def test_generate_tariff_map_unmatched_value_raises():
    """A building whose group_col value is not covered by any selector raises ValueError."""
    bldg_data = pl.DataFrame(
        {
            "bldg_id": [1, 2],
            "postprocess_group.has_hp": ["true", "unknown_value"],
        }
    )
    subclass_config = {
        "group_col": "has_hp",
        "selectors": {"hp": "true", "non-hp": "false"},
    }
    path_tariffs = {
        "hp": "tariffs/electric/util_hp.json",
        "non-hp": "tariffs/electric/util_nonhp.json",
    }
    with pytest.raises(ValueError, match="did not match any selector"):
        generate_tariff_map_from_scenario_keys(path_tariffs, bldg_data, subclass_config)


def test_generate_tariff_map_selector_key_missing_from_tariffs_raises():
    """A tariff key with no matching entry in subclass_config.selectors raises ValueError."""
    bldg_data = pl.DataFrame({"bldg_id": [1], "postprocess_group.has_hp": ["true"]})
    subclass_config = {
        "group_col": "has_hp",
        "selectors": {"hp": "true"},  # missing "non-hp"
    }
    path_tariffs = {
        "hp": "tariffs/electric/util_hp.json",
        "non-hp": "tariffs/electric/util_nonhp.json",  # no matching selector
    }
    with pytest.raises(ValueError, match="have no matching entry"):
        generate_tariff_map_from_scenario_keys(path_tariffs, bldg_data, subclass_config)


def test_get_excluded_electric_utilities_union_and_per_state(tmp_path: Path):
    path = tmp_path / "state_configs.yaml"
    path.write_text(
        "\n".join(
            [
                "NJ:",
                '  state_fips: "34"',
                "  excluded_electric_utilities:",
                "    - jcpl",
                "    - ace",
                "NY:",
                '  state_fips: "36"',
                "",
            ]
        )
    )
    assert get_excluded_electric_utilities("NJ", path=path) == frozenset({"jcpl", "ace"})
    assert get_excluded_electric_utilities("NY", path=path) == frozenset()
    assert get_excluded_electric_utilities(path=path) == frozenset({"jcpl", "ace"})
    with pytest.raises(KeyError, match="not found"):
        get_excluded_electric_utilities("ZZ", path=path)


def _write_scenario(tmp_path: Path, utility: str) -> Path:
    """Write a utility assignment, metadata and a one-run scenario YAML under tmp_path/config."""
    path_ua = tmp_path / "utility_assignment.parquet"
    pl.DataFrame({"bldg_id": [1, 2, 3], "sb.electric_utility": ["pseg", "jcpl", "pseg"]}).write_parquet(path_ua)
    path_meta = tmp_path / "metadata-sb.parquet"
    pl.DataFrame({"bldg_id": [1, 2, 3], "postprocess_group.has_hp": [True, False, False]}).write_parquet(path_meta)

    path_config = tmp_path / "config"
    (path_config / "tariff_maps").mkdir(parents=True)
    path_scenario = path_config / "scenarios" / f"scenarios_{utility}.yaml"
    path_scenario.parent.mkdir()
    run = {
        "utility": utility,
        "path_resstock_metadata": str(path_meta),
        "path_utility_assignment": str(path_ua),
        "path_tariff_maps_electric": f"tariff_maps/electric/{utility}_default.csv",
        "path_tariffs_electric": {"all": f"tariffs/electric/{utility}_default.json"},
    }
    path_scenario.write_text(yaml.safe_dump({"runs": {f"nj_{utility}_default_precalc_delivery": run}}))
    return path_scenario


def test_write_tariff_maps_maps_only_the_runs_utility(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(write_tariff_maps_from_scenario, "EXCLUDED_ELECTRIC_UTILITIES", frozenset({"jcpl"}))
    path_scenario = _write_scenario(tmp_path, "pseg")

    write_tariff_maps_from_scenario.main(path_scenario)

    result = pl.read_csv(tmp_path / "config/tariff_maps/electric/pseg_default.csv").sort("bldg_id")
    assert result["bldg_id"].to_list() == [1, 3]
    assert result["tariff_key"].to_list() == ["pseg_default", "pseg_default"]


def test_write_tariff_maps_excluded_utility_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    """A run for an excluded electric utility stops with an error and writes no map."""
    monkeypatch.setattr(write_tariff_maps_from_scenario, "EXCLUDED_ELECTRIC_UTILITIES", frozenset({"jcpl"}))
    path_scenario = _write_scenario(tmp_path, "jcpl")

    with pytest.raises(SystemExit):
        write_tariff_maps_from_scenario.main(path_scenario)

    assert "excluded_electric_utilities" in capsys.readouterr().err
    assert not (tmp_path / "config/tariff_maps/electric").exists()
