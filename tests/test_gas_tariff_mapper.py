"""Tests for gas tariff mapper."""

from collections.abc import Sequence
from pathlib import Path

import polars as pl
import pytest

from utils.data_prep.tariffs.gas.fetch_gas_tariffs_rateacuity import load_config
from utils.data_prep.tariffs.mappers.gas_tariff_mapper import (
    EXCLUDED_GAS_UTILITIES,
    _default_path_load_curve_annual,
    map_gas_tariff,
)
from utils.types import ElectricUtility


def test_excluded_gas_utilities_compiled_from_state_configs():
    """Mapper exclusion set is the union of state_configs.yaml lists."""
    from data.resstock.utils import get_excluded_gas_utilities

    assert get_excluded_gas_utilities() == EXCLUDED_GAS_UTILITIES
    assert get_excluded_gas_utilities("NY") == EXCLUDED_GAS_UTILITIES
    assert "easton_muni" not in EXCLUDED_GAS_UTILITIES


def test_map_gas_tariff_uses_crosswalk_for_tariff_key():
    """map_gas_tariff maps sb.gas_utility (std_name) to tariff_key via crosswalk."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3],
            "sb.electric_utility": ["coned", "coned", "coned"],
            "sb.gas_utility": ["nimo", "nyseg", "coned"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Single-Family Detached",
                "Multi-Family with 2 - 4 Units",
            ],
            "heats_with_natgas": [True, True, True],
            "has_natgas_connection": [True] * 3,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="coned",
    )
    df = result.collect()
    assert df.height == 3
    # nimo -> nimo, nyseg -> nyseg_heating, coned MF 2-4 + heating -> coned_sf_heating (SF = 1-4 units)
    assert df.sort("bldg_id")["tariff_key"].to_list() == ["nimo", "nyseg_heating", "coned_sf_heating"]


def test_map_gas_tariff_coned_building_types():
    """Test coned mapping: non-heating, SF heating, MF heating."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3],
            "sb.electric_utility": ["coned", "coned", "coned"],
            "sb.gas_utility": ["coned", "coned", "coned"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Multi-Family with 5+ units",
                "Multi-Family with 2 - 4 Units",
            ],
            "heats_with_natgas": [False, True, True],
            "has_natgas_connection": [True] * 3,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="coned",
    )
    df = result.collect()
    assert df.height == 3
    assert df.sort("bldg_id")["tariff_key"].to_list() == ["coned_nonheating", "coned_mf_heating", "coned_sf_heating"]


def test_map_gas_tariff_kedny_heating_conditions():
    """Test kedny mapping: SF heating/non-heating; MF gets single rate."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3],
            "sb.electric_utility": ["coned", "coned", "coned"],
            "sb.gas_utility": ["kedny", "kedny", "kedny"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Single-Family Attached",
                "Multi-Family with 5+ units",
            ],
            "heats_with_natgas": [True, False, True],
            "has_natgas_connection": [True] * 3,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="coned",
    )
    df = result.collect()
    assert df.height == 3
    assert df.sort("bldg_id")["tariff_key"].to_list() == ["kedny_sf_heating", "kedny_sf_nonheating", "kedny_mf"]


def test_map_gas_tariff_kedli_all_conditions():
    """Test kedli mapping: SF heating/non-heating; MF (5+) gets single rate."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3, 4],
            "sb.electric_utility": ["coned", "coned", "coned", "coned"],
            "sb.gas_utility": ["kedli", "kedli", "kedli", "kedli"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Single-Family Attached",
                "Multi-Family with 2 - 4 Units",
                "Multi-Family with 5+ units",
            ],
            "heats_with_natgas": [True, False, True, False],
            "has_natgas_connection": [True] * 4,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="coned",
    )
    df = result.collect()
    assert df.height == 4
    # MF 2-4 units counts as SF (1-4 units); only 5+ units gets kedli_mf.
    assert df.sort("bldg_id")["tariff_key"].to_list() == [
        "kedli_sf_heating",
        "kedli_sf_nonheating",
        "kedli_sf_heating",
        "kedli_mf",
    ]


def test_map_gas_tariff_nyseg_heating_conditions():
    """Test nyseg mapping based on heating with natural gas."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2],
            "sb.electric_utility": ["nyseg", "nyseg"],
            "sb.gas_utility": ["nyseg", "nyseg"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Multi-Family with 5+ units",
            ],
            "heats_with_natgas": [True, False],
            "has_natgas_connection": [True] * 2,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="nyseg",
    )
    df = result.collect()
    assert df.height == 2
    assert df.sort("bldg_id")["tariff_key"].to_list() == ["nyseg_heating", "nyseg_nonheating"]


def test_map_gas_tariff_simple_utilities_no_suffix():
    """Test utilities whose tariff_key is the gas utility std_name, without suffix."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3, 4, 5],
            "sb.electric_utility": ["coned", "coned", "coned", "coned", "coned"],
            "sb.gas_utility": ["nimo", "rge", "cenhud", "or", "nfg"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Multi-Family with 2 - 4 Units",
                "Single-Family Attached",
                "Multi-Family with 5+ units",
                "Single-Family Detached",
            ],
            "heats_with_natgas": [True, False, True, True, False],
            "has_natgas_connection": [True] * 5,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="coned",
    )
    df = result.collect()
    assert df.height == 5
    # All use the utility code (std_name), whatever the building type or heating.
    assert df.sort("bldg_id")["tariff_key"].to_list() == ["nimo", "rge", "cenhud", "or", "nfg"]


def test_map_gas_tariff_rie_heating_conditions():
    """Test rie mapping based on heating with natural gas."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3],
            "sb.electric_utility": ["rie", "rie", "rie"],
            "sb.gas_utility": ["rie", "rie", None],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Single-Family Detached",
                "Multi-Family with 5+ units",
            ],
            "heats_with_natgas": [True, False, False],
            "has_natgas_connection": [True] * 3,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="rie",
    )
    df = result.collect()
    assert df.height == 3
    # No gas utility -> null_gas_tariff.
    assert df.sort("bldg_id")["tariff_key"].to_list() == ["rie_heating", "rie_nonheating", "null_gas_tariff"]


def test_map_gas_tariff_null_gas_utility():
    """Test that null gas_utility values get assigned to null_gas_tariff."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2],
            "sb.electric_utility": ["coned", "coned"],
            "sb.gas_utility": [None, "coned"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Single-Family Detached",
            ],
            "heats_with_natgas": [True, True],
            "has_natgas_connection": [True] * 2,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="coned",
    )
    df = result.collect()
    assert df.height == 2
    assert df.sort("bldg_id")["tariff_key"].to_list() == ["null_gas_tariff", "coned_sf_heating"]


def test_map_gas_tariff_small_utilities_become_null():
    """Small utilities (bath, chautauqua, corning, fillmore, reserve, stlaw) map to null_gas_tariff."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3],
            "sb.electric_utility": ["nyseg", "nyseg", "nyseg"],
            "sb.gas_utility": ["bath", "corning", "nyseg"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Multi-Family with 2 - 4 Units",
                "Single-Family Detached",
            ],
            "heats_with_natgas": [True, True, True],
            "has_natgas_connection": [True] * 3,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="nyseg",
    )
    df = result.collect()
    assert df.height == 3
    keys = df.sort("bldg_id")["tariff_key"].to_list()
    assert keys[0] == "null_gas_tariff"  # bath
    assert keys[1] == "null_gas_tariff"  # corning
    assert keys[2] == "nyseg_heating"  # nyseg


def test_map_gas_tariff_ny_keys_match_yaml() -> None:
    """Every tariff_key produced by the mapper for NY utilities exists in rateacuity_tariffs.yaml."""
    project_root = Path(__file__).resolve().parents[1]
    yaml_path = project_root / "rate_design/hp_rates/ny/config/tariffs/gas/rateacuity_tariffs.yaml"
    _state, utilities = load_config(yaml_path)
    valid_tariff_keys = {tk for _u, tariffs in utilities.items() for tk in tariffs}
    # null_gas_tariff is assigned by mapper for small utilities / null gas_utility; not in YAML
    valid_tariff_keys.add("null_gas_tariff")

    # Fixture that hits coned, kedli, kedny in all variants plus other NY gas utilities
    metadata = pl.LazyFrame(
        {
            "bldg_id": list(range(14)),
            "sb.electric_utility": ["coned"] * 7 + ["coned"] * 7,
            "sb.gas_utility": [
                "coned",
                "coned",
                "coned",
                "kedli",
                "kedli",
                "kedli",
                "kedny",
                "kedny",
                "kedny",
                "nimo",
                "nyseg",
                "nyseg",
                "cenhud",
                "rge",
            ],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Single-Family Detached",
                "Multi-Family with 5+ units",
                "Single-Family Detached",
                "Single-Family Detached",
                "Multi-Family with 5+ units",
                "Single-Family Detached",
                "Single-Family Detached",
                "Multi-Family with 5+ units",
                "Single-Family Detached",
                "Single-Family Detached",
                "Single-Family Detached",
                "Single-Family Detached",
                "Single-Family Detached",
            ],
            "heats_with_natgas": [
                False,
                True,
                True,
                True,
                False,
                True,
                True,
                False,
                True,
                True,
                True,
                False,
                True,
                False,
            ],
            "has_natgas_connection": [True] * 14,
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="coned",
    )
    df = result.collect()
    produced_keys = set(df["tariff_key"].to_list())
    missing = produced_keys - valid_tariff_keys
    assert not missing, f"Mapper produced tariff_key(s) not in NY rateacuity_tariffs.yaml: {missing}"


def test_map_gas_tariff_md_single_key_utilities():
    """MD utilities with one residential JSON map to that stem for all buildings."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3],
            "sb.electric_utility": ["bge", "bge", "bge"],
            "sb.gas_utility": ["bge", "columbia_gas_md", "ugi_central_penn"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Multi-Family with 5+ units",
                "Single-Family Attached",
            ],
            "heats_with_natgas": [True, False, True],
            "has_natgas_connection": [True] * 3,
        }
    )
    result = map_gas_tariff(SB_metadata=metadata, electric_utility_name="bge")
    df = (result.collect()).sort("bldg_id")
    assert df["tariff_key"].to_list() == [
        "bge_residential",
        "columbia_gas_md_residential",
        "ugi_central_penn_residential",
    ]


def test_map_gas_tariff_md_washington_gas_heating():
    """Washington Gas splits heating vs non-heating on heats_with_natgas."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3],
            "sb.electric_utility": ["pepco", "pepco", "pepco"],
            "sb.gas_utility": ["washington_gas", "washington_gas", None],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Multi-Family with 5+ units",
                "Single-Family Detached",
            ],
            "heats_with_natgas": [True, False, False],
            "has_natgas_connection": [True] * 3,
        }
    )
    result = map_gas_tariff(SB_metadata=metadata, electric_utility_name="pepco")
    df = (result.collect()).sort("bldg_id")
    assert df["tariff_key"].to_list() == [
        "washington_gas_heating",
        "washington_gas_nonheating",
        "null_gas_tariff",
    ]


def test_map_gas_tariff_md_easton_muni_residential():
    """MD easton_muni maps to easton_muni_residential (combined dist + commodity)."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2],
            "sb.electric_utility": ["bge", "bge"],
            "sb.gas_utility": ["easton_muni", "bge"],
            "in.geometry_building_type_recs": [
                "Single-Family Detached",
                "Single-Family Detached",
            ],
            "heats_with_natgas": [True, True],
            "has_natgas_connection": [True] * 2,
        }
    )
    result = map_gas_tariff(SB_metadata=metadata, electric_utility_name="bge")
    df = (result.collect()).sort("bldg_id")
    assert df["tariff_key"].to_list() == [
        "easton_muni_residential",
        "bge_residential",
    ]


def test_map_gas_tariff_md_chesapeake_res1_res2():
    """Chesapeake territory: county prefix from gas util, RES-1/2 from annual therms."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3, 4, 5, 6],
            "sb.electric_utility": ["choptank"] * 6,
            "sb.gas_utility": [
                "chesapeake_utilities",
                "chesapeake_utilities",
                "elkton_gas",
                "elkton_gas",
                "sandpiper",
                "sandpiper",
            ],
            "in.geometry_building_type_recs": ["Single-Family Detached"] * 6,
            "heats_with_natgas": [True] * 6,
            "has_natgas_connection": [True] * 6,
        }
    )
    # 150 therms is still RES-1; >150 is RES-2.
    annual = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3, 4, 5, 6],
            "annual_gas_therms": [150.0, 150.1, 50.0, 400.0, 149.9, 151.0],
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="choptank",
        annual_gas_therms=annual,
    )
    df = (result.collect()).sort("bldg_id")
    assert df["tariff_key"].to_list() == [
        "chesapeake_main_res1",
        "chesapeake_main_res2",
        "chesapeake_cecil_res1",
        "chesapeake_cecil_res2",
        "chesapeake_worcester_res1",
        "chesapeake_worcester_res2",
    ]


def test_map_gas_tariff_md_chesapeake_requires_annual_therms():
    """Chesapeake buildings without annual_gas_therms raise."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1],
            "sb.electric_utility": ["choptank"],
            "sb.gas_utility": ["sandpiper"],
            "in.geometry_building_type_recs": ["Single-Family Detached"],
            "heats_with_natgas": [True],
            "has_natgas_connection": [True] * 1,
        }
    )
    with pytest.raises(ValueError, match="annual_gas_therms"):
        map_gas_tariff(SB_metadata=metadata, electric_utility_name="choptank")


def test_load_annual_gas_therms_converts_kwh(tmp_path: Path):
    """load_annual_gas_therms converts ResStock kWh to therms."""
    from utils.data_prep.tariffs.mappers.gas_tariff_mapper import KWH_PER_THERM, load_annual_gas_therms

    path = tmp_path / "annual.parquet"
    pl.DataFrame(
        {
            "bldg_id": [1, 2],
            "out.natural_gas.total.energy_consumption.kwh": [
                150.0 * KWH_PER_THERM,
                300.0 * KWH_PER_THERM,
            ],
        }
    ).write_parquet(path)
    df = load_annual_gas_therms(path).collect()
    assert abs(df.filter(pl.col("bldg_id") == 1)["annual_gas_therms"][0] - 150.0) < 1e-9
    assert abs(df.filter(pl.col("bldg_id") == 2)["annual_gas_therms"][0] - 300.0) < 1e-9


def test_default_annual_load_path_uses_sb_release(tmp_path: Path) -> None:
    """The default annual loads come from the same _sb release as metadata."""
    release_sb = tmp_path / "res_2024_amy2018_2_sb"
    annual_dir = release_sb / "load_curve_annual" / "state=MD" / "upgrade=02"
    annual_dir.mkdir(parents=True)

    result = _default_path_load_curve_annual(release_sb / "metadata", "MD", "02")

    assert result == annual_dir


def test_default_annual_load_path_does_not_fall_back_to_raw(
    tmp_path: Path,
) -> None:
    """Missing _sb annual loads must not silently use stale raw annual loads."""
    release_sb = tmp_path / "res_2024_amy2018_2_sb"
    (release_sb / "metadata").mkdir(parents=True)
    raw_annual_dir = tmp_path / "res_2024_amy2018_2" / "load_curve_annual" / "state=MD" / "upgrade=02"
    raw_annual_dir.mkdir(parents=True)

    result = _default_path_load_curve_annual(release_sb / "metadata", "MD", "02")

    assert result is None


def _md_metadata(
    bldg_ids: list[int],
    gas_utilities: Sequence[str | None],
    heats_with_natgas: list[bool],
    electric_utility: str = "bge",
) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "bldg_id": bldg_ids,
            "sb.electric_utility": [electric_utility] * len(bldg_ids),
            "sb.gas_utility": gas_utilities,
            "in.geometry_building_type_recs": ["Single-Family Detached"] * len(bldg_ids),
            "heats_with_natgas": heats_with_natgas,
            "has_natgas_connection": [True] * len(heats_with_natgas),
        }
    )


def test_map_gas_tariff_md_chesapeake_res1_res2_boundary():
    """Chesapeake RES-1/RES-2 boundary: exactly 150 therms is RES-1, not RES-2."""
    metadata = _md_metadata(
        [1, 2, 3, 4],
        ["chesapeake_utilities"] * 4,
        [True] * 4,
        electric_utility="choptank",
    )
    annual = pl.LazyFrame(
        {
            "bldg_id": [1, 2, 3, 4],
            "annual_gas_therms": [0.0, 149.999, 150.0, 150.001],
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="choptank",
        annual_gas_therms=annual,
    )
    df = (result.collect()).sort("bldg_id")
    assert df["tariff_key"].to_list() == [
        "chesapeake_main_res1",
        "chesapeake_main_res1",
        "chesapeake_main_res1",
        "chesapeake_main_res2",
    ]


def test_map_gas_tariff_md_chesapeake_missing_therms_for_one_building():
    """Chesapeake building missing from the annual_gas_therms table raises, even if others are covered."""
    metadata = _md_metadata(
        [1, 2],
        ["sandpiper", "sandpiper"],
        [True, True],
        electric_utility="choptank",
    )
    # bldg_id 2 has no matching row in annual_gas_therms.
    annual = pl.LazyFrame({"bldg_id": [1], "annual_gas_therms": [100.0]})
    with pytest.raises(ValueError, match="annual_gas_therms"):
        map_gas_tariff(
            SB_metadata=metadata,
            electric_utility_name="choptank",
            annual_gas_therms=annual,
        ).collect()


def test_map_gas_tariff_md_non_chesapeake_buildings_do_not_need_therms():
    """Non-Chesapeake MD buildings map correctly even when annual_gas_therms is omitted,
    as long as no Chesapeake-territory gas utility appears in the batch."""
    metadata = _md_metadata(
        [1, 2, 3, 4],
        ["bge", "columbia_gas_md", "ugi_central_penn", None],
        [True, True, True, False],
    )
    result = map_gas_tariff(SB_metadata=metadata, electric_utility_name="bge")
    df = (result.collect()).sort("bldg_id")
    assert df["tariff_key"].to_list() == [
        "bge_residential",
        "columbia_gas_md_residential",
        "ugi_central_penn_residential",
        "null_gas_tariff",
    ]


def test_map_gas_tariff_md_mixed_chesapeake_and_non_chesapeake():
    """A batch with both Chesapeake and non-Chesapeake MD utilities: only Chesapeake
    buildings need annual_gas_therms; others map independently of it."""
    metadata = _md_metadata(
        [1, 2, 3],
        ["bge", "sandpiper", "washington_gas"],
        [True, True, False],
        electric_utility="choptank",
    )
    # Only bldg_id 2 (sandpiper/Chesapeake) needs a therms row.
    annual = pl.LazyFrame({"bldg_id": [2], "annual_gas_therms": [50.0]})
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="choptank",
        annual_gas_therms=annual,
    )
    df = (result.collect()).sort("bldg_id")
    assert df["tariff_key"].to_list() == [
        "bge_residential",
        "chesapeake_worcester_res1",
        "washington_gas_nonheating",
    ]


def test_map_gas_tariff_md_all_gas_utilities_no_unexpected_warning(caplog):
    """No 'unexpected gas_utility' warning is logged for any MD gas utility."""
    md_gas_utilities = [
        "bge",
        "columbia_gas_md",
        "ugi_central_penn",
        "washington_gas",
        "chesapeake_utilities",
        "elkton_gas",
        "sandpiper",
        "easton_muni",
        None,
    ]
    metadata = _md_metadata(
        list(range(len(md_gas_utilities))),
        md_gas_utilities,
        [True] * len(md_gas_utilities),
    )
    annual = pl.LazyFrame(
        {
            "bldg_id": list(range(len(md_gas_utilities))),
            "annual_gas_therms": [50.0] * len(md_gas_utilities),
        }
    )
    with caplog.at_level("WARNING"):
        map_gas_tariff(
            SB_metadata=metadata,
            electric_utility_name="bge",
            annual_gas_therms=annual,
        ).collect()
    assert "unexpected gas_utility" not in caplog.text


def test_map_gas_tariff_md_keys_match_tariff_json_files() -> None:
    """Every non-null tariff_key the mapper can produce for MD has a matching JSON
    file under rate_design/hp_rates/md/config/tariffs/gas/."""
    project_root = Path(__file__).resolve().parents[1]
    tariffs_dir = project_root / "rate_design/hp_rates/md/config/tariffs/gas"
    available_stems = {p.stem for p in tariffs_dir.glob("*.json")}

    # Every MD gas utility, exercised through both heating states and both
    # sides of the Chesapeake RES-1/RES-2 boundary.
    md_gas_utilities = [
        "bge",
        "columbia_gas_md",
        "ugi_central_penn",
        "easton_muni",
        "washington_gas",
        "washington_gas",
        "chesapeake_utilities",
        "chesapeake_utilities",
        "elkton_gas",
        "elkton_gas",
        "sandpiper",
        "sandpiper",
    ]
    heats_with_natgas = [
        True,
        True,
        True,
        True,
        True,
        False,
        True,
        True,
        True,
        True,
        True,
        True,
    ]
    bldg_ids = list(range(len(md_gas_utilities)))
    metadata = _md_metadata(bldg_ids, md_gas_utilities, heats_with_natgas)
    annual = pl.LazyFrame(
        {
            "bldg_id": bldg_ids,
            "annual_gas_therms": [
                0.0,
                0.0,
                0.0,
                0.0,
                0.0,
                0.0,
                50.0,  # chesapeake_utilities RES-1
                400.0,  # chesapeake_utilities RES-2
                50.0,  # elkton_gas RES-1
                400.0,  # elkton_gas RES-2
                50.0,  # sandpiper RES-1
                400.0,  # sandpiper RES-2
            ],
        }
    )
    result = map_gas_tariff(
        SB_metadata=metadata,
        electric_utility_name="bge",
        annual_gas_therms=annual,
    )
    df = result.collect()
    produced_keys = set(df["tariff_key"].to_list()) - {"null_gas_tariff"}
    missing = produced_keys - available_stems
    assert not missing, f"Mapper produced MD tariff_key(s) with no matching JSON file: {missing}"


# ── CT gas tariff mapper tests ────────────────────────────────────────────────


def _ct_metadata(
    bldg_ids: list[int],
    gas_utilities: Sequence[str | None],
    building_types: list[str],
    heats_with_natgas: list[bool],
    electric_utility: str = "ct_eversource",
) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "bldg_id": bldg_ids,
            "sb.electric_utility": [electric_utility] * len(bldg_ids),
            "sb.gas_utility": gas_utilities,
            "in.geometry_building_type_recs": building_types,
            "heats_with_natgas": heats_with_natgas,
            "has_natgas_connection": [True] * len(heats_with_natgas),
        }
    )


_CT_BUILDING_TYPES = [
    "Single-Family Detached",
    "Single-Family Attached",
    "Multi-Family with 2 - 4 Units",
    "Multi-Family with 5+ units",
]
_CT_LANDLORD_TARIFF_KEYS = {
    "ct_natural_gas_mf",
    "southern_ct_gas_mf",
    "yankee_gas_mf",
    "norwich_muni_mf",
}


def test_map_gas_tariff_ct_building_size_does_not_change_key():
    """Every CT dwelling gets the individually metered schedule, at any building size.

    Crosses each gas utility with each ResStock building type and both heating
    flags, for both electric IOUs. Master-meter keys are never produced, and a
    5+ unit building gets the same key as a single-family building with the
    same gas utility and heating fuel.
    """
    gas_utilities: list[str | None] = [
        "ct_natural_gas",
        "southern_ct_gas",
        "yankee_gas",
        "norwich_muni",
        None,
    ]
    cases: list[tuple[str | None, str, bool]] = [
        (gas, building_type, heats)
        for gas in gas_utilities
        for building_type in _CT_BUILDING_TYPES
        for heats in (True, False)
    ]
    bldg_ids = list(range(1, len(cases) + 1))

    def expected_key(gas: str | None, heats: bool) -> str:
        if gas is None:
            return "null_gas_tariff"
        if gas == "norwich_muni":
            return "norwich_muni_general"
        return f"{gas}_{'heating' if heats else 'nonheating'}"

    expected = {bldg_id: expected_key(gas, heats) for bldg_id, (gas, _, heats) in zip(bldg_ids, cases, strict=True)}

    electric_utilities: tuple[ElectricUtility, ...] = ("ct_eversource", "ct_ui")
    for electric_utility in electric_utilities:
        metadata = _ct_metadata(
            bldg_ids=bldg_ids,
            gas_utilities=[gas for gas, _, _ in cases],
            building_types=[building_type for _, building_type, _ in cases],
            heats_with_natgas=[heats for _, _, heats in cases],
            electric_utility=electric_utility,
        )
        df = map_gas_tariff(
            SB_metadata=metadata,
            electric_utility_name=electric_utility,
        ).collect()
        got = dict(zip(df["bldg_id"].to_list(), df["tariff_key"].to_list(), strict=True))
        assert got == expected
        assert _CT_LANDLORD_TARIFF_KEYS.isdisjoint(got.values())


def test_map_gas_tariff_ct_no_unexpected_warning(caplog):
    """No 'unexpected gas_utility' warning for any CT gas utility."""
    ct_gas_utilities: list[str | None] = [
        "ct_natural_gas",
        "southern_ct_gas",
        "yankee_gas",
        "norwich_muni",
        None,
    ]
    metadata = _ct_metadata(
        bldg_ids=list(range(len(ct_gas_utilities))),
        gas_utilities=ct_gas_utilities,
        building_types=["Single-Family Detached"] * len(ct_gas_utilities),
        heats_with_natgas=[True] * len(ct_gas_utilities),
    )
    with caplog.at_level("WARNING"):
        map_gas_tariff(
            SB_metadata=metadata,
            electric_utility_name="ct_eversource",
        ).collect()
    assert "unexpected gas_utility" not in caplog.text


def test_map_gas_tariff_ct_keys_match_tariff_json_files() -> None:
    """Every non-null tariff_key the mapper produces for CT has a matching JSON."""
    project_root = Path(__file__).resolve().parents[1]
    tariffs_dir = project_root / "rate_design/hp_rates/ct/config/tariffs/gas"
    available_stems = {p.stem for p in tariffs_dir.glob("*.json")}

    # Exercise every CT gas utility in all relevant variants.
    metadata = _ct_metadata(
        bldg_ids=list(range(14)),
        gas_utilities=[
            "ct_natural_gas",
            "ct_natural_gas",
            "ct_natural_gas",
            "southern_ct_gas",
            "southern_ct_gas",
            "southern_ct_gas",
            "yankee_gas",
            "yankee_gas",
            "yankee_gas",
            "norwich_muni",
            "norwich_muni",
            None,
            None,
            None,
        ],
        building_types=[
            "Single-Family Detached",
            "Single-Family Detached",
            "Multi-Family with 5+ units",
            "Single-Family Detached",
            "Single-Family Detached",
            "Multi-Family with 5+ units",
            "Single-Family Detached",
            "Single-Family Detached",
            "Multi-Family with 5+ units",
            "Single-Family Detached",
            "Multi-Family with 5+ units",
            "Single-Family Detached",
            "Single-Family Detached",
            "Single-Family Detached",
        ],
        heats_with_natgas=[
            False,
            True,
            True,
            False,
            True,
            True,
            False,
            True,
            True,
            True,
            False,
            True,
            False,
            True,
        ],
    )
    result = map_gas_tariff(SB_metadata=metadata, electric_utility_name="ct_eversource")
    df = result.collect()
    produced_keys = set(df["tariff_key"].to_list()) - {"null_gas_tariff"}
    missing = produced_keys - available_stems
    assert not missing, f"Mapper produced CT tariff_key(s) with no matching JSON file: {missing}"


# ── NJ gas tariff mapper tests ────────────────────────────────────────────────

_NJ_TARIFFS_DIR = Path(__file__).resolve().parents[1] / "rate_design/hp_rates/nj/config/tariffs/gas"
_NJ_GAS_UTILITIES = ["pseg", "njng", "sjg", "etg"]
_NJ_BUILDING_TYPES = [
    "Mobile Home",
    "Single-Family Detached",
    "Single-Family Attached",
    "Multi-Family with 2 - 4 Units",
    "Multi-Family with 5+ units",
]


def _nj_metadata(rows: list[tuple[str | None, str, bool]]) -> pl.LazyFrame:
    """Metadata for PSE&G electric buildings from (gas utility, building type, heats with gas) rows."""
    return pl.LazyFrame(
        {
            "bldg_id": list(range(len(rows))),
            "sb.electric_utility": ["pseg"] * len(rows),
            "sb.gas_utility": [r[0] for r in rows],
            "in.geometry_building_type_recs": [r[1] for r in rows],
            "heats_with_natgas": [r[2] for r in rows],
            "has_natgas_connection": [True] * len(rows),
        },
        schema_overrides={"sb.gas_utility": pl.String},
    )


@pytest.mark.parametrize(
    "gas_utility,heats_with_natgas,expected_key",
    [
        ("pseg", True, "pseg_residential"),
        ("pseg", False, "pseg_residential"),
        ("njng", True, "njng_heating"),
        ("njng", False, "njng_nonheating"),
        ("sjg", True, "sjg_heating"),
        ("sjg", False, "sjg_nonheating"),
        ("etg", True, "etg_heating"),
        ("etg", False, "etg_nonheating"),
        (None, False, "null_gas_tariff"),
    ],
)
def test_map_gas_tariff_nj_key_by_utility_and_heating(
    gas_utility: str | None, heats_with_natgas: bool, expected_key: str
) -> None:
    """NJ keys depend on the gas utility and, except for PSE&G, the heating fuel; never on building size."""
    metadata = _nj_metadata([(gas_utility, building_type, heats_with_natgas) for building_type in _NJ_BUILDING_TYPES])
    df = map_gas_tariff(SB_metadata=metadata, electric_utility_name="pseg").collect()
    assert df["tariff_key"].to_list() == [expected_key] * len(_NJ_BUILDING_TYPES)


def test_map_gas_tariff_nj_no_unexpected_warning(caplog) -> None:
    """All four NJ gas utilities are expected by the mapper."""
    metadata = _nj_metadata([(u, "Single-Family Detached", True) for u in _NJ_GAS_UTILITIES])
    with caplog.at_level("WARNING"):
        map_gas_tariff(SB_metadata=metadata, electric_utility_name="pseg").collect()
    assert "unexpected gas_utility" not in caplog.text


def test_map_gas_tariff_nj_keys_match_yaml_and_tariff_json_files() -> None:
    """Every key the mapper can produce for NJ is fetched and has a JSON, and nothing else is fetched."""
    _state, utilities = load_config(_NJ_TARIFFS_DIR / "rateacuity_tariffs.yaml")
    yaml_keys = {key for tariffs in utilities.values() for key in tariffs}
    json_stems = {p.stem for p in _NJ_TARIFFS_DIR.glob("*.json")}

    metadata = _nj_metadata(
        [(u, "Single-Family Detached", heats) for u in [*_NJ_GAS_UTILITIES, None] for heats in (True, False)]
    )
    df = map_gas_tariff(SB_metadata=metadata, electric_utility_name="pseg").collect()
    produced_keys = set(df["tariff_key"].to_list())

    assert produced_keys - {"null_gas_tariff"} == yaml_keys
    assert produced_keys == json_stems


def test_nj_pseg_residential_bills_the_balancing_charge_as_a_baseline_excess_charge() -> None:
    """pseg_residential keeps the Balancing Charge out of its rates and carries it as its own entry."""
    import json

    from utils.bills.gas_bills import parse_baseline_excess_charge

    tariff = json.loads((_NJ_TARIFFS_DIR / "pseg_residential.json").read_text())
    charge = parse_baseline_excess_charge(tariff, "pseg_residential")
    assert charge is not None
    assert charge.name == "Balancing Charge"
    assert charge.baseline_months == (6, 7, 8, 9)
    assert charge.charge_months == (1, 2, 3, 4, 5, 10, 11, 12)
    # No other NJ tariff has such a charge.
    for path in _NJ_TARIFFS_DIR.glob("*.json"):
        if path.stem != "pseg_residential":
            assert parse_baseline_excess_charge(json.loads(path.read_text()), path.stem) is None, path.stem


@pytest.mark.parametrize(
    "electric_utility,gas_utility",
    [
        ("coned", "coned"),
        ("coned", "kedny"),
        ("rie", "rie"),
        ("bge", "bge"),
        ("pepco", "washington_gas"),
        ("ct_eversource", "yankee_gas"),
        ("pseg", "pseg"),
        ("pseg", "njng"),
    ],
)
def test_map_gas_tariff_no_gas_connection_gets_null_tariff(electric_utility: ElectricUtility, gas_utility: str) -> None:
    """A building with a gas utility but no gas connection in the upgrade gets null_gas_tariff.

    The utility assignment is built from the baseline, so a home that stops
    using gas after an upgrade keeps its sb.gas_utility. has_natgas_connection
    is the upgrade's own and decides whether the home has a gas bill.
    """
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1, 2],
            "sb.electric_utility": [electric_utility] * 2,
            "sb.gas_utility": [gas_utility] * 2,
            "in.geometry_building_type_recs": ["Single-Family Detached"] * 2,
            "heats_with_natgas": [False] * 2,
            "has_natgas_connection": [True, False],
        }
    )
    df = map_gas_tariff(SB_metadata=metadata, electric_utility_name=electric_utility).collect().sort("bldg_id")
    connected_key, disconnected_key = df["tariff_key"].to_list()
    assert connected_key != "null_gas_tariff"
    assert disconnected_key == "null_gas_tariff"


def test_map_gas_tariff_requires_has_natgas_connection() -> None:
    """Metadata without has_natgas_connection is an error, not a silent fall back to the gas utility."""
    metadata = pl.LazyFrame(
        {
            "bldg_id": [1],
            "sb.electric_utility": ["pseg"],
            "sb.gas_utility": ["pseg"],
            "in.geometry_building_type_recs": ["Single-Family Detached"],
            "heats_with_natgas": [False],
        }
    )
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="has_natgas_connection"):
        map_gas_tariff(SB_metadata=metadata, electric_utility_name="pseg").collect()
