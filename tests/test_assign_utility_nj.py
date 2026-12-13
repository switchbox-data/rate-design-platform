"""Tests for NJ utility assignment (NJDEP polygons, cell-keyed draw)."""

from __future__ import annotations

import geopandas as gpd
import polars as pl
import pytest
from shapely.geometry import Point, box

from data.resstock.utility_assignment.assign_utility import SUPPORTED_UTILITY_STATES
from data.resstock.utility_assignment.assign_utility_nj import (
    ELECTRIC_LABEL_TO_STD_NAME,
    GAS_LABEL_TO_STD_NAME,
    MUNICIPAL_NAME_TO_STD_NAME,
    UNNAMED_MUNICIPAL_PLACE_TO_STD_NAME,
    assign_utility_nj,
    standardize_njdep_electric,
    standardize_njdep_gas,
)
from utils.utility_codes import (
    get_eia176_operator_id_to_std_name,
    get_eia_utility_id_to_std_name,
    get_utilities_for_state,
)

CRS = 3424


def _places() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame({"NAME": ["Vineland", "Millville"]}, geometry=[box(0, 0, 4, 10), box(6, 0, 10, 4)], crs=CRS)


def _raw_electric() -> gpd.GeoDataFrame:
    """NJDEP-shaped electric layer: ACE everywhere, an unnamed municipal polygon inside Vineland."""
    return gpd.GeoDataFrame(
        {"LABEL": ["ACE", "Municipal", "PSE&G"], "NAME": ["Atlantic City Electric", " ", "Public Service"]},
        geometry=[box(3, 0, 10, 10), box(0, 0, 3, 10), box(10, 0, 20, 10)],
        crs=CRS,
    )


def _raw_gas() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame({"LABEL": ["SJG", "PSE&G"]}, geometry=[box(0, 0, 10, 10), box(10, 0, 20, 10)], crs=CRS)


def test_nj_is_a_supported_utility_state() -> None:
    assert "NJ" in SUPPORTED_UTILITY_STATES


def test_label_maps_cover_exactly_the_nj_utilities_in_the_crosswalk() -> None:
    electric = (
        set(ELECTRIC_LABEL_TO_STD_NAME.values())
        | set(MUNICIPAL_NAME_TO_STD_NAME.values())
        | set(UNNAMED_MUNICIPAL_PLACE_TO_STD_NAME.values())
    )
    assert electric == set(get_utilities_for_state("NJ", "electric"))
    assert set(GAS_LABEL_TO_STD_NAME.values()) == set(get_utilities_for_state("NJ", "gas"))


def test_nj_eia_ids_map_to_std_names() -> None:
    electric = get_eia_utility_id_to_std_name("NJ")
    assert electric[15477] == "pseg"
    assert electric[9726] == "jcpl"
    assert electric[963] == "ace"
    assert electric[16213] == "reco"
    # Every NJ electric utility has an EIA-861 id, the small municipals included.
    assert set(electric.values()) == set(get_utilities_for_state("NJ", "electric"))
    assert get_eia176_operator_id_to_std_name("NJ") == {
        "17611456NJ": "pseg",
        "17610087NJ": "njng",
        "17612684NJ": "sjg",
        "17672173NJ": "etg",
    }


def test_standardize_electric_maps_labels_and_names_the_blank_municipal() -> None:
    out = standardize_njdep_electric(_raw_electric(), _places())
    assert out["utility"].tolist() == ["ace", "vineland_muni", "pseg"]
    assert list(out.columns) == ["utility", "geometry"]


def test_standardize_electric_maps_named_municipals() -> None:
    raw = _raw_electric()
    raw.loc[1, "NAME"] = "Municipal- South River"
    assert standardize_njdep_electric(raw, _places())["utility"].tolist() == ["ace", "south_river_muni", "pseg"]


def test_standardize_electric_rejects_an_unknown_label() -> None:
    raw = _raw_electric()
    raw.loc[0, "LABEL"] = "New Utility"
    with pytest.raises(ValueError, match="New Utility"):
        standardize_njdep_electric(raw, _places())


def test_standardize_electric_rejects_a_blank_municipal_outside_a_known_place() -> None:
    raw = _raw_electric()
    raw.loc[1, "geometry"] = box(7, 1, 9, 3)  # inside Millville, which has no municipal utility
    with pytest.raises(ValueError, match="no std_name"):
        standardize_njdep_electric(raw, _places())


def test_standardize_gas_maps_labels_and_rejects_unknown() -> None:
    assert standardize_njdep_gas(_raw_gas())["utility"].tolist() == ["sjg", "pseg"]
    raw = _raw_gas()
    raw.loc[0, "LABEL"] = "Mystery Gas"
    with pytest.raises(ValueError, match="Mystery Gas"):
        standardize_njdep_gas(raw)


def test_assign_utility_nj_draws_by_cell_and_gates_gas() -> None:
    """One PUMA with a Vineland cell split between the municipal utility and ACE, and a second PUMA."""
    pumas = gpd.GeoDataFrame(
        {"PUMACE10": ["02400", "00100"]}, geometry=[box(0, 0, 10, 10), box(10, 0, 20, 10)], crs=CRS
    )
    blocks = gpd.GeoDataFrame(
        {
            "block_geoid": ["340110001001000", "340110001001001", "340110001001002", "340130001001000"],
            "housing_units": [300, 100, 200, 500],
            "gas_heated_homes": [150.0, 50.0, 100.0, 400.0],
        },
        # Vineland inside the municipal polygon, Vineland inside ACE, Millville (ACE), the PSE&G PUMA.
        geometry=[Point(1, 5), Point(3.5, 5), Point(8, 2), Point(15, 5)],
        crs=CRS,
    )
    n = 300
    metadata = pl.LazyFrame(
        {
            "bldg_id": list(range(1, 3 * n + 1)),
            "in.puma": ["G34002400"] * (2 * n) + ["G34000100"] * n,
            "in.county": ["G3400110"] * (2 * n) + ["G3400130"] * n,
            "in.city": ["NJ, Vineland"] * n + ["In another census Place"] * n + ["Not in a census Place"] * n,
            "in.heating_fuel": ["Natural Gas"] * (3 * n),
            "has_natgas_connection": [i % 2 == 0 for i in range(3 * n)],
            # Stale columns from an earlier run must be replaced, not duplicated.
            "sb.electric_utility": ["old"] * (3 * n),
        }
    )

    out = assign_utility_nj(
        metadata,
        standardize_njdep_electric(_raw_electric(), _places()),
        standardize_njdep_gas(_raw_gas()),
        pumas,
        _places(),
        blocks,
        state_crs=CRS,
    ).collect()

    assert out.height == 3 * n
    assert out.columns.count("sb.electric_utility") == 1
    assert "in.heating_fuel" in out.columns

    vineland = out.filter(pl.col("in.city") == "NJ, Vineland")["sb.electric_utility"]
    assert set(vineland.unique()) == {"vineland_muni", "ace"}
    assert vineland.eq("vineland_muni").mean() == pytest.approx(0.75, abs=0.08)
    # Buildings outside Vineland cannot draw the municipal utility.
    assert out.filter(pl.col("in.city") == "In another census Place")["sb.electric_utility"].unique().to_list() == [
        "ace"
    ]
    assert out.filter(pl.col("in.puma") == "G34000100")["sb.electric_utility"].unique().to_list() == ["pseg"]

    with_gas = out.filter(pl.col("has_natgas_connection"))
    assert out.filter(~pl.col("has_natgas_connection"))["sb.gas_utility"].null_count() == 3 * n // 2
    assert with_gas["sb.gas_utility"].null_count() == 0
    assert with_gas.filter(pl.col("in.puma") == "G34002400")["sb.gas_utility"].unique().to_list() == ["sjg"]
    assert with_gas.filter(pl.col("in.puma") == "G34000100")["sb.gas_utility"].unique().to_list() == ["pseg"]
