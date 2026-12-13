"""Tests for the cell-keyed (PUMA, county, city) utility assignment helpers."""

from __future__ import annotations

import geopandas as gpd
import numpy as np
import polars as pl
import pytest
from shapely.geometry import Point, box

from utils.data_prep.resstock.utility_assignment.utils import (
    CITY_NO_PLACE,
    CITY_OTHER_PLACE,
    add_block_cells,
    calculate_cell_utility_probabilities,
    calculate_cell_utility_weights,
    carve_out_contained_territories,
    resstock_named_cities,
    sample_utility_per_cell,
)

CRS = 3424
CELL = ["puma", "county", "city"]


def _blocks(rows: list[tuple[str, int, float, float]]) -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {"block_geoid": [r[0] for r in rows], "housing_units": [r[1] for r in rows]},
        geometry=[Point(r[2], r[3]) for r in rows],
        crs=CRS,
    )


def _cell_blocks(rows: list[tuple[str, str, str, str, float, float, float]]) -> gpd.GeoDataFrame:
    """Blocks that already carry their cell: (geoid, puma, county, city, weight, x, y)."""
    return gpd.GeoDataFrame(
        {
            "block_geoid": [r[0] for r in rows],
            "puma": [r[1] for r in rows],
            "county": [r[2] for r in rows],
            "city": [r[3] for r in rows],
            "housing_units": [r[4] for r in rows],
        },
        geometry=[Point(r[5], r[6]) for r in rows],
        crs=CRS,
    )


def test_resstock_named_cities_keeps_only_this_states_names() -> None:
    cities = ["NJ, Vineland", "NJ, Newark", CITY_OTHER_PLACE, CITY_NO_PLACE, "NY, New York", "NJ, Vineland"]
    assert resstock_named_cities(cities, "NJ") == ["Newark", "Vineland"]


def test_add_block_cells_tags_puma_county_and_city() -> None:
    pumas = gpd.GeoDataFrame(
        {"PUMACE10": ["00100", "00200"]}, geometry=[box(0, 0, 10, 10), box(10, 0, 20, 10)], crs=CRS
    )
    places = gpd.GeoDataFrame(
        {"NAME": ["Vineland", "Smallville"]}, geometry=[box(0, 0, 4, 4), box(12, 0, 14, 4)], crs=CRS
    )
    blocks = _blocks(
        [
            ("340110001001000", 10, 2, 2),  # named place
            ("340110001001001", 20, 8, 8),  # no place
            ("340010001001002", 30, 13, 2),  # a place ResStock does not name
            ("340010001001003", 40, 21, 5),  # just outside every PUMA polygon
        ]
    )

    out = add_block_cells(blocks, pumas, places, ["Vineland"], "NJ", CRS)

    assert out["puma"].tolist() == ["00100", "00100", "00200", "00200"]
    assert out["county"].tolist() == ["011", "011", "001", "001"]
    assert out["city"].tolist() == ["NJ, Vineland", CITY_NO_PLACE, CITY_OTHER_PLACE, CITY_NO_PLACE]
    assert out["housing_units"].tolist() == [10, 20, 30, 40]


def test_add_block_cells_rejects_a_named_city_missing_from_places() -> None:
    pumas = gpd.GeoDataFrame({"PUMACE10": ["00100"]}, geometry=[box(0, 0, 10, 10)], crs=CRS)
    places = gpd.GeoDataFrame({"NAME": ["Smallville"]}, geometry=[box(0, 0, 4, 4)], crs=CRS)
    with pytest.raises(ValueError, match="Vineland"):
        add_block_cells(_blocks([("340110001001000", 10, 2, 2)]), pumas, places, ["Vineland"], "NJ", CRS)


def test_add_block_cells_rejects_two_places_with_a_named_citys_name() -> None:
    pumas = gpd.GeoDataFrame({"PUMACE10": ["00100"]}, geometry=[box(0, 0, 10, 10)], crs=CRS)
    places = gpd.GeoDataFrame({"NAME": ["Vineland", "Vineland"]}, geometry=[box(0, 0, 4, 4), box(5, 5, 9, 9)], crs=CRS)
    with pytest.raises(ValueError, match="More than one"):
        add_block_cells(_blocks([("340110001001000", 10, 2, 2)]), pumas, places, ["Vineland"], "NJ", CRS)


def test_weights_count_homes_split_overlaps_and_leave_out_gaps() -> None:
    utilities = gpd.GeoDataFrame(
        {"utility": ["ace", "vineland_muni", "ace"]},
        # Two ace polygons that touch, and a municipal polygon overlapping ace on x in [4, 6].
        geometry=[box(4, 0, 10, 10), box(0, 0, 6, 10), box(10, 0, 20, 10)],
        crs=CRS,
    )
    blocks = _cell_blocks(
        [
            ("a", "00100", "011", "NJ, Vineland", 100, 2, 5),  # municipal only
            ("b", "00100", "011", "NJ, Vineland", 60, 5, 5),  # both: split 30 / 30
            ("c", "00100", "011", CITY_NO_PLACE, 50, 15, 5),  # ace only
            ("d", "00100", "011", CITY_NO_PLACE, 999, 50, 50),  # outside every polygon: left out
        ]
    )

    weights = calculate_cell_utility_weights(blocks, utilities, CRS, weight_col="housing_units")

    got = {(r["city"], r["utility"]): r["weight"] for r in weights.iter_rows(named=True)}
    assert got == {
        ("NJ, Vineland", "vineland_muni"): pytest.approx(130.0),
        ("NJ, Vineland", "ace"): pytest.approx(30.0),
        (CITY_NO_PLACE, "ace"): pytest.approx(50.0),
    }


def test_a_territory_inside_another_takes_every_block_they_share() -> None:
    utilities = gpd.GeoDataFrame(
        # The town is drawn on top of jcpl, with 5% of it past jcpl's shoreline.
        {"utility": ["jcpl", "lavallette_muni"]},
        geometry=[box(0, 0, 100, 100), box(90, 40, 100.5, 60)],
        crs=CRS,
    )
    blocks = _cell_blocks(
        [
            ("a", "00100", "029", CITY_OTHER_PLACE, 80, 95, 50),  # inside both
            ("b", "00100", "029", CITY_OTHER_PLACE, 20, 100.3, 50),  # town only
            ("c", "00100", "029", CITY_OTHER_PLACE, 400, 50, 50),  # jcpl only
        ]
    )

    weights = calculate_cell_utility_weights(blocks, utilities, CRS, weight_col="housing_units")
    split = calculate_cell_utility_weights(
        blocks, utilities, CRS, weight_col="housing_units", contained_min_area_share=None
    )

    assert dict(zip(weights["utility"], weights["weight"], strict=True)) == {"jcpl": 400.0, "lavallette_muni": 100.0}
    assert dict(zip(split["utility"], split["weight"], strict=True)) == {"jcpl": 440.0, "lavallette_muni": 60.0}


def test_carve_out_leaves_partial_overlaps_and_near_copies_alone() -> None:
    territories = gpd.GeoDataFrame(
        {"utility": ["butler_muni", "reco", "parent", "subsidiary"]},
        geometry=[
            box(0, 0, 10, 10),  # 30% inside reco
            box(7, 0, 40, 10),
            box(100, 0, 200, 100),  # each of these two is 95% inside the other
            box(105, 0, 205, 100),
        ],
        crs=CRS,
    )

    out = carve_out_contained_territories(territories)

    assert out.geometry.area.tolist() == pytest.approx(territories.geometry.area.tolist())


def test_carve_out_cuts_only_the_outer_territory() -> None:
    territories = gpd.GeoDataFrame(
        {"utility": ["jcpl", "seaside_heights_muni"]},
        geometry=[box(0, 0, 100, 100), box(10, 10, 20, 20)],
        crs=CRS,
    )

    out = carve_out_contained_territories(territories).set_index("utility")

    assert out.geometry.area.to_dict() == pytest.approx({"jcpl": 9900.0, "seaside_heights_muni": 100.0})


def test_probabilities_sum_to_one_and_fall_back_by_level() -> None:
    weights = pl.DataFrame(
        {
            "puma": ["00100", "00100", "00100", "00200"],
            "county": ["011", "011", "011", "001"],
            "city": ["NJ, Vineland", "NJ, Vineland", CITY_NO_PLACE, CITY_NO_PLACE],
            "utility": ["vineland_muni", "ace", "ace", "pseg"],
            "weight": [75.0, 25.0, 100.0, 10.0],
        }
    )
    cells = pl.DataFrame(
        {
            "puma": ["00100", "00100", "00100", "00200"],
            "county": ["011", "011", "033", "001"],
            # Row 2 has no weight in its cell, but its PUMA and county do.
            # Row 3 has no weight in its PUMA and county, but its PUMA does.
            "city": ["NJ, Vineland", CITY_OTHER_PLACE, CITY_NO_PLACE, CITY_NO_PLACE],
        }
    )

    probs = calculate_cell_utility_probabilities(weights, cells)

    sums = probs.group_by(CELL).agg(pl.col("probability").sum())
    assert sums["probability"].to_list() == pytest.approx([1.0] * 4)
    got = {(r["county"], r["city"], r["utility"]): (r["probability"], r["level"]) for r in probs.iter_rows(named=True)}
    assert got[("011", "NJ, Vineland", "vineland_muni")] == (pytest.approx(0.75), "puma/county/city")
    assert got[("011", "NJ, Vineland", "ace")] == (pytest.approx(0.25), "puma/county/city")
    assert got[("011", CITY_OTHER_PLACE, "vineland_muni")] == (pytest.approx(0.375), "puma/county")
    assert got[("011", CITY_OTHER_PLACE, "ace")] == (pytest.approx(0.625), "puma/county")
    assert got[("033", CITY_NO_PLACE, "ace")] == (pytest.approx(0.625), "puma")
    assert got[("001", CITY_NO_PLACE, "pseg")] == (pytest.approx(1.0), "puma/county/city")


def test_probabilities_raise_when_a_puma_has_no_weight() -> None:
    weights = pl.DataFrame(
        {"puma": ["00100"], "county": ["011"], "city": [CITY_NO_PLACE], "utility": ["ace"], "weight": [1.0]}
    )
    cells = pl.DataFrame({"puma": ["00900"], "county": ["011"], "city": [CITY_NO_PLACE]})
    with pytest.raises(ValueError, match="00900"):
        calculate_cell_utility_probabilities(weights, cells)


def _bldgs(n: int) -> pl.DataFrame:
    rng = np.random.RandomState(0)
    return pl.DataFrame(
        {
            # Out of order on purpose: the draw must follow bldg_id order.
            "bldg_id": rng.permutation(n) + 1,
            "puma": ["00100"] * n,
            "county": ["011"] * n,
            "city": ["NJ, Vineland" if i % 2 else CITY_NO_PLACE for i in range(n)],
            "has_natgas_connection": [i % 3 != 0 for i in range(n)],
        }
    )


_PROBS = pl.DataFrame(
    {
        "puma": ["00100"] * 3,
        "county": ["011"] * 3,
        "city": ["NJ, Vineland", "NJ, Vineland", CITY_NO_PLACE],
        "utility": ["vineland_muni", "ace", "ace"],
        "probability": [0.75, 0.25, 1.0],
        "level": ["puma/county/city"] * 3,
    }
)


def test_sample_respects_cells_and_is_reproducible() -> None:
    bldgs = _bldgs(400)

    first = sample_utility_per_cell(bldgs, _PROBS, "sb.electric_utility")
    again = sample_utility_per_cell(bldgs.sample(fraction=1.0, shuffle=True, seed=1), _PROBS, "sb.electric_utility")

    assert first.equals(again)
    assert first["bldg_id"].to_list() == sorted(bldgs["bldg_id"].to_list())
    joined = first.join(bldgs, on="bldg_id")
    outside = joined.filter(pl.col("city") == CITY_NO_PLACE)
    assert outside["sb.electric_utility"].unique().to_list() == ["ace"]
    share = joined.filter(pl.col("city") == "NJ, Vineland")["sb.electric_utility"].eq("vineland_muni").mean()
    assert share == pytest.approx(0.75, abs=0.08)


def test_sample_matches_one_randomstate_choice_per_building() -> None:
    bldgs = _bldgs(50)
    utilities = ["ace", "vineland_muni"]
    p_by_city = {"NJ, Vineland": [0.25, 0.75], CITY_NO_PLACE: [1.0, 0.0]}
    rng = np.random.RandomState(42)
    expected = [str(rng.choice(utilities, p=p_by_city[city])) for city in bldgs.sort("bldg_id")["city"].to_list()]

    got = sample_utility_per_cell(bldgs, _PROBS, "sb.electric_utility", seed=42)

    assert got["sb.electric_utility"].to_list() == expected


def test_sample_gas_only_for_buildings_with_a_connection() -> None:
    bldgs = _bldgs(60)

    got = sample_utility_per_cell(bldgs, _PROBS, "sb.gas_utility", only_with_gas_connection=True).join(
        bldgs, on="bldg_id"
    )

    assert got.filter(~pl.col("has_natgas_connection"))["sb.gas_utility"].null_count() == 20
    assert got.filter(pl.col("has_natgas_connection"))["sb.gas_utility"].null_count() == 0


def test_sample_raises_for_a_cell_without_probabilities() -> None:
    bldgs = _bldgs(4).with_columns(pl.lit("00900").alias("puma"))
    with pytest.raises(ValueError, match="No probabilities"):
        sample_utility_per_cell(bldgs, _PROBS, "sb.electric_utility")
