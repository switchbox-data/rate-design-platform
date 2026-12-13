"""Utility assignment for ResStock buildings (NJ).

Thin wrapper around the cell-keyed helpers in
``utils.data_prep.resstock.utility_assignment.utils``, providing the NJ
territory source and its label crosswalk.

The public entry point is ``assign_utility()`` — called by the dynamic
dispatch in ``data.resstock.utility_assignment.assign_utility`` with kwargs from
``state_configs.yaml``.  The lower-level ``assign_utility_nj()`` takes
pre-loaded GeoDataFrames and is used directly when GIS data is already
in memory.

Electric and gas utility assignment
------------------------------------
Territories are the polygons the NJ Department of Environmental Protection
(NJDEP) publishes for electric (layer 10) and gas (layer 11) utilities. They
are fetched once, saved locally and on S3, and re-used from there.

Each building draws its utility from the probabilities of its cell: its PUMA,
county and city (``in.puma``, ``in.county``, ``in.city``). A cell's
probabilities are each utility's share of a census-block weight in that cell:
2020 housing units for electric, and homes heated with utility gas for gas
(ACS 2016-2020 table B25040 by block group, spread to blocks by housing
units). Gas is drawn only for buildings with a gas connection.

The method is in
``context/methods/data_prep/resstock/utility_assignment/``, and the NJ choices
are in ``context/decisions/2026_nj_hp_rates/resstock/utility_assignment.md``.

NJ electric utilities:
  - PSE&G, JCP&L, Atlantic City Electric, Rockland Electric
  - Sussex Rural Electric Cooperative
  - Nine municipal utilities: Butler, Lavallette, Madison, Milltown,
    Park Ridge, Pemberton, Seaside Heights, South River, Vineland

NJ gas utilities:
  - PSE&G, New Jersey Natural Gas, South Jersey Gas, Elizabethtown Gas
"""

from __future__ import annotations

from pathlib import Path
from typing import cast

import geopandas as gpd
import polars as pl

from data.resstock.utils import load_state_configs, select_cell_metadata
from utils.data_prep.resstock.utility_assignment.utils import (
    CELL_COLS,
    GIS_CACHE_DIR,
    add_block_cells,
    add_block_gas_heated_homes,
    calculate_cell_utility_probabilities,
    calculate_cell_utility_weights,
    fetch_acs_gas_heated_homes_by_block_group,
    load_arcgis_territories,
    load_census_blocks,
    load_census_places,
    load_pumas,
    print_cell_assignment_summary,
    resstock_named_cities,
    sample_utility_per_cell,
)
from utils.utility_codes import get_utilities_for_state

# ── NJ-specific constants ─────────────────────────────────────────────────────

_STATE = "NJ"
NJ_STATE_FIPS: str = load_state_configs()[_STATE]["state_fips"]

_NJDEP_UTILITIES_SERVICE = "https://mapsdep.nj.gov/arcgis/rest/services/Features/Utilities/MapServer"
NJDEP_TERRITORY_URLS: dict[str, str] = {
    "electric": f"{_NJDEP_UTILITIES_SERVICE}/10/query",
    "gas": f"{_NJDEP_UTILITIES_SERVICE}/11/query",
}
_NJDEP_CACHE_SUBDIR = "njdep"

# NJDEP ``LABEL`` value -> std_name in utils/utility_codes.py.
ELECTRIC_LABEL_TO_STD_NAME: dict[str, str] = {
    "PSE&G": "pseg",
    "JCP&L": "jcpl",
    "ACE": "ace",
    "Rockland Electric": "reco",
    "Cooperative": "sussex_rec",
}
GAS_LABEL_TO_STD_NAME: dict[str, str] = {
    "PSE&G": "pseg",
    "NJNG": "njng",
    "SJG": "sjg",
    "ETOWN": "etg",
}
# Municipal electric polygons all carry LABEL "Municipal"; NAME says which one.
_MUNICIPAL_LABEL = "Municipal"
MUNICIPAL_NAME_TO_STD_NAME: dict[str, str] = {
    "Municipal- Butler": "butler_muni",
    "Municipal- Madison": "madison_muni",
    "Municipal- Milltown": "milltown_muni",
    "Municipal- Park Ridge": "park_ridge_muni",
    "Municipal- Pemberton": "pemberton_muni",
    "Municipal- South River": "south_river_muni",
    "Municipal-Lavallette": "lavallette_muni",
    "Municipal-Seaside Heights": "seaside_heights_muni",
}
# One municipal polygon has a blank NAME. It is identified by the Census place
# that contains a point inside it.
UNNAMED_MUNICIPAL_PLACE_TO_STD_NAME: dict[str, str] = {"Vineland": "vineland_muni"}


# ── NJDEP polygons ────────────────────────────────────────────────────────────


def load_njdep_territories(fuel: str, cache_dir: Path | None = None, upload: bool = True) -> gpd.GeoDataFrame:
    """Load the raw NJDEP territory layer for a fuel: local cache -> S3 -> NJDEP."""
    return load_arcgis_territories(
        url=NJDEP_TERRITORY_URLS[fuel],
        filename=f"njdep_{fuel}_territories.parquet",
        cache_subdir=_NJDEP_CACHE_SUBDIR,
        cache_dir=cache_dir,
        upload=upload,
    )


def _check_std_names(utilities: gpd.GeoDataFrame, fuel: str) -> None:
    unknown = sorted(set(utilities["utility"]) - set(get_utilities_for_state(_STATE, fuel)))
    if unknown:
        raise ValueError(f"{unknown} are not NJ {fuel} utilities in utils/utility_codes.py.")


def standardize_njdep_electric(raw: gpd.GeoDataFrame, places: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Give every NJDEP electric polygon a ``utility`` column of std_names.

    Args:
        raw: NJDEP electric layer with ``LABEL`` and ``NAME``.
        places: Census place polygons with ``NAME``, used to identify a
            municipal polygon whose ``NAME`` is blank.
    """
    out = cast(gpd.GeoDataFrame, raw[["LABEL", "NAME", "geometry"]].copy())
    name = out["NAME"].fillna("").str.strip()
    municipal = out["LABEL"] == _MUNICIPAL_LABEL
    utility = out["LABEL"].map(ELECTRIC_LABEL_TO_STD_NAME)
    utility = utility.where(~municipal, name.map(MUNICIPAL_NAME_TO_STD_NAME))

    unnamed = municipal & (name == "")
    if unnamed.any():
        points = gpd.GeoDataFrame(geometry=out.loc[unnamed].geometry.representative_point(), crs=out.crs)
        in_place = gpd.sjoin(points, places[["NAME", "geometry"]].to_crs(out.crs), how="left", predicate="within")
        in_place = in_place[~in_place.index.duplicated()]
        utility.loc[unnamed] = in_place["NAME"].map(UNNAMED_MUNICIPAL_PLACE_TO_STD_NAME)

    if utility.isna().any():
        unmapped = out.loc[utility.isna(), ["LABEL", "NAME"]].drop_duplicates().to_dict("records")
        raise ValueError(f"NJDEP electric polygons with no std_name: {unmapped}. Extend the maps in this module.")
    out["utility"] = utility
    _check_std_names(out, "electric")
    return cast(gpd.GeoDataFrame, out[["utility", "geometry"]])


def standardize_njdep_gas(raw: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Give every NJDEP gas polygon a ``utility`` column of std_names."""
    out = cast(gpd.GeoDataFrame, raw[["LABEL", "geometry"]].copy())
    out["utility"] = out["LABEL"].map(GAS_LABEL_TO_STD_NAME)
    if out["utility"].isna().any():
        unmapped = sorted(out.loc[out["utility"].isna(), "LABEL"].astype(str).unique())
        raise ValueError(f"NJDEP gas polygons with no std_name: LABEL {unmapped}. Extend GAS_LABEL_TO_STD_NAME.")
    _check_std_names(out, "gas")
    return cast(gpd.GeoDataFrame, out[["utility", "geometry"]])


# ── Pipeline entry point ──────────────────────────────────────────────────────


def assign_utility(
    metadata: pl.LazyFrame,
    *,
    state_crs: int,
    puma_year: int,
    place_year: int,
    puma_cache_dir: str | None = None,
    territory_cache_dir: str | None = None,
    **_kwargs: object,
) -> pl.LazyFrame:
    """Entry point for dynamic dispatch from ``assign_utility.py``.

    Loads the NJDEP polygons, Census PUMAs, places and blocks, and the ACS
    gas-heated homes, then delegates to :func:`assign_utility_nj`.

    Args:
        metadata: ResStock metadata LazyFrame.
        state_crs: EPSG code for the NJ projected CRS (3424 = NAD83 / New
            Jersey State Plane feet).
        puma_year: Census TIGER/Line PUMA vintage year (2019 for 2010-def).
        place_year: Census TIGER/Line place vintage year. Must be the one
            whose cells match ResStock's ``in.city``.
        puma_cache_dir: Root local directory for the PUMA shapefile cache.
            Defaults to ``paths.gis_cache_dir`` in ``config.yaml``.
        territory_cache_dir: Root local directory for the NJDEP parquets.
            Defaults to ``paths.gis_cache_dir`` in ``config.yaml``.
    """
    territory_cache = Path(territory_cache_dir or GIS_CACHE_DIR)

    print("    Loading NJ Census places ...", flush=True)
    places = load_census_places(_STATE, place_year)

    print("    Loading NJDEP electric and gas territories ...", flush=True)
    electric_polygons = standardize_njdep_electric(load_njdep_territories("electric", territory_cache), places)
    gas_polygons = standardize_njdep_gas(load_njdep_territories("gas", territory_cache))

    print("    Loading NJ Census PUMA shapefiles ...", flush=True)
    pumas = load_pumas(state=_STATE, puma_year=puma_year, cache_dir=Path(puma_cache_dir or GIS_CACHE_DIR))

    print("    Loading NJ 2020 Census blocks and ACS gas-heated homes ...", flush=True)
    blocks = add_block_gas_heated_homes(
        load_census_blocks(_STATE),
        fetch_acs_gas_heated_homes_by_block_group(NJ_STATE_FIPS),
    )

    return assign_utility_nj(
        input_metadata=metadata,
        electric_polygons=electric_polygons,
        gas_polygons=gas_polygons,
        pumas=pumas,
        places=places,
        blocks=blocks,
        state_crs=state_crs,
    )


# ── Core assignment logic ─────────────────────────────────────────────────────


def assign_utility_nj(
    input_metadata: pl.LazyFrame,
    electric_polygons: gpd.GeoDataFrame,
    gas_polygons: gpd.GeoDataFrame,
    pumas: gpd.GeoDataFrame,
    places: gpd.GeoDataFrame,
    blocks: gpd.GeoDataFrame,
    state_crs: int,
    seed: int = 42,
) -> pl.LazyFrame:
    """Assign electric and gas utilities to ResStock buildings in NJ by cell.

    Args:
        input_metadata: ResStock metadata LazyFrame.
        electric_polygons: Electric territories with a ``utility`` column of
            std_names (from :func:`standardize_njdep_electric`).
        gas_polygons: Gas territories with a ``utility`` column of std_names
            (from :func:`standardize_njdep_gas`).
        pumas: Census PUMA polygons with ``PUMACE10``.
        places: Census place polygons with ``NAME``.
        blocks: Census block internal points with ``block_geoid``,
            ``housing_units`` and ``gas_heated_homes`` (from
            :func:`load_census_blocks` and :func:`add_block_gas_heated_homes`).
        state_crs: EPSG code for the NJ projected CRS.
        seed: Random seed for both draws.

    Returns:
        LazyFrame with all original metadata columns plus
        ``sb.electric_utility`` and ``sb.gas_utility``.
    """
    bldgs = cast(pl.DataFrame, select_cell_metadata(input_metadata).collect())
    cells = bldgs.select(CELL_COLS).unique()

    blocks_with_cells = add_block_cells(
        blocks,
        pumas,
        places,
        named_cities=resstock_named_cities(bldgs["city"].unique().to_list(), _STATE),
        state=_STATE,
        state_crs=state_crs,
    )

    electric_probs = calculate_cell_utility_probabilities(
        calculate_cell_utility_weights(
            blocks_with_cells, electric_polygons, state_crs, weight_col="housing_units", label="Electric"
        ),
        cells,
    )
    gas_cells = bldgs.filter(pl.col("has_natgas_connection")).select(CELL_COLS).unique()
    gas_probs = calculate_cell_utility_probabilities(
        calculate_cell_utility_weights(
            blocks_with_cells, gas_polygons, state_crs, weight_col="gas_heated_homes", label="Gas"
        ),
        gas_cells,
    )

    building_elec = sample_utility_per_cell(bldgs, electric_probs, "sb.electric_utility", seed=seed)
    building_gas = sample_utility_per_cell(bldgs, gas_probs, "sb.gas_utility", only_with_gas_connection=True, seed=seed)

    print_cell_assignment_summary(bldgs, electric_probs, building_elec, "sb.electric_utility")
    print_cell_assignment_summary(bldgs, gas_probs, building_gas, "sb.gas_utility", only_with_gas_connection=True)

    building_utilities = building_elec.join(building_gas, on="bldg_id", how="left")
    if building_utilities.height != bldgs.height or building_utilities["bldg_id"].n_unique() != bldgs.height:
        raise ValueError(
            f"Row count mismatch: metadata has {bldgs.height} buildings, "
            f"but the assignment has {building_utilities.height} rows."
        )

    return input_metadata.drop(["sb.electric_utility", "sb.gas_utility"], strict=False).join(
        building_utilities.lazy(), on="bldg_id", how="left"
    )
