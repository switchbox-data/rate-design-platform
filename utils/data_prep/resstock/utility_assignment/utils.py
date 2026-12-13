"""State-generic helpers for GIS-based utility assignment.

Functions in this module are reusable across any state that uses PUMA-level
probability tables to assign electric/gas utilities to ResStock buildings.
State-specific logic (e.g. excluded gas utilities, utility name maps) stays
in the state-specific modules (``assign_utility_ny.py``, etc.).

This module is intentionally *below* the orchestration layer
(``assign_utility.py``) and the state-specific modules in the import
hierarchy, so there are no circular-import concerns.

In addition to the probability/assignment helpers, this module provides
state-generic *fetch and cache* utilities for GIS data (PUMA shapefiles,
national HIFLD utility boundaries).  State-specific modules (e.g.
``assign_utility_md.py``) import these and pass state-specific constants
(state code, CRS, PUMA year, etc.).

The last section keys the assignment on *cells* (PUMA, county and city)
instead of PUMA alone.  The method is in
``context/methods/data_prep/resstock/utility_assignment/``.
"""

from __future__ import annotations

import contextlib
import io
import os
import subprocess
import time
import zipfile
from collections.abc import Iterable
from pathlib import Path
from typing import cast

import geopandas as gpd
import httpx
import numpy as np
import pandas as pd
import polars as pl
import yaml
from cloudpathlib import S3Path
from dotenv import load_dotenv
from pygris import blocks as pygris_blocks
from pygris import places as pygris_places
from pygris import pumas as pygris_pumas

from data.resstock.constants import CONFIG_PATH
from utils import get_project_root
from utils.utility_codes import get_hifld_to_std_name

# ---------------------------------------------------------------------------
# GIS / I/O helpers
# ---------------------------------------------------------------------------


def read_csv_to_gdf_from_s3(
    s3_path: S3Path,
    utility_type: str,
    state_crs: int,
    geometry_col: str = "the_geom",
    crs: str = "EPSG:4326",
) -> gpd.GeoDataFrame:
    """Read a CSV with WKT geometry from S3 and return a projected GeoDataFrame.

    Parameters
    ----------
    s3_path : S3Path
        S3Path to the CSV file (e.g., S3Path('s3://bucket/path/file.csv'))
    utility_type : str
        'electric' or 'gas'
    state_crs : int
        EPSG code of the state-specific projected CRS used for accurate area
        calculations (e.g. 2260 for NY State Plane).
    geometry_col : str, default 'the_geom'
        Name of the column containing WKT geometry
    crs : str, default 'EPSG:4326'
        Coordinate reference system for the source geometries
    """
    df = pd.read_csv(str(s3_path), low_memory=False)

    # Both casings appear in practice: NY source CSVs use COMP_FULL (uppercase);
    # older HIFLD-fetched CSVs on S3 use comp_full (lowercase).
    _GAS_NAME_COL = "COMP_FULL" if "COMP_FULL" in df.columns else "comp_full"

    if utility_type == "electric":
        string_columns = {"comp_full", "utility", "state_name", "std_name"}
    elif utility_type == "gas":
        string_columns = {_GAS_NAME_COL, "utility", "state_name", "std_name"}
    else:
        string_columns: set[str] = set()

    for col in df.columns:
        if col != geometry_col and col not in string_columns:
            with contextlib.suppress(ValueError, TypeError):
                df[col] = pd.to_numeric(df[col], errors="coerce")

    for col in string_columns:
        if col in df.columns:
            df[col] = df[col].astype(str)

    gdf = gpd.GeoDataFrame(df, geometry=gpd.GeoSeries.from_wkt(df[geometry_col]), crs=crs)

    gdf = gdf.to_crs(epsg=state_crs)
    if utility_type == "electric":
        gdf = cast(gpd.GeoDataFrame, gdf.rename(columns={"comp_full": "utility"}))
    elif utility_type == "gas":
        gdf = cast(gpd.GeoDataFrame, gdf.rename(columns={_GAS_NAME_COL: "utility"}))

    return gdf


# ---------------------------------------------------------------------------
# PUMA–utility overlap
# ---------------------------------------------------------------------------


def calculate_puma_utility_overlap(
    pumas: gpd.GeoDataFrame,
    utility_gdf: gpd.GeoDataFrame,
    state_crs: int,
) -> pl.LazyFrame:
    """Calculate overlap between PUMAs and utility service territories.

    Returns a Polars LazyFrame with ``puma_id``, ``pct_overlap``, and all
    utility columns.
    """
    puma_overlap = pumas.to_crs(epsg=state_crs).copy()
    puma_overlap["puma_area"] = puma_overlap.geometry.area

    utility_polygons_transformed = utility_gdf.to_crs(epsg=state_crs)

    puma_overlap = gpd.overlay(puma_overlap, utility_polygons_transformed, how="intersection")

    puma_overlap["overlap_area"] = puma_overlap.geometry.area
    puma_overlap["pct_overlap"] = (puma_overlap["overlap_area"] / puma_overlap["puma_area"] * 100).astype(float)

    puma_overlap = puma_overlap.drop(columns=["geometry"])
    utility_cols = [col for col in puma_overlap.columns if "utility" in col.lower()]
    puma_overlap = puma_overlap[["PUMACE10", "pct_overlap", *utility_cols]].rename(columns={"PUMACE10": "puma_id"})

    return pl.from_pandas(puma_overlap).lazy()


def load_census_blocks(state: str, year: int = 2020) -> gpd.GeoDataFrame:
    """Fetch Census tabulation blocks with full-count housing units via pygris.

    TIGER/Line ``tabblock20`` carries ``HOUSING20`` (2020 decennial housing
    units) and the Census internal point (``INTPTLAT20`` / ``INTPTLON20``),
    so no Census API key is needed.

    Returns:
        GeoDataFrame with one point geometry per block (its internal point)
        and a ``housing_units`` column, in the TIGER CRS.
    """
    if year != 2020:
        raise ValueError(f"Only 2020 blocks (HOUSING20) are supported, got {year}.")
    raw = cast(gpd.GeoDataFrame, pygris_blocks(state=state, year=year, cache=True))
    points = gpd.points_from_xy(raw["INTPTLON20"].astype(float), raw["INTPTLAT20"].astype(float))
    return gpd.GeoDataFrame(
        {
            "block_geoid": raw["GEOID20"].astype(str),
            "housing_units": raw["HOUSING20"].astype(int),
        },
        geometry=points,
        crs=raw.crs,
    )


ACS5_BLOCK_GROUP_YEAR = 2020
ACS_HEATING_FUEL_TOTAL = "B25040_001E"
ACS_HEATING_FUEL_UTILITY_GAS = "B25040_002E"


def fetch_acs_gas_heated_homes_by_block_group(state_fips: str, year: int = ACS5_BLOCK_GROUP_YEAR) -> pl.DataFrame:
    """ACS 5-year occupied homes heated with utility gas, by block group.

    Table B25040 (House Heating Fuel). The 2016-2020 release is tabulated on
    2020 block groups, so 2020 census blocks nest inside them exactly.
    Requires ``CENSUS_API_KEY`` in the environment or the project ``.env``.

    Returns:
        DataFrame with ``block_group_geoid`` (12 chars) and
        ``gas_heated_homes``.
    """
    load_dotenv(dotenv_path=get_project_root() / ".env")
    key = os.getenv("CENSUS_API_KEY")
    if not key:
        raise ValueError(
            "CENSUS_API_KEY not set. Add it to the project .env file "
            "(free key: https://api.census.gov/data/key_signup.html)."
        )
    resp = get_with_retry(
        f"https://api.census.gov/data/{year}/acs/acs5",
        {
            "get": f"{ACS_HEATING_FUEL_TOTAL},{ACS_HEATING_FUEL_UTILITY_GAS}",
            "for": "block group:*",
            "in": [f"state:{state_fips}", "county:*", "tract:*"],
            "key": key,
        },
    )
    rows = resp.json()
    return pl.DataFrame(rows[1:], schema=rows[0], orient="row").select(
        pl.concat_str("state", "county", "tract", "block group").alias("block_group_geoid"),
        pl.col(ACS_HEATING_FUEL_UTILITY_GAS).cast(pl.Int64).clip(lower_bound=0).alias("gas_heated_homes"),
    )


def add_block_gas_heated_homes(blocks: gpd.GeoDataFrame, block_groups: pl.DataFrame) -> gpd.GeoDataFrame:
    """Spread each block group's gas-heated homes over its blocks.

    Each block gets the block group's count times the block's share of the
    block group's housing units. A block group with gas-heated homes but no
    housing units in the 2020 blocks spreads them equally over its blocks.
    """
    block_df = pl.DataFrame(
        {
            "block_geoid": blocks["block_geoid"].tolist(),
            "housing_units": blocks["housing_units"].tolist(),
        }
    ).with_columns(pl.col("block_geoid").str.slice(0, 12).alias("block_group_geoid"))
    bg_hu = pl.col("housing_units").sum().over("block_group_geoid")
    allocated = block_df.join(block_groups, on="block_group_geoid", how="left").with_columns(
        (
            pl.col("gas_heated_homes").fill_null(0)
            * pl.when(bg_hu > 0).then(pl.col("housing_units") / bg_hu).otherwise(1 / pl.len().over("block_group_geoid"))
        ).alias("gas_heated_homes")
    )
    out = blocks.copy()
    out["gas_heated_homes"] = allocated["gas_heated_homes"].to_numpy()
    return out


def calculate_puma_utility_housing_overlap(
    pumas: gpd.GeoDataFrame,
    utility_gdf: gpd.GeoDataFrame,
    blocks: gpd.GeoDataFrame,
    state_crs: int,
    weight_col: str = "housing_units",
) -> pl.LazyFrame:
    """PUMA-utility overlap weighted by a block count instead of land area.

    Each block is placed whole, by its internal point, in one PUMA and in
    every utility polygon that contains that point. A block inside more than
    one utility polygon splits its ``weight_col`` equally among them.

    Returns the same columns as :func:`calculate_puma_utility_overlap`
    (``puma_id``, ``utility``, ``pct_overlap``), where ``pct_overlap`` is the
    utility's share of the PUMA's ``weight_col`` total, in percent.
    """
    pumas_proj = pumas[["PUMACE10", "geometry"]].to_crs(epsg=state_crs)
    utilities_proj = (utility_gdf[["utility", "geometry"]].to_crs(epsg=state_crs).dissolve("utility")).reset_index()
    blocks_proj = blocks[["block_geoid", weight_col, "geometry"]].to_crs(epsg=state_crs)

    blocks_in_puma = gpd.sjoin(blocks_proj, pumas_proj, how="inner", predicate="within").drop(columns="index_right")
    puma_totals = (
        pl.from_pandas(blocks_in_puma[["PUMACE10", weight_col]])
        .group_by("PUMACE10")
        .agg(pl.col(weight_col).sum().alias("puma_total"))
    )

    in_utility = gpd.sjoin(blocks_in_puma, utilities_proj, how="inner", predicate="within")
    block_utilities = pl.from_pandas(in_utility[["block_geoid", "PUMACE10", "utility", weight_col]]).with_columns(
        (pl.col(weight_col) / pl.len().over("block_geoid")).alias("share")
    )

    return (
        block_utilities.group_by("PUMACE10", "utility")
        .agg(pl.col("share").sum())
        .join(puma_totals, on="PUMACE10", how="left")
        .filter(pl.col("share") > 0)
        .select(
            pl.col("PUMACE10").alias("puma_id"),
            pl.col("utility"),
            (pl.col("share") / pl.col("puma_total") * 100).alias("pct_overlap"),
        )
        .sort("puma_id", "utility")
        .lazy()
    )


# ---------------------------------------------------------------------------
# Probability computation
# ---------------------------------------------------------------------------


def calculate_utility_probabilities(
    puma_overlap: pl.LazyFrame,
    utility_name_map: pl.LazyFrame,
    handle_municipal: bool = True,
    filter_none: bool = False,
    include_municipal: bool = False,
) -> pl.LazyFrame:
    """Calculate utility probabilities for each PUMA based on overlap percentages.

    Returns a wide-format LazyFrame with ``puma_id`` and one probability column
    per utility.
    """
    probs = puma_overlap.join(utility_name_map, left_on="utility", right_on="state_name", how="left")
    probs = probs.with_columns(pl.col("std_name").fill_null(pl.col("utility")).alias("utility")).drop("std_name")

    if handle_municipal:
        probs = probs.with_columns(
            pl.when(pl.col("utility").str.starts_with("Municipal Utility:"))
            .then(
                pl.concat_str(
                    [
                        pl.lit("muni-"),
                        pl.col("utility").str.replace("Municipal Utility:", "").str.strip_chars().str.to_lowercase(),
                    ]
                )
            )
            .otherwise(pl.col("utility"))
            .alias("utility")
        )

    probs = probs.group_by(["puma_id", "utility"]).agg(pl.col("pct_overlap").sum())

    probs = probs.with_columns(
        (pl.col("pct_overlap") / pl.col("pct_overlap").sum().over("puma_id")).alias("probability")
    )

    probs = probs.select(["puma_id", "utility", "probability"])

    if not include_municipal:
        probs = probs.filter(~pl.col("utility").str.contains("muni-"))

    if filter_none:
        probs = probs.filter(pl.col("utility") != "none")

    probs_collected = probs.collect()
    probs_pivoted = probs_collected.pivot(index="puma_id", on="utility", values="probability", aggregate_function=None)
    probs = probs_pivoted.fill_null(0).lazy()

    return probs


def calculate_prior_distributions(
    puma_elec_probs: pl.LazyFrame,
    puma_gas_probs: pl.LazyFrame,
    puma_and_heating_fuel: pl.LazyFrame,
) -> tuple[dict[str, float], dict[str, float]]:
    """Calculate building-count-weighted prior probability distributions.

    Returns ``(elec_prior_weighted, gas_prior_weighted)`` dictionaries mapping
    utility names to weighted probabilities (for later comparison with the
    posterior).
    """
    puma_counts = puma_and_heating_fuel.group_by("puma").agg(pl.len().alias("count")).collect()
    puma_elec_probs_df = puma_elec_probs.collect()
    elec_prior = (
        puma_elec_probs_df.lazy()
        .join(
            puma_counts.lazy(),
            left_on="puma_id",
            right_on="puma",
            how="left",
        )
        .with_columns(pl.col("count").fill_null(0))
        .collect()
    )
    utility_cols_elec = [c for c in puma_elec_probs_df.columns if c != "puma_id"]
    elec_prior_weighted: dict[str, float] = {}
    total_bldgs = float(elec_prior["count"].sum())
    for util in utility_cols_elec:
        weighted_prob = float((elec_prior[util] * elec_prior["count"]).sum()) / total_bldgs if total_bldgs > 0 else 0.0
        if weighted_prob > 0:
            elec_prior_weighted[util] = weighted_prob

    gas_bldgs = puma_and_heating_fuel.filter(pl.col("has_natgas_connection"))
    gas_puma_counts = gas_bldgs.group_by("puma").agg(pl.len().alias("count")).collect()
    puma_gas_probs_df = puma_gas_probs.collect()
    gas_prior = (
        puma_gas_probs_df.lazy()
        .join(
            gas_puma_counts.lazy(),
            left_on="puma_id",
            right_on="puma",
            how="left",
        )
        .with_columns(pl.col("count").fill_null(0))
        .collect()
    )
    utility_cols_gas = [c for c in puma_gas_probs_df.columns if c != "puma_id"]
    gas_prior_weighted: dict[str, float] = {}
    total_gas_bldgs = float(gas_prior["count"].sum())
    for util in utility_cols_gas:
        weighted_prob = (
            float((gas_prior[util] * gas_prior["count"]).sum()) / total_gas_bldgs if total_gas_bldgs > 0 else 0.0
        )
        if weighted_prob > 0:
            gas_prior_weighted[util] = weighted_prob

    return elec_prior_weighted, gas_prior_weighted


# ---------------------------------------------------------------------------
# PUMA ID helpers
# ---------------------------------------------------------------------------


def puma_id_series_for_join(pumas: gpd.GeoDataFrame) -> pd.Series | None:
    """Return a Series of 5-char zero-padded PUMA IDs suitable for joining."""
    if "PUMACE10" in pumas.columns:
        return pumas["PUMACE10"].astype(str).str.zfill(5)
    if "GEOID" in pumas.columns:
        return pumas["GEOID"].astype(str).str[-5:]
    return None


# ---------------------------------------------------------------------------
# Sampling
# ---------------------------------------------------------------------------


def sample_utility_per_building(
    bldgs: pl.LazyFrame,
    puma_probs: pl.LazyFrame,
    utility_col_name: str,
    only_when_fuel: str | None = None,
    seed: int = 42,
) -> pl.LazyFrame:
    """For each building, sample one utility from its PUMA's probability distribution.

    Args:
        bldgs: LazyFrame with ``bldg_id``, ``puma``, ``heating_fuel``.
        puma_probs: Wide-format LazyFrame with ``puma_id`` and probability
            columns for each utility.
        utility_col_name: Name for the output utility column.
        only_when_fuel: If provided, only sample when the building matches this
            fuel.  ``"Natural Gas"`` is treated specially: assignment is gated
            on ``has_natgas_connection`` rather than ``heating_fuel``.
        seed: Random seed for deterministic sampling.
    """
    bldgs_joined = bldgs.join(puma_probs, left_on="puma", right_on="puma_id", how="left")

    puma_probs_df = puma_probs.collect()
    utility_cols = sorted([c for c in puma_probs_df.columns if c != "puma_id"])

    bldgs_joined_df = bldgs_joined.collect()
    bldgs_pd = bldgs_joined_df.to_pandas()

    bldgs_pd = bldgs_pd.sort_values("bldg_id").reset_index(drop=True)

    np.random.seed(seed)

    def _sample(row: pd.Series) -> str | None:
        if only_when_fuel is not None:
            if only_when_fuel == "Natural Gas":
                if not row["has_natgas_connection"]:
                    return None
            else:
                if row["heating_fuel"] != only_when_fuel:
                    return None

        probs = pd.to_numeric(row[utility_cols].values, errors="coerce").astype(float)

        if np.all(np.isnan(probs)) or np.sum(probs) == 0:
            return None

        probs = np.nan_to_num(probs, nan=0.0)
        probs = probs / np.sum(probs)

        sampled_utility = np.random.choice(utility_cols, size=1, replace=False, p=probs)[0]
        return sampled_utility

    bldgs_pd[utility_col_name] = bldgs_pd.apply(_sample, axis=1)

    result = pl.from_pandas(bldgs_pd[["bldg_id", utility_col_name]]).lazy()

    return result


# ---------------------------------------------------------------------------
# Diagnostics
# ---------------------------------------------------------------------------


def print_comparison_summary(
    building_elec: pl.LazyFrame,
    building_gas: pl.LazyFrame,
    elec_prior_weighted: dict[str, float],
    gas_prior_weighted: dict[str, float],
    puma_and_heating_fuel: pl.LazyFrame,
) -> None:
    """Print prior-vs-posterior distribution comparison tables.

    Compares the expected probability distribution (prior, from PUMA overlap)
    with the actual assignment distribution (posterior, from sampling) to
    verify that sampling matches the intended probabilities.
    """

    def _table(
        utility_type: str,
        building_df: pl.LazyFrame,
        utility_col: str,
        prior_weighted: dict[str, float],
        filter_fuel_type: str | None = None,
    ) -> None:
        if filter_fuel_type is not None:
            if filter_fuel_type == "Natural Gas":
                building_df_filtered = building_df.join(
                    puma_and_heating_fuel.select("bldg_id", "has_natgas_connection"),
                    on="bldg_id",
                    how="left",
                ).filter(pl.col("has_natgas_connection"))
            else:
                building_df_filtered = building_df.join(
                    puma_and_heating_fuel.select("bldg_id", "heating_fuel"),
                    on="bldg_id",
                    how="left",
                ).filter(pl.col("heating_fuel") == filter_fuel_type)
        else:
            building_df_filtered = building_df

        building_filtered_df = building_df_filtered.collect()
        posterior_df = (
            building_filtered_df.group_by(utility_col)
            .agg(pl.len().alias("count"))
            .with_columns((pl.col("count") / pl.col("count").sum()).alias("proportion"))
            .sort("proportion", descending=True)
        )

        all_utils = sorted(
            set(list(prior_weighted.keys()) + [r[utility_col] for r in posterior_df.iter_rows(named=True)]),
            key=lambda x: (x is None, str(x) if x is not None else ""),
        )

        total_buildings = building_filtered_df.height
        assigned_buildings = building_filtered_df.filter(pl.col(utility_col).is_not_null()).height
        unassigned_buildings = building_filtered_df.filter(pl.col(utility_col).is_null()).height

        if filter_fuel_type is not None:
            print(
                f"\nNote: Comparing only {filter_fuel_type} buildings "
                f"({assigned_buildings} assigned, {unassigned_buildings} unassigned out of {total_buildings} total)"
            )
        else:
            print(
                f"\nAssignment Statistics: {assigned_buildings} assigned, "
                f"{unassigned_buildings} unassigned (null) out of {total_buildings} total buildings"
            )

        comparisons = []
        differences: list[float] = []
        for util in all_utils:
            prior_prob = prior_weighted.get(util, 0.0) if util is not None else 0.0
            prior_pct = prior_prob * 100
            expected_count = prior_prob * total_buildings

            post_row = None
            for r in posterior_df.iter_rows(named=True):
                if (util is None and r[utility_col] is None) or (util is not None and r[utility_col] == util):
                    post_row = r
                    break

            posterior_pct = post_row["proportion"] * 100 if post_row else 0.0
            actual_count = post_row["count"] if post_row else 0

            util_display = "None (unassigned)" if util is None else util
            diff_pct = posterior_pct - prior_pct
            diff_count = actual_count - expected_count
            differences.append(abs(diff_pct))
            comparisons.append(
                {
                    "utility": util_display,
                    "prior_pct": prior_pct,
                    "posterior_pct": posterior_pct,
                    "diff_pct": diff_pct,
                    "expected_count": expected_count,
                    "actual_count": actual_count,
                    "diff_count": diff_count,
                }
            )

        print(f"\n{utility_type} Utilities - Prior vs Posterior Comparison (Percentages):")
        print("This table compares the expected probability distribution (prior) with")
        print("the actual assignment distribution (posterior) to verify sampling accuracy.\n")

        print(f"{'Utility':<30} {'Prior %':>12} {'Posterior %':>14} {'Difference %':>15}")
        print("-" * 73)

        for comp in comparisons:
            diff_str = f"{comp['diff_pct']:+.2f}"
            print(f"{comp['utility']:<30} {comp['prior_pct']:>11.2f}% {comp['posterior_pct']:>13.2f}% {diff_str:>14}")

        print(f"\n{utility_type} Utilities - Expected vs Actual Building Counts:")
        print(f"Total buildings: {total_buildings}")
        print(f"{'Utility':<30} {'Expected':>12} {'Actual':>12} {'Difference':>15}")
        print("-" * 73)

        for comp in comparisons:
            diff_str = f"{comp['diff_count']:+.0f}"
            print(f"{comp['utility']:<30} {comp['expected_count']:>11.0f} {comp['actual_count']:>11.0f} {diff_str:>14}")

        if differences:
            max_diff = max(differences)
            avg_diff = sum(differences) / len(differences)
            mean_diff = avg_diff
            variance = sum((d - mean_diff) ** 2 for d in differences) / len(differences)
            std_diff = variance**0.5

            print("\nDifference Statistics (Percentages):")
            print(f"  Maximum absolute difference: {max_diff:.2f}%")
            print(f"  Average absolute difference: {avg_diff:.2f}%")
            print(f"  Standard deviation of differences: {std_diff:.2f}%")
            if max_diff > 5.0:
                print(
                    "\n  WARNING: Maximum absolute difference exceeds 5%. "
                    "Prior and posterior distributions may not match well."
                )

    print("\n" + "=" * 80)
    print("PRIOR vs POSTERIOR COMPARISON SUMMARY")
    print("=" * 80)

    _table("Electric", building_elec, "sb.electric_utility", elec_prior_weighted)

    _table(
        "Gas",
        building_gas,
        "sb.gas_utility",
        gas_prior_weighted,
        filter_fuel_type="Natural Gas",
    )

    print("\n" + "=" * 80 + "\n")


# ---------------------------------------------------------------------------
# Excluded-utility zeroing and renormalization
# ---------------------------------------------------------------------------


def fill_missing_puma_probabilities(
    puma_probs: pl.LazyFrame,
    pumas: gpd.GeoDataFrame,
    label: str = "utility",
) -> pl.LazyFrame:
    """Add rows for PUMAs that are absent from ``puma_probs`` due to coverage gaps.

    When a PUMA has no intersection with any utility polygon it receives no row
    in ``puma_probs``, which causes every building in that PUMA to be assigned
    ``None``.  For each such PUMA, the nearest donor PUMA that *does* have
    coverage is found (adjacent first; centroid distance as fallback) and its
    probability distribution is copied.

    Args:
        puma_probs: Wide-format LazyFrame with ``puma_id`` and one column per
            utility, as returned by :func:`calculate_utility_probabilities`.
        pumas: Census PUMA GeoDataFrame (any CRS; should match the one used to
            build ``puma_probs`` so distances are meaningful).
        label: Short descriptor used in log messages (e.g. ``"electric"``).

    Returns:
        ``puma_probs`` augmented with rows for previously missing PUMAs.
    """
    probs_df = puma_probs.collect()
    covered_ids: set[str] = set(probs_df["puma_id"].cast(pl.Utf8).str.zfill(5).to_list())

    puma_id_col = puma_id_series_for_join(pumas)
    if puma_id_col is None:
        raise ValueError("pumas GeoDataFrame has no PUMACE10 or GEOID column; cannot identify missing PUMAs.")
    pumas = pumas.copy()
    pumas["_puma_id"] = puma_id_col.values

    all_puma_ids: list[str] = pumas["_puma_id"].astype(str).str.zfill(5).tolist()
    missing_ids = sorted(set(all_puma_ids) - covered_ids)

    if not missing_ids:
        return puma_probs

    utility_cols = [c for c in probs_df.columns if c != "puma_id"]
    good_ids = list(covered_ids)

    pumas_geom = pumas.set_geometry("geometry")
    pumas_geom = cast(gpd.GeoDataFrame, pumas_geom[pumas_geom.geometry.notna()].copy())
    centroids = pumas_geom.geometry.centroid

    print(
        f"  {len(missing_ids)} PUMA(s) have no {label} coverage; applying nearest-neighbor fill ...",
        flush=True,
    )

    new_rows: list[pl.DataFrame] = []
    for missing_str in missing_ids:
        missing_idx = pumas_geom["_puma_id"].astype(str).str.zfill(5) == missing_str
        if not missing_idx.any():
            continue

        missing_geom = pumas_geom.loc[missing_idx, "geometry"].iloc[0]
        missing_centroid = centroids[missing_idx].iloc[0]

        # Prefer adjacent (touching boundary) donor; fall back to pure centroid dist.
        adjacent: list[str] = []
        for gid in good_ids:
            good_str = str(gid).zfill(5)
            good_idx = pumas_geom["_puma_id"].astype(str).str.zfill(5) == good_str
            if not good_idx.any():
                continue
            if missing_geom.touches(pumas_geom.loc[good_idx, "geometry"].iloc[0]):
                adjacent.append(good_str)

        candidates = adjacent if adjacent else [str(g).zfill(5) for g in good_ids]
        nn_note = "adjacent" if adjacent else "nearest by centroid"

        best_donor: str | None = None
        best_dist = float("inf")
        for cand in candidates:
            cand_idx = pumas_geom["_puma_id"].astype(str).str.zfill(5) == cand
            if not cand_idx.any():
                continue
            d = missing_centroid.distance(centroids[cand_idx].iloc[0])
            if d < best_dist:
                best_dist, best_donor = d, cand

        if best_donor is None:
            print(
                f"    WARNING: no donor found for PUMA {missing_str!r}; skipping.",
                flush=True,
            )
            continue

        # Flexible donor lookup — puma_id may be stored with or without zero-padding.
        donor_row = probs_df.filter(pl.col("puma_id").cast(pl.Utf8).str.zfill(5) == best_donor)
        if donor_row.height == 0:
            donor_row = probs_df.filter(pl.col("puma_id").cast(pl.Utf8) == best_donor)
        if donor_row.height == 0:
            print(
                f"    WARNING: donor PUMA {best_donor!r} not found in probs; skipping.",
                flush=True,
            )
            continue

        donor_vals = donor_row.select(utility_cols).row(0)
        new_rows.append(
            pl.DataFrame(
                {
                    "puma_id": [missing_str],
                    **{c: [donor_vals[i]] for i, c in enumerate(utility_cols)},
                }
            )
        )
        print(
            f"    PUMA {missing_str!r} → donor {best_donor!r} ({nn_note}, dist={best_dist:.0f})",
            flush=True,
        )

    if not new_rows:
        return puma_probs

    return pl.concat([probs_df, pl.concat(new_rows)]).lazy()


def zero_excluded_gas_utilities_and_renormalize(
    puma_gas_probs: pl.LazyFrame,
    excluded_utilities: frozenset[str],
    pumas: gpd.GeoDataFrame | None = None,
    puma_and_heating_fuel: pl.LazyFrame | None = None,
) -> pl.LazyFrame:
    """Set prior probability to zero for excluded gas utilities; renormalize.

    For each PUMA row, columns corresponding to *excluded_utilities* are set
    to 0, then the row is renormalized so probabilities sum to 1.  If any PUMA
    would have all gas utilities zeroed (no gas utility left with positive
    probability), either raises ``ValueError`` (when *pumas* is ``None``) or
    uses the nearest-neighbor PUMA's gas probability distribution (when *pumas*
    is provided).  When *puma_and_heating_fuel* is provided, prints how many
    gas buildings (``has_natgas_connection``) are in each affected PUMA.

    Args:
        puma_gas_probs: Wide-format LazyFrame with ``puma_id`` and gas
            utility probability columns.
        excluded_utilities: Set of utility column names whose prior
            probability should be zeroed.
        pumas: Census PUMA GeoDataFrame (needed for nearest-neighbor
            donor resolution).
        puma_and_heating_fuel: LazyFrame with ``bldg_id``, ``puma``,
            ``heating_fuel``, ``has_natgas_connection`` (for debug counts).
    """
    gas_probs_df = puma_gas_probs.collect()
    utility_cols = [c for c in gas_probs_df.columns if c != "puma_id"]
    excluded_cols = [c for c in utility_cols if c in excluded_utilities]

    if not excluded_cols:
        return puma_gas_probs

    gas_probs_df_before_zero = gas_probs_df.clone()

    gas_probs_df = gas_probs_df.with_columns([pl.lit(0.0).alias(c) for c in excluded_cols])

    row_sums = gas_probs_df.select(pl.sum_horizontal(utility_cols)).to_series()
    gas_probs_df = gas_probs_df.with_columns(row_sums.alias("_row_sum"))
    bad_mask = row_sums == 0

    if bad_mask.any():
        bad_puma_ids = gas_probs_df.filter(bad_mask)["puma_id"].to_list()
        if pumas is None:
            raise ValueError(
                "Zero gas probability for all utilities in PUMA(s) after excluding "
                f"excluded gas utilities {sorted(excluded_utilities)}. Affected puma_id(s): {bad_puma_ids}. "
                "Excluding these utilities leaves no gas utility with positive probability."
            )

        gas_bldg_counts: dict[str, int] = {}
        if puma_and_heating_fuel is not None:
            counts_df = (
                puma_and_heating_fuel.filter(pl.col("has_natgas_connection"))
                .group_by("puma")
                .agg(pl.len().alias("n_bldgs"))
                .collect()
            )
            for row in counts_df.iter_rows(named=True):
                puma_val = row["puma"]
                key = str(puma_val).zfill(5) if puma_val is not None else ""
                gas_bldg_counts[key] = int(row["n_bldgs"])

        puma_id_in_pumas = puma_id_series_for_join(pumas)
        if puma_id_in_pumas is None:
            raise ValueError("pumas GeoDataFrame has no PUMACE10 or GEOID column; cannot find nearest neighbor.")
        pumas = pumas.copy()
        pumas["_puma_id"] = puma_id_in_pumas.values

        good_df = gas_probs_df.filter(~bad_mask)
        good_puma_ids = good_df["puma_id"].to_list()
        if not good_puma_ids:
            raise ValueError(
                "No PUMA has non-zero gas probability after excluding small utilities; cannot assign nearest neighbor."
            )

        pumas_geom = pumas.set_geometry("geometry")
        pumas_geom = pumas_geom[pumas_geom.geometry.notna()].copy()
        centroids = pumas_geom.geometry.centroid

        fixed_rows = []
        for bad_puma_id in bad_puma_ids:
            bad_str = str(bad_puma_id).zfill(5)
            bad_idx = pumas_geom["_puma_id"].astype(str) == bad_str
            if not bad_idx.any():
                raise ValueError(f"Bad PUMA id {bad_puma_id!r} not found in pumas GeoDataFrame.")
            bad_geom = pumas_geom.loc[bad_idx, "geometry"].iloc[0]
            bad_centroid = centroids[bad_idx].iloc[0]

            adjacent_good: list[str] = []
            for good_puma_id in good_puma_ids:
                good_str = str(good_puma_id).zfill(5)
                good_idx = pumas_geom["_puma_id"].astype(str) == good_str
                if not good_idx.any():
                    continue
                good_geom = pumas_geom.loc[good_idx, "geometry"].iloc[0]
                if bad_geom.touches(good_geom):
                    adjacent_good.append(good_str)

            if adjacent_good:
                best_donor = None
                best_dist = float("inf")
                for good_str in adjacent_good:
                    good_idx = pumas_geom["_puma_id"].astype(str) == good_str
                    good_centroid = centroids[good_idx].iloc[0]
                    d = bad_centroid.distance(good_centroid)
                    if d < best_dist:
                        best_dist = d
                        best_donor = good_str
                nn_note = "adjacent (touching boundary)"
            else:
                best_donor = None
                best_dist = float("inf")
                for good_puma_id in good_puma_ids:
                    good_str = str(good_puma_id).zfill(5)
                    good_idx = pumas_geom["_puma_id"].astype(str) == good_str
                    if not good_idx.any():
                        continue
                    good_centroid = centroids[good_idx].iloc[0]
                    d = bad_centroid.distance(good_centroid)
                    if d < best_dist:
                        best_dist = d
                        best_donor = good_str
                nn_note = "no adjacent PUMA with gas; using nearest by centroid (fallback)"

            if best_donor is None:
                raise ValueError(f"No donor PUMA found for bad PUMA {bad_puma_id!r}.")
            donor_row = good_df.filter(pl.col("puma_id").cast(pl.Utf8).str.zfill(5) == best_donor)
            if donor_row.height == 0:
                donor_row = good_df.filter(pl.col("puma_id").cast(pl.Utf8) == best_donor)
            if donor_row.height == 0:
                donor_row = good_df.filter(pl.col("puma_id") == best_donor)
            if donor_row.height == 0:
                raise ValueError(f"Donor PUMA {best_donor!r} not found in good_df.")
            donor_vals = donor_row.select(utility_cols).row(0)
            fixed_rows.append(
                pl.DataFrame(
                    {
                        "puma_id": [bad_puma_id],
                        **{c: [donor_vals[i]] for i, c in enumerate(utility_cols)},
                        "_row_sum": [donor_row["_row_sum"][0]],
                    }
                )
            )

            orig_row_df = gas_probs_df_before_zero.filter(pl.col("puma_id").cast(pl.Utf8).str.zfill(5) == bad_str)
            if orig_row_df.height == 0:
                orig_row_df = gas_probs_df_before_zero.filter(pl.col("puma_id").cast(pl.Utf8) == bad_str)
            if orig_row_df.height == 0:
                orig_row_df = gas_probs_df_before_zero.filter(pl.col("puma_id") == bad_puma_id)
            orig_vals = orig_row_df.select(utility_cols).row(0) if orig_row_df.height else None
            orig_probs = {utility_cols[i]: orig_vals[i] for i in range(len(utility_cols))} if orig_vals else {}
            excluded_that_had_prob = [c for c in excluded_cols if orig_probs.get(c, 0.0) > 0]
            small_probs_before = {c: orig_probs[c] for c in excluded_that_had_prob}
            donor_probs = {utility_cols[i]: donor_vals[i] for i in range(len(utility_cols))}
            prior_before_str = ", ".join(
                f"{u}={orig_probs.get(u, 0):.3f}" for u in utility_cols if orig_probs.get(u, 0) > 0
            )
            after_nn_str = ", ".join(
                f"{u}={donor_probs.get(u, 0):.3f}" for u in utility_cols if donor_probs.get(u, 0) > 0
            )
            row_sum_before = sum(orig_probs.get(u, 0) for u in utility_cols)

            n_bldgs = gas_bldg_counts.get(bad_str, 0)
            print(
                f"PUMA {bad_puma_id!r} had zero gas probability "
                f"after excluding utilities; using donor PUMA {best_donor!r} "
                f"({nn_note}; distance={best_dist:.0f} m). "
                f"Affected bldg_ids (gas buildings in this PUMA): {n_bldgs}."
            )
            print(
                f"  Excluded gas utilities zeroed in this PUMA: {excluded_that_had_prob}; "
                f"their prior probs before removal: {small_probs_before}."
            )
            print(f"  Prior (before removal): {prior_before_str} (row sum={row_sum_before:.3f})")
            if set(excluded_that_had_prob) == {u for u in utility_cols if orig_probs.get(u, 0) > 0}:
                print(
                    "  → So before the fix, all gas bldg_ids in this PUMA would have been "
                    f"assigned to one of {excluded_that_had_prob}."
                )
            print(f"  After nearest-neighbor approximation: {after_nn_str}")

        gas_probs_df = pl.concat([good_df, pl.concat(fixed_rows)])

    gas_probs_df = gas_probs_df.drop("_row_sum")

    row_sums = gas_probs_df.select(pl.sum_horizontal(utility_cols)).to_series()
    gas_probs_df = gas_probs_df.with_columns([(pl.col(c) / row_sums).alias(c) for c in utility_cols])
    return gas_probs_df.lazy()


# ---------------------------------------------------------------------------
# Full GIS-based utility assignment pipeline
# ---------------------------------------------------------------------------


def create_hh_utilities(
    puma_and_heating_fuel: pl.LazyFrame,
    electric_polygons: gpd.GeoDataFrame,
    gas_polygons: gpd.GeoDataFrame,
    pumas: gpd.GeoDataFrame,
    utility_name_map: pl.LazyFrame,
    state_crs: int,
    excluded_gas_utilities: frozenset[str] = frozenset(),
    fill_missing_pumas: bool = False,
) -> pl.LazyFrame:
    """Create a LazyFrame of households with their associated utilities.

    Uses Census PUMAs and utility service territory polygons to compute
    overlap, then assigns electric/gas utilities to ResStock buildings by
    sampling from PUMA-level probabilities.

    Args:
        puma_and_heating_fuel: LazyFrame with ``bldg_id``, ``puma``,
            ``heating_fuel``, ``has_natgas_connection``.
        electric_polygons: GeoDataFrame of electric utility service territories.
        gas_polygons: GeoDataFrame of gas utility service territories.
        pumas: GeoDataFrame of Census PUMAs.
        utility_name_map: LazyFrame mapping ``state_name`` → ``std_name``
            for standardising utility names from the polygon CSVs.
        state_crs: EPSG code of the projected CRS for area calculations.
        excluded_gas_utilities: Gas utility names whose prior probability
            should be zeroed before sampling (default: empty).
        fill_missing_pumas: When ``True``, PUMAs with no utility polygon
            coverage (absent from the overlap table) are filled using the
            nearest covered PUMA's distribution.  Use for states where the
            utility boundary data does not fully cover all PUMAs.
    """
    puma_elec_overlap = calculate_puma_utility_overlap(pumas, electric_polygons, state_crs)

    puma_gas_overlap = calculate_puma_utility_overlap(pumas, gas_polygons, state_crs)

    puma_elec_probs = calculate_utility_probabilities(
        puma_elec_overlap,
        utility_name_map,
        handle_municipal=True,
        filter_none=True,
    )

    puma_gas_probs = calculate_utility_probabilities(
        puma_gas_overlap,
        utility_name_map,
        handle_municipal=False,
        filter_none=False,
    )

    if fill_missing_pumas:
        puma_elec_probs = fill_missing_puma_probabilities(puma_elec_probs, pumas, label="electric")
        puma_gas_probs = fill_missing_puma_probabilities(puma_gas_probs, pumas, label="gas")

    if excluded_gas_utilities:
        puma_gas_probs = zero_excluded_gas_utilities_and_renormalize(
            puma_gas_probs,
            excluded_utilities=excluded_gas_utilities,
            pumas=pumas,
            puma_and_heating_fuel=puma_and_heating_fuel,
        )

    elec_prior_weighted, gas_prior_weighted = calculate_prior_distributions(
        puma_elec_probs, puma_gas_probs, puma_and_heating_fuel=puma_and_heating_fuel
    )

    building_elec = sample_utility_per_building(puma_and_heating_fuel, puma_elec_probs, "sb.electric_utility")

    building_gas = sample_utility_per_building(
        puma_and_heating_fuel,
        puma_gas_probs,
        "sb.gas_utility",
        only_when_fuel="Natural Gas",
    )

    print_comparison_summary(
        building_elec,
        building_gas,
        elec_prior_weighted,
        gas_prior_weighted,
        puma_and_heating_fuel=puma_and_heating_fuel,
    )

    building_utilities = building_elec.join(building_gas.select("bldg_id", "sb.gas_utility"), on="bldg_id", how="left")

    return building_utilities


# ---------------------------------------------------------------------------
# Configuration loaders
# ---------------------------------------------------------------------------

_CONFIG = yaml.safe_load(CONFIG_PATH.open())
S3_GIS_DIR: str = _CONFIG["paths"]["s3_gis_dir"]
S3_PUMAS_DIR: str = _CONFIG["paths"]["s3_pumas_dir"]
GIS_CACHE_DIR: str = _CONFIG["paths"]["gis_cache_dir"]

_USER_CACHE_DIR = Path.home() / ".cache" / "switchbox" / "gis"


def _resolve_writable_cache_dir(configured: Path, subdir: Path | str = "") -> Path:
    """Return *configured* if this user can write to ``configured/subdir``, else a per-user fallback.

    The GIS cache directory in config.yaml may live on a shared EBS volume
    owned by a different user.  Rather than failing on ``mkdir``, we
    transparently fall back to ``~/.cache/switchbox/gis`` so PUMA shapefiles
    and utility CSVs are still cached across runs.

    Pass *subdir* (the folder the caller is about to write into) when the
    cache root is writable by everyone but its subfolders may not be: a
    subfolder made by another user is theirs alone.  The check runs on the
    nearest existing ancestor of ``configured/subdir``.
    """
    target = configured / subdir
    check = target
    while not check.exists():
        check = check.parent
    if os.access(check, os.W_OK):
        return configured
    print(
        f"  NOTE: configured cache dir {target} is not writable; using {_USER_CACHE_DIR} instead.",
        flush=True,
    )
    return _USER_CACHE_DIR


# ---------------------------------------------------------------------------
# HIFLD source URLs
# ---------------------------------------------------------------------------
#
# The DHS HIFLD Open portal was shut down on 2025-08-26.  Datasets are
# mirrored by multiple hosts; callers try them in order.  Data vintage: 2022.
# These endpoints accept a STATE filter via paginate_arcgis_geojson, so they
# are fully state-generic.

# Electric Retail Service Territories
HIFLD_ELEC_URLS: list[str] = [
    ("https://maps.nccs.nasa.gov/mapping/rest/services/hifld_open/energy/MapServer/26/query"),
    (
        "https://services3.arcgis.com/OYP7N6mAJJCyH6hd/ArcGIS/rest/services/"
        "Electric_Retail_Service_Territories_HIFLD/FeatureServer/0/query"
    ),
]

# Natural Gas LDC Service Territories
HIFLD_GAS_URLS: list[str] = [
    ("https://maps.nccs.nasa.gov/mapping/rest/services/hifld_open/energy/MapServer/29/query"),
]

# DataLumos mirror for the HIFLD gas dataset (Cloudflare-protected; manual
# download only).  The ZIP contains a single shapefile covering all states.
HIFLD_GAS_DATALUMOS_URL: str = "https://www.datalumos.org/datalumos/project/240245/version/V1/view"
HIFLD_GAS_ZIP_SHP: str = "NG_Service_Terr.shp"
# Expected local path for the manually downloaded DataLumos ZIP.
HIFLD_GAS_DATALUMOS_ZIP: Path = Path(
    "data/resstock/utility_assignment/zips/natural-gas-service-territories-shapefile.zip"
)


# ---------------------------------------------------------------------------
# HTTP / retry / ArcGIS pagination
# ---------------------------------------------------------------------------

_RETRY_ATTEMPTS = 3
_RETRY_BACKOFF = [1.0, 3.0, 9.0]


def get_with_retry(url: str, params: dict) -> httpx.Response:
    """GET ``url`` with ``params``, retrying on network errors and 5xx."""
    last_exc: Exception | None = None
    for attempt in range(_RETRY_ATTEMPTS):
        try:
            resp = httpx.get(url, params=params, timeout=120)
            if resp.status_code < 500:
                resp.raise_for_status()
                return resp
            print(
                f"    [{attempt + 1}/{_RETRY_ATTEMPTS}] HTTP {resp.status_code} — "
                f"retrying in {_RETRY_BACKOFF[attempt]:.0f}s ...",
                flush=True,
            )
            last_exc = httpx.HTTPStatusError(f"HTTP {resp.status_code}", request=resp.request, response=resp)
        except (httpx.TransportError, httpx.TimeoutException) as exc:
            print(
                f"    [{attempt + 1}/{_RETRY_ATTEMPTS}] {exc} — retrying in {_RETRY_BACKOFF[attempt]:.0f}s ...",
                flush=True,
            )
            last_exc = exc
        if attempt < _RETRY_ATTEMPTS - 1:
            time.sleep(_RETRY_BACKOFF[attempt])
    raise RuntimeError(f"All {_RETRY_ATTEMPTS} attempts failed for {url}") from last_exc


def paginate_arcgis_geojson(
    base_url: str,
    where: str = "1=1",
    record_count: int = 1000,
) -> gpd.GeoDataFrame:
    """Fetch features from an ArcGIS query endpoint, paginating automatically.

    Pages through results using ``resultOffset`` / ``resultRecordCount`` until
    a page returns fewer features than ``record_count``.

    Args:
        base_url: ArcGIS REST API query endpoint URL.
        where: ArcGIS REST ``where`` parameter.  The ArcGIS REST API requires
            this parameter — it cannot be omitted.  Use ``"1=1"`` (the
            default) to return all features with no filter, or
            ``f"STATE='{state}'"`` to filter to a single state attribute.
        record_count: Page size for pagination.
    """
    frames: list[gpd.GeoDataFrame] = []
    offset = 0
    while True:
        params: dict[str, str | int] = {
            "where": where,
            "outFields": "*",
            "outSR": "4326",
            "f": "geojson",
            "resultOffset": offset,
            "resultRecordCount": record_count,
        }
        resp = get_with_retry(base_url, params)
        chunk = gpd.read_file(io.BytesIO(resp.content))
        n = len(chunk)
        print(f"    Page offset={offset}: {n} features retrieved.", flush=True)
        if n > 0:
            frames.append(chunk)
        if n < record_count:
            break
        offset += record_count

    if not frames:
        raise RuntimeError(f"No features returned for where={where!r} from {base_url}")
    if len(frames) == 1:
        return frames[0]
    return gpd.GeoDataFrame(pd.concat(frames, ignore_index=True), crs=frames[0].crs)


def fetch_geojson_with_fallback(
    urls: list[str],
    where: str = "1=1",
    manual_fallback: str | None = None,
) -> gpd.GeoDataFrame:
    """Try each ArcGIS URL in order; return from the first that succeeds.

    Args:
        urls: Ordered list of ArcGIS REST API query endpoint URLs to try.
        where: SQL-style WHERE clause (default ``"1=1"`` for all features).
        manual_fallback: Optional message appended to the error when all
            URLs fail, to guide the user toward a manual download.
    """
    errors: list[tuple[str, Exception]] = []
    for url in urls:
        print(f"    Trying: {url}", flush=True)
        try:
            gdf = paginate_arcgis_geojson(url, where=where)
            print(f"    ✓ Success ({len(gdf)} features).", flush=True)
            return gdf
        except Exception as exc:
            print(f"    ✗ Failed: {exc}", flush=True)
            errors.append((url, exc))

    failed = "\n".join(f"  {u}: {e}" for u, e in errors)
    extra = f"\n{manual_fallback}" if manual_fallback else ""
    raise RuntimeError(f"All {len(urls)} endpoints failed:\n{failed}{extra}")


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------


def s3_cp(local: Path, s3_dest: str) -> None:
    """Copy a single local file to S3."""
    rc = subprocess.run(["aws", "s3", "cp", str(local), s3_dest], check=False).returncode
    if rc != 0:
        print(f"  WARNING: aws s3 cp exited with code {rc} for {local.name}.", flush=True)


def _s3_sync(src: str, dest: str) -> bool:
    """Sync *src* to *dest* using ``aws s3 sync`` (either can be an s3:// URI).

    Returns ``True`` on success, ``False`` on failure (prints a warning but
    does not raise).
    """
    rc = subprocess.run(["aws", "s3", "sync", src, dest], check=False).returncode
    if rc != 0:
        print(f"  WARNING: aws s3 sync {src} → {dest} exited with code {rc}.", flush=True)
    return rc == 0


# ---------------------------------------------------------------------------
# PUMA loading (local cache → S3 → pygris fallback)
# ---------------------------------------------------------------------------


def fetch_and_sync_pumas(
    state: str,
    puma_year: int,
    cache_dir: Path,
) -> gpd.GeoDataFrame:
    """Fetch PUMA boundaries via pygris, save locally, and sync to S3.

    Always fetches fresh from the Census API via pygris, writes the shapefile
    to ``cache_dir/pumas/<state>/<state_lower>_pumas.shp``, and syncs that
    directory to ``S3_PUMAS_DIR/state=<state>/``.

    :func:`load_pumas` calls this when neither the local cache nor S3 has the
    shapefile, so callers normally use :func:`load_pumas`.  Call this directly
    only to force a fresh fetch from Census.

    Args:
        state: 2-letter state abbreviation (e.g. ``"MD"``).
        puma_year: TIGER/Line vintage year (e.g. ``2019`` for 2010-def PUMAs).
        cache_dir: Root local GIS cache directory (e.g. ``Path(GIS_CACHE_DIR)``).

    Returns:
        GeoDataFrame of PUMA boundaries (unprojected; caller reprojects to
        the desired CRS).
    """
    puma_dir = cache_dir / "pumas" / state
    local_shp = puma_dir / f"{state.lower()}_pumas.shp"

    print(
        f"  Fetching {state} PUMA boundaries via pygris (year={puma_year}) ...",
        flush=True,
    )
    pumas = cast(gpd.GeoDataFrame, pygris_pumas(state=state, year=puma_year, cb=True))
    puma_dir.mkdir(parents=True, exist_ok=True)
    pumas.to_file(local_shp)
    print(f"    Saved → {local_shp}", flush=True)

    s3_dest = f"{S3_PUMAS_DIR.rstrip('/')}/state={state}/"
    print(f"    Syncing → {s3_dest}", flush=True)
    if not _s3_sync(str(puma_dir), s3_dest):
        raise RuntimeError(
            f"Failed to sync {state} PUMA shapefiles to S3 ({s3_dest}). "
            "The local cache was written but S3 was not updated. "
            "Fix AWS credentials or permissions and re-run fetch_and_sync_pumas()."
        )

    print(f"    {len(pumas)} PUMA polygons loaded.", flush=True)
    return pumas


def load_pumas(
    state: str,
    puma_year: int,
    cache_dir: Path,
) -> gpd.GeoDataFrame:
    """Load PUMA boundaries with fallback chain: local cache → S3 → pygris.

    1. **Local cache** — if ``cache_dir/pumas/<state>/<state_lower>_pumas.shp``
       exists, reads and returns it immediately.
    2. **S3** — syncs ``S3_PUMAS_DIR/state=<state>/`` down to the local cache
       directory; if the shapefile is present after the sync, reads and returns
       it.
    3. **pygris fallback** — fetches fresh via :func:`fetch_and_sync_pumas`,
       which also repopulates both local cache and S3 for future calls.

    Args:
        state: 2-letter state abbreviation (e.g. ``"MD"``).
        puma_year: TIGER/Line vintage year (e.g. ``2019`` for 2010-def PUMAs).
        cache_dir: Root local GIS cache directory (e.g. ``Path(GIS_CACHE_DIR)``).

    Returns:
        GeoDataFrame of PUMA boundaries (unprojected; caller reprojects to
        the desired CRS).
    """
    puma_subdir = Path("pumas") / state
    shp_name = f"{state.lower()}_pumas.shp"
    if not (cache_dir / puma_subdir / shp_name).exists():
        # Nothing to read in the configured cache, so the steps below write: pick a cache this user can write to.
        cache_dir = _resolve_writable_cache_dir(cache_dir, puma_subdir)
    puma_dir = cache_dir / puma_subdir
    local_shp = puma_dir / shp_name

    # 1. Local cache
    if local_shp.exists():
        print(f"  Re-using cached {state} PUMA shapefile: {local_shp}", flush=True)
        pumas = cast(gpd.GeoDataFrame, gpd.read_file(str(local_shp)))
        print(f"    {len(pumas)} PUMA polygons loaded.", flush=True)
        return pumas

    # 2. S3
    s3_src = f"{S3_PUMAS_DIR.rstrip('/')}/state={state}/"
    print(f"  Local PUMA cache missing; trying S3: {s3_src}", flush=True)
    puma_dir.mkdir(parents=True, exist_ok=True)
    if _s3_sync(s3_src, str(puma_dir)) and local_shp.exists():
        print(f"    Downloaded from S3 → {local_shp}", flush=True)
        pumas = cast(gpd.GeoDataFrame, gpd.read_file(str(local_shp)))
        print(f"    {len(pumas)} PUMA polygons loaded.", flush=True)
        return pumas

    # 3. pygris fallback
    print("  S3 sync failed or empty; falling back to pygris ...", flush=True)
    return fetch_and_sync_pumas(state, puma_year, cache_dir)


# ---------------------------------------------------------------------------
# National HIFLD fetch / load / filter
# ---------------------------------------------------------------------------
#
# The national HIFLD shapefiles are the authoritative source for utility
# service territory polygons.  They are downloaded once and cached locally
# (and on S3), then filtered to the valid utilities for a given state+fuel
# at assignment time.  This avoids the STATE attribute filter problem where
# multi-state utilities (e.g. Pepco filed under DC, Potomac Edison under PA)
# are silently dropped.


_HIFLD_NATIONAL_DIR = "hifld"


def _national_parquet_path(cache_dir: Path, utility_type: str) -> Path:
    """Local parquet path for a national HIFLD dataset."""
    return cache_dir / _HIFLD_NATIONAL_DIR / f"hifld_{utility_type}_national.parquet"


def _national_s3_key(utility_type: str) -> str:
    """S3 key (relative to S3_GIS_DIR) for a national HIFLD parquet."""
    return f"hifld_{utility_type}_national.parquet"


def fetch_national_hifld(
    utility_type: str,
    cache_dir: Path | None = None,
    upload: bool = True,
) -> gpd.GeoDataFrame:
    """Download the full national HIFLD dataset, cache locally, and upload to S3.

    Args:
        utility_type: ``"electric"`` or ``"gas"``.
        cache_dir: Local cache root (default: ``GIS_CACHE_DIR``).
        upload: Whether to upload the parquet to S3.

    Returns:
        GeoDataFrame with all national features (CRS: EPSG:4326).
    """
    cache_dir = _resolve_writable_cache_dir(Path(cache_dir or GIS_CACHE_DIR))
    local_pq = _national_parquet_path(cache_dir, utility_type)
    local_pq.parent.mkdir(parents=True, exist_ok=True)

    if utility_type == "electric":
        print(
            "  Fetching full national HIFLD electric service territories ...",
            flush=True,
        )
        gdf = fetch_geojson_with_fallback(HIFLD_ELEC_URLS, where="1=1")
    elif utility_type == "gas":
        gdf = _load_gas_from_zip_or_api()
    else:
        raise ValueError(f"utility_type must be 'electric' or 'gas', got {utility_type!r}")

    gdf = gdf.to_crs(epsg=4326)
    gdf.to_parquet(local_pq)
    print(
        f"    Saved national {utility_type} HIFLD ({len(gdf)} features) → {local_pq}",
        flush=True,
    )

    if upload:
        s3_dest = f"{S3_GIS_DIR.rstrip('/')}/{_national_s3_key(utility_type)}"
        print(f"    Uploading → {s3_dest}", flush=True)
        s3_cp(local_pq, s3_dest)

    return gdf


def _load_gas_from_zip_or_api() -> gpd.GeoDataFrame:
    """Load the national HIFLD gas dataset from the local DataLumos ZIP or API.

    Tries the local ZIP first (already downloaded); falls back to the HIFLD
    gas API endpoints.
    """
    zip_path = HIFLD_GAS_DATALUMOS_ZIP
    if zip_path.exists():
        print(
            f"  Reading national gas territories from DataLumos ZIP: {zip_path}",
            flush=True,
        )
        with zipfile.ZipFile(zip_path) as zf:
            shp_names = [n for n in zf.namelist() if n.endswith(".shp")]
            if not shp_names:
                raise RuntimeError(f"No .shp found inside {zip_path}")
            gdf = gpd.read_file(f"zip://{zip_path}")
        print(f"    {len(gdf)} national gas features loaded.", flush=True)
        return gdf

    print(
        "  DataLumos gas ZIP not found locally; fetching from HIFLD API ...",
        flush=True,
    )
    return fetch_geojson_with_fallback(
        HIFLD_GAS_URLS,
        where="1=1",
        manual_fallback=(
            f"Download the gas shapefile ZIP manually from {HIFLD_GAS_DATALUMOS_URL} "
            f"and place it at {HIFLD_GAS_DATALUMOS_ZIP}"
        ),
    )


def load_national_hifld(
    utility_type: str,
    cache_dir: Path | None = None,
) -> gpd.GeoDataFrame:
    """Load the national HIFLD dataset: local cache -> S3 -> fetch from source.

    Args:
        utility_type: ``"electric"`` or ``"gas"``.
        cache_dir: Local cache root (default: ``GIS_CACHE_DIR``).

    Returns:
        GeoDataFrame of all national features (CRS: EPSG:4326).
    """
    cache_dir = _resolve_writable_cache_dir(Path(cache_dir or GIS_CACHE_DIR))
    local_pq = _national_parquet_path(cache_dir, utility_type)

    # 1. Local cache
    if local_pq.exists():
        print(
            f"  Re-using cached national {utility_type} HIFLD: {local_pq}",
            flush=True,
        )
        gdf = gpd.read_parquet(str(local_pq))
        print(f"    {len(gdf)} features loaded.", flush=True)
        return gdf

    # 2. S3
    s3_key = _national_s3_key(utility_type)
    s3_src = f"{S3_GIS_DIR.rstrip('/')}/{s3_key}"
    print(
        f"  National {utility_type} HIFLD not cached locally; trying S3: {s3_src}",
        flush=True,
    )
    local_pq.parent.mkdir(parents=True, exist_ok=True)
    dl_rc = subprocess.run(["aws", "s3", "cp", s3_src, str(local_pq)], check=False).returncode
    if dl_rc == 0 and local_pq.exists():
        print(f"    Downloaded from S3 → {local_pq}", flush=True)
        gdf = gpd.read_parquet(str(local_pq))
        print(f"    {len(gdf)} features loaded.", flush=True)
        return gdf

    # 3. Fetch from source
    print(
        f"  S3 download failed; fetching national {utility_type} HIFLD from source ...",
        flush=True,
    )
    return fetch_national_hifld(utility_type, cache_dir)


def filter_hifld_for_state(
    national_gdf: gpd.GeoDataFrame,
    state: str,
    fuel: str,
) -> gpd.GeoDataFrame:
    """Filter a national HIFLD GeoDataFrame to valid utilities for a state.

    Uses the HIFLD NAME -> std_name mapping from ``utility_codes.py`` to
    keep only features matching pre-defined valid utilities for the given
    state and fuel type.  The ``NAME`` column is replaced with a ``utility``
    column containing the standardised short name, which is what downstream
    functions (``calculate_puma_utility_overlap``, etc.) expect.

    Args:
        national_gdf: Full national HIFLD GeoDataFrame (from
            :func:`load_national_hifld`).
        state: 2-letter state code.
        fuel: ``"electric"`` or ``"gas"``.

    Returns:
        GeoDataFrame with only the valid utilities for this state, with a
        ``utility`` column containing std_names.
    """
    hifld_map = get_hifld_to_std_name(state, fuel)
    if not hifld_map:
        raise ValueError(
            f"No HIFLD name mappings found for state={state!r}, fuel={fuel!r}. "
            "Add hifld_names to the relevant records in utils/utility_codes.py."
        )

    name_col = "NAME" if "NAME" in national_gdf.columns else "comp_full"
    mask = national_gdf[name_col].isin(hifld_map.keys())
    filtered = national_gdf[mask].copy()

    if filtered.empty:
        found_names = sorted(national_gdf[name_col].unique()[:20])
        raise RuntimeError(
            f"No HIFLD features matched any valid {fuel} utility for {state}. "
            f"Expected HIFLD names: {sorted(hifld_map.keys())}. "
            f"Sample names in data: {found_names}"
        )

    filtered["utility"] = filtered[name_col].map(hifld_map)

    matched = sorted(filtered["utility"].unique())
    expected = sorted(set(hifld_map.values()))
    missing = sorted(set(expected) - set(matched))
    if missing:
        print(
            f"  NOTE: {len(missing)} {fuel} utility(ies) for {state} had no HIFLD "
            f"polygon match: {missing}. Their PUMAs will be filled via "
            "nearest-neighbor.",
            flush=True,
        )

    print(
        f"    Filtered to {len(filtered)} {fuel} features for {state} ({len(matched)} utilities: {matched})",
        flush=True,
    )
    return cast(gpd.GeoDataFrame, filtered)


# ---------------------------------------------------------------------------
# State-published territory layers (local cache → S3 → ArcGIS)
# ---------------------------------------------------------------------------


def load_arcgis_territories(
    url: str,
    filename: str,
    cache_subdir: str,
    cache_dir: Path | None = None,
    upload: bool = True,
) -> gpd.GeoDataFrame:
    """Load one ArcGIS territory layer: local cache -> S3 -> fetch from source.

    The first run fetches every feature from the layer's ``/query`` endpoint,
    saves it as GeoParquet and copies that file to ``S3_GIS_DIR``. Later runs
    read the saved copy, so the assignment does not change when the agency
    edits its layer. Delete both copies to take a new snapshot.

    Args:
        url: ArcGIS REST ``.../query`` endpoint for the layer.
        filename: Parquet filename, used locally and on S3.
        cache_subdir: Directory under ``cache_dir`` for the local copy.
        cache_dir: Local cache root (default: ``GIS_CACHE_DIR``).
        upload: Whether to copy a freshly fetched file to S3.

    Returns:
        GeoDataFrame of every feature in the layer (CRS: EPSG:4326).
    """
    cache_dir = _resolve_writable_cache_dir(Path(cache_dir or GIS_CACHE_DIR))
    local_pq = cache_dir / cache_subdir / filename
    s3_uri = f"{S3_GIS_DIR.rstrip('/')}/{filename}"

    if local_pq.exists():
        print(f"  Re-using cached territories: {local_pq}", flush=True)
        return gpd.read_parquet(str(local_pq))

    local_pq.parent.mkdir(parents=True, exist_ok=True)
    print(f"  Territories not cached locally; trying S3: {s3_uri}", flush=True)
    rc = subprocess.run(["aws", "s3", "cp", s3_uri, str(local_pq)], check=False).returncode
    if rc == 0 and local_pq.exists():
        print(f"    Downloaded from S3 → {local_pq}", flush=True)
        return gpd.read_parquet(str(local_pq))

    print(f"  Not on S3; fetching from {url}", flush=True)
    gdf = paginate_arcgis_geojson(url).to_crs(epsg=4326)
    gdf.to_parquet(local_pq)
    print(f"    Saved {len(gdf)} features → {local_pq}", flush=True)
    if upload:
        print(f"    Uploading → {s3_uri}", flush=True)
        s3_cp(local_pq, s3_uri)
    return gdf


# ---------------------------------------------------------------------------
# Cell-keyed assignment (PUMA, county, city)
# ---------------------------------------------------------------------------
#
# A cell is one combination of ResStock's three location columns (in.puma,
# in.county, in.city). Census blocks get the same three values, block weights
# are summed by cell and utility, and each building draws its utility from its
# cell's shares. See
# context/methods/data_prep/resstock/utility_assignment/cell_based_building_assignment.md.

CELL_COLS: tuple[str, ...] = ("puma", "county", "city")
# Where a cell's probabilities come from, in order: the cell, then its PUMA and
# county, then its PUMA.
CELL_FALLBACK_LEVELS: tuple[tuple[str, ...], ...] = (("puma", "county", "city"), ("puma", "county"), ("puma",))
CITY_OTHER_PLACE = "In another census Place"
CITY_NO_PLACE = "Not in a census Place"
# A territory with at least this share of its area inside another utility's
# territory is a carve-out of it, and takes every block the two share.
CONTAINED_TERRITORY_MIN_AREA_SHARE = 0.9


def load_census_places(state: str, year: int) -> gpd.GeoDataFrame:
    """Fetch Census place boundaries (incorporated places and CDPs) via pygris.

    Returns:
        GeoDataFrame with the place ``NAME`` and its polygon, in the TIGER CRS.
    """
    raw = cast(gpd.GeoDataFrame, pygris_places(state=state, year=year, cache=True))
    return cast(gpd.GeoDataFrame, raw[["NAME", "geometry"]])


def resstock_named_cities(cities: Iterable[str], state: str) -> list[str]:
    """Place names that ResStock's ``in.city`` spells out for a state.

    ``in.city`` holds ``"<ST>, <place name>"`` for the larger cities and one of
    two catch-all values for every other building.
    """
    prefix = f"{state}, "
    return sorted({c[len(prefix) :] for c in cities if c is not None and c.startswith(prefix)})


def add_block_cells(
    blocks: gpd.GeoDataFrame,
    pumas: gpd.GeoDataFrame,
    places: gpd.GeoDataFrame,
    named_cities: list[str],
    state: str,
    state_crs: int,
) -> gpd.GeoDataFrame:
    """Give every census block the three cell values a ResStock building has.

    - ``puma``: the PUMA that contains the block's internal point. A block
      whose point is outside every PUMA polygon (cartographic boundaries stop
      at the shoreline) takes the nearest PUMA.
    - ``county``: characters 3-5 of the block GEOID.
    - ``city``: ``"<ST>, <name>"`` when the block is in a place ResStock names,
      ``"In another census Place"`` in any other place, and
      ``"Not in a census Place"`` outside every place.

    Args:
        blocks: Block internal points with ``block_geoid`` and
            ``housing_units`` (from :func:`load_census_blocks`).
        pumas: PUMA polygons with ``PUMACE10``.
        places: Census place polygons with ``NAME``, of the vintage ResStock
            used.
        named_cities: Place names from :func:`resstock_named_cities`.
        state: 2-letter state code, as ``in.city`` writes it.
        state_crs: EPSG code of a projected CRS for the state.

    Returns:
        ``blocks`` projected to ``state_crs`` with ``puma``, ``county`` and
        ``city`` added.
    """
    place_names = places["NAME"].tolist()
    missing = sorted(set(named_cities) - set(place_names))
    if missing:
        raise ValueError(
            f"ResStock names cities that are not among the {state} Census places: {missing}. "
            "Check the place vintage and how in.city spells them."
        )
    repeated = sorted(n for n in named_cities if place_names.count(n) > 1)
    if repeated:
        raise ValueError(f"More than one {state} Census place is named {repeated}; in.city cannot tell them apart.")

    out = cast(gpd.GeoDataFrame, blocks.to_crs(epsg=state_crs).reset_index(drop=True))
    points = cast(gpd.GeoDataFrame, out[["geometry"]])
    pumas_proj = cast(gpd.GeoDataFrame, pumas[["PUMACE10", "geometry"]].to_crs(epsg=state_crs))
    places_proj = cast(gpd.GeoDataFrame, places[["NAME", "geometry"]].to_crs(epsg=state_crs))

    in_puma = gpd.sjoin(points, pumas_proj, how="left", predicate="within")
    in_puma = in_puma[~in_puma.index.duplicated()]
    puma = in_puma["PUMACE10"]
    outside = puma.isna()
    if outside.any():
        nearest = gpd.sjoin_nearest(points[outside.to_numpy()], pumas_proj, how="left")
        nearest = nearest[~nearest.index.duplicated()]
        puma = puma.fillna(nearest["PUMACE10"])
        homes = int(out.loc[outside.to_numpy(), "housing_units"].sum())
        print(
            f"    {int(outside.sum()):,} blocks ({homes:,} homes) are outside every PUMA polygon; "
            "each took the nearest PUMA.",
            flush=True,
        )

    in_place = gpd.sjoin(points, places_proj, how="left", predicate="within")
    place = in_place[~in_place.index.duplicated()]["NAME"]
    city = np.where(
        place.isna(),
        CITY_NO_PLACE,
        np.where(place.isin(named_cities), f"{state}, " + place.fillna(""), CITY_OTHER_PLACE),
    )

    out["puma"] = puma.to_numpy()
    out["county"] = out["block_geoid"].str.slice(2, 5)
    out["city"] = city
    return out


def carve_out_contained_territories(
    territories: gpd.GeoDataFrame,
    min_area_share: float = CONTAINED_TERRITORY_MIN_AREA_SHARE,
    label: str = "",
) -> gpd.GeoDataFrame:
    """Remove a territory from the territory that contains it.

    A municipal utility is often drawn on top of the utility around it, whose
    polygon has no hole for it. When at least ``min_area_share`` of one
    territory's area lies inside another, the inner one is cut out of the
    outer one, so every block they share goes to the inner utility. Two
    territories that each lie that far inside the other are near copies, and
    are left alone.

    Args:
        territories: One row per utility, with ``utility`` and a valid
            geometry in a projected CRS.
        min_area_share: Share of the inner territory's area that must lie
            inside the outer one.
        label: Name for the printed lines.

    Returns:
        ``territories`` with the outer geometries cut.
    """
    out = cast(gpd.GeoDataFrame, territories.reset_index(drop=True).copy())
    shapes = out.geometry.tolist()
    names = out["utility"].tolist()
    left, right = out.sindex.query(out.geometry, predicate="intersects")
    touching = {(int(i), int(k)) for i, k in zip(left, right, strict=True) if i != k}

    def share_inside(inner: int, outer: int) -> float:
        area = shapes[inner].area
        return shapes[inner].intersection(shapes[outer]).area / area if area > 0 else 0.0

    for inner, outer in sorted(touching):
        share = share_inside(inner, outer)
        if share < min_area_share or share_inside(outer, inner) >= min_area_share:
            continue
        out.loc[outer, "geometry"] = out.geometry[outer].difference(shapes[inner])
        print(
            f"    {label} territory {names[inner]} is {share:.0%} inside {names[outer]}: "
            f"{names[inner]} takes every block they share.",
            flush=True,
        )
    return out


def calculate_cell_utility_weights(
    blocks: gpd.GeoDataFrame,
    utility_gdf: gpd.GeoDataFrame,
    state_crs: int,
    weight_col: str = "housing_units",
    label: str = "",
    contained_min_area_share: float | None = CONTAINED_TERRITORY_MIN_AREA_SHARE,
) -> pl.DataFrame:
    """Sum a block weight by cell and utility.

    Each block goes whole, by its internal point, to every utility polygon
    that contains the point. A territory that lies inside another is first
    cut out of it (:func:`carve_out_contained_territories`). A block that is
    still inside more than one utility splits its weight equally among them.
    A block outside every polygon is left out, so a cell's probabilities come
    from its covered blocks.

    Args:
        blocks: Block points with the cell columns (from
            :func:`add_block_cells`) and ``weight_col``.
        utility_gdf: Territory polygons with a ``utility`` column.
        state_crs: EPSG code of a projected CRS for the state.
        weight_col: ``housing_units`` for electric, ``gas_heated_homes`` for gas.
        label: Name for the printed coverage lines.
        contained_min_area_share: Threshold for the cut. ``None`` skips it,
            so every overlap is split equally.

    Returns:
        DataFrame with the cell columns, ``utility`` and ``weight``, one row
        per cell and utility with weight above zero.
    """
    territories = cast(gpd.GeoDataFrame, utility_gdf[["utility", "geometry"]].to_crs(epsg=state_crs))
    territories["geometry"] = territories.geometry.make_valid()
    territories = cast(gpd.GeoDataFrame, territories.dissolve("utility").reset_index())
    if contained_min_area_share is not None:
        territories = carve_out_contained_territories(territories, contained_min_area_share, label)
    blocks_proj = cast(gpd.GeoDataFrame, blocks[["block_geoid", *CELL_COLS, weight_col, "geometry"]]).to_crs(
        epsg=state_crs
    )

    joined = gpd.sjoin(blocks_proj, territories, how="inner", predicate="within")
    block_utilities = (
        pl.from_pandas(joined[["block_geoid", *CELL_COLS, "utility", weight_col]])
        .unique(["block_geoid", "utility"])
        .with_columns(pl.len().over("block_geoid").alias("n_utilities"))
        .with_columns((pl.col(weight_col) / pl.col("n_utilities")).alias("weight"))
    )

    total = float(blocks_proj[weight_col].sum())
    covered = float(block_utilities["weight"].sum())
    shared = float(block_utilities.filter(pl.col("n_utilities") > 1)["weight"].sum())
    if total > 0:
        print(
            f"    {label} {weight_col}: {total:,.0f} in all | outside every polygon {total - covered:,.0f} "
            f"({(total - covered) / total:.2%}, left out) | inside two or more polygons {shared:,.0f} "
            f"({shared / total:.2%}, split equally)",
            flush=True,
        )

    return (
        block_utilities.group_by([*CELL_COLS, "utility"])
        .agg(pl.col("weight").sum())
        .filter(pl.col("weight") > 0)
        .sort([*CELL_COLS, "utility"])
    )


def calculate_cell_utility_probabilities(weights: pl.DataFrame, cells: pl.DataFrame) -> pl.DataFrame:
    """Turn cell-by-utility weights into probabilities for each building cell.

    A cell takes its probabilities from the first level of
    :data:`CELL_FALLBACK_LEVELS` that has any weight: the cell itself, its
    PUMA and county, or its PUMA.

    Args:
        weights: Output of :func:`calculate_cell_utility_weights`.
        cells: The cells that have buildings (the cell columns; duplicates
            are dropped).

    Returns:
        DataFrame with the cell columns, ``utility``, ``probability`` (sums to
        1 within a cell) and ``level`` (the columns the probabilities are
        keyed on, joined by ``/``).

    Raises:
        ValueError: If a cell has no weight even at PUMA level.
    """
    remaining = cells.select(CELL_COLS).unique()
    found: list[pl.DataFrame] = []
    for keys in CELL_FALLBACK_LEVELS:
        level_weights = weights.group_by([*keys, "utility"]).agg(pl.col("weight").sum()).filter(pl.col("weight") > 0)
        matched = remaining.join(level_weights, on=list(keys), how="inner")
        found.append(matched.select(*CELL_COLS, "utility", "weight", pl.lit("/".join(keys)).alias("level")))
        remaining = remaining.join(level_weights.select(keys).unique(), on=list(keys), how="anti")
    if remaining.height:
        raise ValueError(
            "These cells have buildings but no territory weight, even in the whole PUMA "
            f"(borrowing from a neighboring PUMA is not implemented): {remaining.sort(CELL_COLS).rows()}"
        )
    return (
        pl.concat(found)
        .with_columns((pl.col("weight") / pl.col("weight").sum().over(CELL_COLS)).alias("probability"))
        .drop("weight")
        .sort([*CELL_COLS, "utility"])
    )


def sample_utility_per_cell(
    bldgs: pl.DataFrame,
    cell_probs: pl.DataFrame,
    utility_col_name: str,
    only_with_gas_connection: bool = False,
    seed: int = 42,
) -> pl.DataFrame:
    """Draw one utility per building from its cell's probabilities.

    Buildings are drawn in ``bldg_id`` order from one
    ``numpy.random.RandomState(seed)`` stream, so a rerun gives the same
    assignment.

    Args:
        bldgs: ``bldg_id``, the cell columns and ``has_natgas_connection``.
        cell_probs: Output of :func:`calculate_cell_utility_probabilities`.
        utility_col_name: Name for the output utility column.
        only_with_gas_connection: Draw only for buildings with a gas
            connection. The others get null and use no random number.
        seed: Random seed.

    Returns:
        DataFrame with ``bldg_id`` and ``utility_col_name``, sorted by
        ``bldg_id``.
    """
    utilities = sorted(cell_probs["utility"].unique().to_list())
    position = {u: i for i, u in enumerate(utilities)}
    cell_p: dict[tuple, np.ndarray] = {}
    for *cell, utility, probability in cell_probs.select(*CELL_COLS, "utility", "probability").iter_rows():
        cell_p.setdefault(tuple(cell), np.zeros(len(utilities)))[position[utility]] = probability

    rng = np.random.RandomState(seed)
    drawn: list[str | None] = []
    ordered = bldgs.sort("bldg_id")
    for *cell, has_gas in ordered.select(*CELL_COLS, "has_natgas_connection").iter_rows():
        if only_with_gas_connection and not has_gas:
            drawn.append(None)
            continue
        p = cell_p.get(tuple(cell))
        if p is None:
            raise ValueError(f"No probabilities for cell {tuple(cell)}.")
        drawn.append(str(rng.choice(utilities, p=p / p.sum())))
    return ordered.select("bldg_id").with_columns(pl.Series(utility_col_name, drawn, dtype=pl.String))


def print_cell_assignment_summary(
    bldgs: pl.DataFrame,
    cell_probs: pl.DataFrame,
    assigned: pl.DataFrame,
    utility_col_name: str,
    only_with_gas_connection: bool = False,
) -> None:
    """Print the fallback level buildings were drawn at, and expected vs drawn counts.

    Expected buildings for a utility is the sum of its probability over the
    buildings that were drawn. The draw lands near that number, not on it.
    """
    eligible = bldgs.filter(pl.col("has_natgas_connection")) if only_with_gas_connection else bldgs
    levels = (
        eligible.join(cell_probs.select(*CELL_COLS, "level").unique(), on=list(CELL_COLS), how="left")
        .group_by("level")
        .len("buildings")
    )
    by_level = {row["level"]: row["buildings"] for row in levels.iter_rows(named=True)}
    expected = (
        eligible.join(cell_probs, on=list(CELL_COLS), how="inner")
        .group_by("utility")
        .agg(pl.col("probability").sum().alias("expected"))
    )
    got = (
        assigned.filter(pl.col(utility_col_name).is_not_null())
        .group_by(pl.col(utility_col_name).alias("utility"))
        .len("drawn")
    )
    table = expected.join(got, on="utility", how="full", coalesce=True).fill_null(0).sort("expected", descending=True)
    n = eligible.height
    print(f"\n{utility_col_name}: {n:,} buildings drawn. By level: {by_level}", flush=True)
    print(f"  {'utility':<24} {'expected':>10} {'drawn':>8} {'expected %':>11} {'drawn %':>9}", flush=True)
    for row in table.iter_rows(named=True):
        print(
            f"  {row['utility']:<24} {row['expected']:>10.1f} {row['drawn']:>8,} "
            f"{row['expected'] / n:>11.2%} {row['drawn'] / n:>9.2%}",
            flush=True,
        )
