#!/usr/bin/env python3
"""Aggregate PJM zone loads to utility-level profiles.

Reads local zone parquet (``zone={CODE}/year=YYYY/month=MM/data.parquet``, Data
Miner zone codes), maps each utility to its zone(s) via the PJM utility-zone crosswalk
(`data/pjm/zone_mapping/csv/pjm_utility_zone_mapping.csv`), sums zone loads by
timestamp, and writes utility-level parquet locally.

Each Maryland utility maps to exactly one Data Miner zone (bge->BC, pepco->PEP,
dpl->DPL, poted->AP), so a utility series equals its zone series. The
``capacity_weight`` column is for capacity-cost allocation and is intentionally
NOT applied here — load is assigned in full to the mapped utility.

Flagged zone-hours (``value_flag=True`` in the raw zone data) are linearly
interpolated before aggregation; the utility output carries an ``interpolated``
boolean marking any utility-hour built from an interpolated zone-hour.

Input:  zone parquet:    zone={CODE}/year=YYYY/month=MM/data.parquet
        (timestamp, load_mw, value_flag)
Output: utility parquet: utility={slug}/year=YYYY/month=MM/data.parquet
        (timestamp, utility, load_mw, interpolated)

Load-area mode (``--path-load-area-mapping-csv``) builds the same utility
output from the per-load-area series instead of the zone sums, using
`data/pjm/zone_mapping/csv/pjm_utility_load_area_mapping.csv`
(``utility,dataminer_zone,load_area``). Pepco then maps to the ``PEPCO`` load
area alone, without SMECO. Flagged load-area hours are interpolated per load
area, with the same ``interpolated`` flag.

Input:  load_area={NAME}/year=YYYY/month=MM/data.parquet
        (timestamp, zone, load_mw, value_flag)
Output: utility={slug}/year=YYYY/month=MM/data.parquet (same as zone mode)

Upload to S3 via the Justfile `upload` recipe.

Usage:
    uv run python -m data.pjm.hourly_demand.aggregate_pjm_utility_loads \\
        --year 2025 --utility all \\
        --path-zone-mapping-csv data/pjm/zone_mapping/csv/pjm_utility_zone_mapping.csv \\
        --path-local-zones data/pjm/hourly_demand/zones/ \\
        --path-local-utilities data/pjm/hourly_demand/utilities/

    uv run python -m data.pjm.hourly_demand.aggregate_pjm_utility_loads \\
        --year 2025 --utility all \\
        --path-load-area-mapping-csv data/pjm/zone_mapping/csv/pjm_utility_load_area_mapping.csv \\
        --path-local-load-areas data/pjm/hourly_demand/load_areas/ \\
        --path-local-utilities-by-load-area data/pjm/hourly_demand/utilities_by_load_area/
"""

from __future__ import annotations

import argparse
import io
from pathlib import Path

import polars as pl
from cloudpathlib import S3Path

from data.pjm.hourly_demand.validate_pjm_demand_parquet import expected_hours_in_year


def load_zone_mapping(path: str, required: frozenset[str] = frozenset({"utility", "dataminer_zone"})) -> pl.DataFrame:
    """Load a PJM utility crosswalk CSV (local or S3) and check its columns."""
    df = pl.read_csv(io.BytesIO(S3Path(path).read_bytes())) if path.startswith("s3://") else pl.read_csv(path)

    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Mapping CSV {path} missing columns: {sorted(missing)}")
    return df


def load_load_area_mapping(path: str) -> pl.DataFrame:
    """Load the utility -> load-area crosswalk CSV (local or S3)."""
    return load_zone_mapping(path, frozenset({"utility", "dataminer_zone", "load_area"}))


def get_utility_zone_mapping(mapping_df: pl.DataFrame, column: str = "dataminer_zone") -> dict[str, list[str]]:
    """Extract utility -> sorted unique list of series names in ``column``.

    ``column`` is ``dataminer_zone`` for zone mode or ``load_area`` for
    load-area mode.
    """
    result: dict[str, list[str]] = {}
    for row in mapping_df.select("utility", column).unique().iter_rows(named=True):
        result.setdefault(str(row["utility"]), []).append(str(row[column]))
    return {u: sorted(set(z)) for u, z in result.items()}


def load_zone_data(zone_base: str, year: int, zones: list[str]) -> pl.DataFrame:
    """Load local zone parquet for the given zones and year."""
    collected = (
        pl.scan_parquet(zone_base, hive_partitioning=True)
        .filter(pl.col("zone").is_in(zones))
        .filter(pl.col("year") == year)
        .collect()
    )
    if not isinstance(collected, pl.DataFrame):
        raise TypeError("Expected DataFrame from zone data collect()")
    if collected.is_empty():
        raise ValueError(
            f"No zone data for year={year}, zones={zones}. Run fetch-zone-data "
            f"first so {zone_base} has zone={{CODE}}/year={year}/ partitions."
        )
    return collected


def load_load_area_data(load_area_base: str, year: int, load_areas: list[str]) -> pl.DataFrame:
    """Load local load-area parquet for the given load areas and year."""
    collected = (
        pl.scan_parquet(load_area_base, hive_partitioning=True)
        .filter(pl.col("load_area").is_in(load_areas))
        .filter(pl.col("year") == year)
        .collect()
    )
    if not isinstance(collected, pl.DataFrame):
        raise TypeError("Expected DataFrame from load-area data collect()")
    found = set(collected["load_area"].unique().to_list()) if collected.height else set()
    missing = set(load_areas) - found
    if missing:
        raise ValueError(
            f"No load-area data for year={year}, load_areas={sorted(missing)}. Run fetch-zone-data "
            f"first so {load_area_base} has load_area={{NAME}}/year={year}/ partitions."
        )
    return collected


def interpolate_flagged_zone_hours(zone_df: pl.DataFrame, key: str = "zone") -> pl.DataFrame:
    """Linearly interpolate zone-hours marked bad in the raw zone data.

    Zones are stored as a faithful mirror of PJM with a ``value_flag`` column
    marking hours where a constituent load area reported a bad value. Here, for
    the curated utility product, we null those hours' ``load_mw`` and interpolate
    per series (``key``: ``zone`` or ``load_area``) in timestamp order (the
    hourly grid is uniform in instant order, so position-based interpolation is
    exact), then forward/backward fill any flagged endpoints.
    """
    if "value_flag" not in zone_df.columns:
        return zone_df

    flagged = zone_df.filter(pl.col("value_flag"))
    if flagged.height:
        print(f"  Interpolating {flagged.height} flagged {key}-hour(s):")
        for r in flagged.select(key, "timestamp", "load_mw").iter_rows(named=True):
            print(f"    {r[key]} {r['timestamp']}: raw {r['load_mw']:.1f} MW -> interpolated")

    return (
        zone_df.sort(key, "timestamp")
        .with_columns(pl.when(pl.col("value_flag")).then(None).otherwise(pl.col("load_mw")).alias("load_mw"))
        .with_columns(pl.col("load_mw").interpolate().over(key))
        .with_columns(pl.col("load_mw").fill_null(strategy="forward").over(key))
        .with_columns(pl.col("load_mw").fill_null(strategy="backward").over(key))
    )


def aggregate_utility_load(
    zone_df: pl.DataFrame,
    utility_name: str,
    zones: list[str],
    key: str = "zone",
) -> pl.DataFrame:
    """Sum zone (or load-area, with ``key="load_area"``) loads for one utility by timestamp.

    Carries an ``interpolated`` flag forward: a utility-hour is marked
    interpolated when any constituent zone-hour was ``value_flag=True`` (and so
    had its ``load_mw`` interpolated by :func:`interpolate_flagged_zone_hours`).
    """
    utility_data = zone_df.filter(pl.col(key).is_in(zones))
    if utility_data.is_empty():
        raise ValueError(f"No data found for utility {utility_name} {key}s {zones}")

    interpolated_flag = pl.col("value_flag").any() if "value_flag" in utility_data.columns else pl.lit(False)
    return (
        utility_data.group_by("timestamp")
        .agg(
            pl.col("load_mw").sum().alias("load_mw"),
            interpolated_flag.alias("interpolated"),
        )
        .with_columns(pl.lit(utility_name).alias("utility"))
        .select(["timestamp", "utility", "load_mw", "interpolated"])
        .sort("timestamp")
    )


def write_utility_loads_local(utility_df: pl.DataFrame, utility_base: str, utility_name: str) -> None:
    """Write utility load Hive parquet.

    Layout: utility={slug}/year=YYYY/month=MM/data.parquet (Eastern wall-clock
    year/month), matching the NYISO/ISO-NE/EIA convention.

    Writes one ``data.parquet`` per partition (matching the documented S3 layout)
    rather than relying on Polars' auto-named partition files. Partition columns
    are encoded in the path, not the file.
    """
    output_df = utility_df.with_columns(
        pl.col("timestamp").dt.year().alias("year"),
        pl.col("timestamp").dt.month().alias("month"),
    )
    base = Path(utility_base)
    for (utility, year, month), part_df in output_df.partition_by(["utility", "year", "month"], as_dict=True).items():
        part_dir = base / f"utility={utility}" / f"year={year}" / f"month={month:02d}"
        part_dir.mkdir(parents=True, exist_ok=True)
        part_df.select("timestamp", "load_mw", "interpolated").write_parquet(
            part_dir / "data.parquet", compression="zstd"
        )
    print(f"  Wrote utility={utility_name} partition under {base}")


def _process_utilities(
    series_df: pl.DataFrame,
    utility_map: dict[str, list[str]],
    utilities: list[str],
    year: int,
    path_output: str,
    key: str,
) -> None:
    """Interpolate flagged hours, aggregate each utility, and write its partitions."""
    series_df = interpolate_flagged_zone_hours(series_df, key=key)
    expected = expected_hours_in_year(year)

    for utility_name in utilities:
        names = utility_map[utility_name]
        print(f"\n{'=' * 60}")
        print(f"UTILITY: {utility_name}  ({key}s: {names})")
        print("=" * 60)

        utility_df = aggregate_utility_load(series_df, utility_name, names, key=key)
        n = len(utility_df)
        if n != expected:
            print(f"  WARNING: expected {expected} hours, got {n}")
        else:
            print(f"  Hour count: {expected}")

        print("  Load statistics (MW):")
        print(f"    Min:  {utility_df['load_mw'].min():.2f}")
        print(f"    Max:  {utility_df['load_mw'].max():.2f}")
        print(f"    Mean: {utility_df['load_mw'].mean():.2f}")

        write_utility_loads_local(utility_df, path_output, utility_name)


def main() -> None:
    parser = argparse.ArgumentParser(description="Aggregate PJM zone or load-area loads to utility-level profiles.")
    parser.add_argument("--year", type=int, required=True, help="Calendar year.")
    parser.add_argument(
        "--utility",
        type=str,
        default="all",
        help="Specific utility slug, or 'all' (default: all).",
    )
    parser.add_argument(
        "--path-zone-mapping-csv",
        dest="path_zone_mapping_csv",
        type=str,
        default=None,
        help="Zone mode: path to pjm_utility_zone_mapping.csv (local or S3).",
    )
    parser.add_argument(
        "--path-local-zones",
        dest="path_local_zones",
        type=str,
        default=None,
        help="Zone mode: local directory with zone parquet inputs.",
    )
    parser.add_argument(
        "--path-local-utilities",
        dest="path_local_utilities",
        type=str,
        default=None,
        help="Zone mode: local directory for utility parquet output.",
    )
    parser.add_argument(
        "--path-load-area-mapping-csv",
        dest="path_load_area_mapping_csv",
        type=str,
        default=None,
        help="Load-area mode: path to pjm_utility_load_area_mapping.csv (local or S3).",
    )
    parser.add_argument(
        "--path-local-load-areas",
        dest="path_local_load_areas",
        type=str,
        default=None,
        help="Load-area mode: local directory with load-area parquet inputs.",
    )
    parser.add_argument(
        "--path-local-utilities-by-load-area",
        dest="path_local_utilities_by_load_area",
        type=str,
        default=None,
        help="Load-area mode: local directory for utility parquet output.",
    )

    args = parser.parse_args()
    year = args.year

    zone_args = (args.path_zone_mapping_csv, args.path_local_zones, args.path_local_utilities)
    area_args = (
        args.path_load_area_mapping_csv,
        args.path_local_load_areas,
        args.path_local_utilities_by_load_area,
    )
    load_area_mode = any(a is not None for a in area_args)
    if load_area_mode:
        if any(a is not None for a in zone_args):
            parser.error("Pass either the zone-mode paths or the load-area-mode paths, not both.")
        if any(a is None for a in area_args):
            parser.error(
                "Load-area mode needs --path-load-area-mapping-csv, --path-local-load-areas "
                "and --path-local-utilities-by-load-area."
            )
    elif any(a is None for a in zone_args):
        parser.error("Zone mode needs --path-zone-mapping-csv, --path-local-zones and --path-local-utilities.")
    for value in (*zone_args, *area_args):
        if value is not None and ("{{" in value or "}}" in value):
            parser.error(f"Path looks like uninterpolated Just: {value!r}. Pass a resolved path.")

    if load_area_mode:
        key = "load_area"
        mapping_df = load_load_area_mapping(args.path_load_area_mapping_csv)
        path_input, path_output = args.path_local_load_areas, args.path_local_utilities_by_load_area
    else:
        key = "zone"
        mapping_df = load_zone_mapping(args.path_zone_mapping_csv)
        path_input, path_output = args.path_local_zones, args.path_local_utilities
    utility_map = get_utility_zone_mapping(mapping_df, "load_area" if load_area_mode else "dataminer_zone")

    selected = args.utility.lower()
    if selected != "all" and selected not in utility_map:
        valid = ", ".join(sorted(utility_map.keys()))
        parser.error(f"Invalid --utility '{args.utility}'. Valid: all, {valid}")

    utilities_to_process = sorted(utility_map.keys()) if selected == "all" else [selected]

    all_needed: set[str] = set()
    for u in utilities_to_process:
        all_needed.update(utility_map[u])

    print("=" * 60)
    print("PJM UTILITY LOAD AGGREGATION" + (" (BY LOAD AREA)" if load_area_mode else ""))
    print("=" * 60)
    print(f"Year: {year}")
    print(f"{key} input: {path_input}")
    print(f"Utility output: {path_output}")
    print(f"Utilities: {', '.join(utilities_to_process)}")
    print(f"{key}s needed: {sorted(all_needed)}")
    print("=" * 60)

    if load_area_mode:
        series_df = load_load_area_data(path_input, year, sorted(all_needed)).drop("zone")
    else:
        series_df = load_zone_data(path_input, year, sorted(all_needed))
    print(f"  Total {key} rows: {len(series_df):,}")

    _process_utilities(series_df, utility_map, utilities_to_process, year, path_output, key)

    print(f"\n{'=' * 60}")
    print("All utilities processed")
    print("  Run Justfile upload recipe to sync to S3")
    print("=" * 60)


if __name__ == "__main__":
    main()
