#!/usr/bin/env python3
"""Validate PJM zonal hourly demand: schema, completeness, ranges, gaps.

Two entry points:

- :func:`validate_zone_loads` — in-memory check used by the fetch script before
  it writes anything. Returns ``(ok, messages)``; ``ok=False`` blocks the write.
- :func:`main` — CLI QA battery over local Hive-partitioned parquet
  (``zone=*/year=*/month=*/data.parquet``), run after fetch/aggregate and before
  upload. With ``--path-local-load-areas`` it runs the same checks on
  ``load_area=*/year=*/month=*/data.parquet`` and checks that each zone's load
  areas sum to the zone series every hour.

Completeness is checked against the **Eastern calendar year**: a full year is
8760 hours (8784 in a leap year), counted DST-aware off UTC so the spring-forward
and fall-back days are handled correctly (no missing/extra wall-clock hours).

Usage:
    uv run python -m data.pjm.hourly_demand.validate_pjm_demand_parquet \\
        --path-local-zones data/pjm/hourly_demand/zones \\
        --path-local-load-areas data/pjm/hourly_demand/load_areas
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

from utils.numeric import as_float, as_int

ET = ZoneInfo("America/New_York")
UTC = ZoneInfo("UTC")

EXPECTED_SCHEMA = {
    "timestamp": pl.Datetime("us", "America/New_York"),
    "zone": pl.String,
    "load_mw": pl.Float64,
    "value_flag": pl.Boolean,
}

EXPECTED_LOAD_AREA_SCHEMA = {
    "timestamp": pl.Datetime("us", "America/New_York"),
    "zone": pl.String,
    "load_area": pl.String,
    "load_mw": pl.Float64,
    "value_flag": pl.Boolean,
}

# Load areas must sum to their zone within this many MW in every hour.
SUM_TOLERANCE_MW = 1e-6

LOAD_FLOOR = 0.0
LOAD_CEILING = 50_000.0  # PJM zones range widely; this is a sanity ceiling

# Soft peak expectations (MW) for spot-check warnings, by Data Miner zone code.
PEAK_SANITY: dict[str, tuple[float, float]] = {
    "BC": (4_000.0, 8_000.0),  # BGE summer peak ~6,100 MW
}


def expected_hours_in_year(year: int) -> int:
    """DST-aware count of distinct wall-clock hours in an Eastern calendar year."""
    start = datetime(year, 1, 1, tzinfo=ET).astimezone(UTC)
    end = datetime(year + 1, 1, 1, tzinfo=ET).astimezone(UTC)
    return int((end - start).total_seconds() // 3600)


def validate_zone_loads(
    df: pl.DataFrame,
    zones: list[str],
    year: int,
    *,
    key: str = "zone",
) -> tuple[bool, list[str]]:
    """In-memory validation of a (timestamp, <key>, load_mw) frame for one year.

    ``key`` is the series column: ``zone`` (default) or ``load_area``. Hard-fails
    (``ok=False``) on missing series, wrong hour counts, nulls, negatives,
    duplicates, or internal gaps. Peak-sanity issues are warnings.
    """
    msgs: list[str] = []
    ok = True
    expected = expected_hours_in_year(year)

    present = set(df[key].unique().to_list())
    missing = set(zones) - present
    if missing:
        ok = False
        msgs.append(f"FAIL {key}s: missing {sorted(missing)}")

    for zone in sorted(zones):
        zdf = df.filter(pl.col(key) == zone).sort("timestamp")
        n = zdf.height
        if n == 0:
            continue

        if n != expected:
            ok = False
            msgs.append(f"FAIL {zone}: {n} hours, expected {expected} for {year}")

        nulls = zdf["load_mw"].null_count()
        if nulls:
            ok = False
            msgs.append(f"FAIL {zone}: {nulls} null load_mw")

        n_neg = zdf.filter(pl.col("load_mw") < 0).height
        if n_neg:
            ok = False
            msgs.append(f"FAIL {zone}: {n_neg} negative load_mw")

        n_unique = zdf["timestamp"].n_unique()
        if n_unique != n:
            ok = False
            msgs.append(f"FAIL {zone}: {n - n_unique} duplicate timestamps")

        diffs = zdf["timestamp"].diff().drop_nulls()
        n_gaps = diffs.filter(diffs > timedelta(hours=1)).len()
        if n_gaps:
            ok = False
            msgs.append(f"FAIL {zone}: {n_gaps} gap(s) > 1 hour")

        if "value_flag" in zdf.columns:
            n_flagged = int(zdf["value_flag"].sum())
            if n_flagged:
                msgs.append(
                    f"WARN {zone}: {n_flagged} hour(s) value_flag=True "
                    "(raw bad load-area value; interpolated at utility step)"
                )

        peak = as_float(zdf["load_mw"].max())
        sanity = PEAK_SANITY.get(zone) if key == "zone" else None
        if sanity is not None and not (sanity[0] <= peak <= sanity[1]):
            msgs.append(f"WARN {zone}: peak {peak:.0f} MW outside expected [{sanity[0]:.0f}, {sanity[1]:.0f}]")
        else:
            msgs.append(f"ok   {zone}: {n} hours, peak {peak:.0f} MW")

    return ok, msgs


def check_load_areas_sum_to_zones(zones_df: pl.DataFrame, areas_df: pl.DataFrame) -> tuple[bool, list[str]]:
    """Each zone's load areas sum to the zone ``load_mw`` and ``value_flag`` every hour.

    Both frames need ``timestamp``, ``zone``, ``load_mw``, ``value_flag``. Every
    zone-hour must have load areas, and every load-area hour a zone.
    """
    msgs: list[str] = []
    summed = areas_df.group_by("zone", "timestamp").agg(
        pl.col("load_mw").sum().alias("area_sum_mw"),
        pl.col("value_flag").any().alias("area_flag"),
        pl.col("load_area").n_unique().alias("n_areas"),
    )
    joined = zones_df.select("zone", "timestamp", "load_mw", "value_flag").join(
        summed, on=["zone", "timestamp"], how="full", coalesce=True
    )
    ok = True
    for (zone,), zdf in joined.group_by(["zone"], maintain_order=True):
        no_area = zdf.filter(pl.col("area_sum_mw").is_null()).height
        no_zone = zdf.filter(pl.col("load_mw").is_null()).height
        n_off = zdf.filter((pl.col("load_mw") - pl.col("area_sum_mw")).abs() > SUM_TOLERANCE_MW).height
        n_flag = zdf.filter(pl.col("value_flag") != pl.col("area_flag")).height
        if no_area or no_zone or n_off or n_flag:
            ok = False
            msgs.append(
                f"FAIL {zone}: {no_area} zone-hours without load areas, {no_zone} load-area hours "
                f"without the zone, {n_off} hours off by > {SUM_TOLERANCE_MW} MW, "
                f"{n_flag} value_flag mismatches"
            )
        else:
            n_areas = as_int(zdf["n_areas"].max())
            max_diff = as_float((zdf["load_mw"] - zdf["area_sum_mw"]).abs().max())
            msgs.append(
                f"ok   {zone}: {n_areas} load area(s) sum to zone, {zdf.height} hours, max |diff| {max_diff:.2e} MW"
            )
    return ok, msgs


def _check_schema(df: pl.DataFrame, expected_schema: Mapping[str, object], label: str) -> bool:
    errors: list[str] = []
    for col, expected_type in expected_schema.items():
        if col not in df.columns:
            errors.append(f"missing column {col}")
        elif df.schema[col] != expected_type:
            errors.append(f"{col}: expected {expected_type}, got {df.schema[col]}")
    if errors:
        for e in errors:
            print(f"  FAIL  Schema ({label})  {e}")
        return False
    print(f"  ok    Schema ({label})  " + ", ".join(expected_schema))
    return True


def _read_hive(root: Path, glob: str) -> tuple[pl.DataFrame, int] | None:
    parquet_files = list(root.glob(glob))
    if not parquet_files:
        print(f"No parquet partitions found under {root}", file=sys.stderr)
        return None
    df = pl.read_parquet(root / "**/*.parquet", hive_partitioning=True)
    # Hive partition columns come back as strings; cast year for grouping.
    return df.with_columns(pl.col("year").cast(pl.Int64)), len(parquet_files)


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate PJM zonal hourly demand parquet.")
    parser.add_argument(
        "--path-local-zones",
        type=Path,
        required=True,
        help="Local parquet root (zone=*/year=*/month=*/data.parquet).",
    )
    parser.add_argument(
        "--path-local-load-areas",
        type=Path,
        default=None,
        help="Optional load-area parquet root (load_area=*/year=*/month=*/data.parquet).",
    )
    args = parser.parse_args()
    root = args.path_local_zones.resolve()

    if not root.is_dir():
        print(f"Not a directory: {root}", file=sys.stderr)
        return 1

    read = _read_hive(root, "zone=*/year=*/month=*/data.parquet")
    if read is None:
        return 1
    df, n_partitions = read

    print("PJM Hourly Demand Validation Report")
    print("=" * 60)
    print(f"Source:     {root}")
    print(f"Partitions: {n_partitions}")
    print(f"Rows:       {df.height:,}")
    print("=" * 60)

    # Schema check (the year/month partition columns are ignored).
    if not _check_schema(df, EXPECTED_SCHEMA, "zones"):
        return 1

    overall_ok = True
    for (zone, year), zdf in df.group_by(["zone", "year"], maintain_order=True):
        ok, msgs = validate_zone_loads(zdf, [str(zone)], int(year))
        overall_ok = overall_ok and ok
        for m in msgs:
            print(f"  {m}  ({zone} {year})")

    if args.path_local_load_areas is not None:
        areas_root = args.path_local_load_areas.resolve()
        if not areas_root.is_dir():
            print(f"Not a directory: {areas_root}", file=sys.stderr)
            return 1
        read = _read_hive(areas_root, "load_area=*/year=*/month=*/data.parquet")
        if read is None:
            return 1
        areas_df, n_partitions = read
        print("=" * 60)
        print(f"Load areas: {areas_root}")
        print(f"Partitions: {n_partitions}")
        print(f"Rows:       {areas_df.height:,}")
        if not _check_schema(areas_df, EXPECTED_LOAD_AREA_SCHEMA, "load areas"):
            return 1

        n_zones_per_area = areas_df.group_by("load_area").agg(pl.col("zone").n_unique().alias("n"))
        multi = n_zones_per_area.filter(pl.col("n") > 1)
        if multi.height:
            overall_ok = False
            print(f"  FAIL load areas in more than one zone: {sorted(multi['load_area'].to_list())}")

        for (area, year), adf in areas_df.group_by(["load_area", "year"], maintain_order=True):
            ok, msgs = validate_zone_loads(adf, [str(area)], int(year), key="load_area")
            overall_ok = overall_ok and ok
            for m in msgs:
                print(f"  {m}  ({area} {year})")

        # Only compare years present in both roots.
        years = sorted(set(df["year"].unique().to_list()) & set(areas_df["year"].unique().to_list()))
        for year in years:
            ok, msgs = check_load_areas_sum_to_zones(
                df.filter(pl.col("year") == year),
                areas_df.filter(pl.col("year") == year),
            )
            overall_ok = overall_ok and ok
            for m in msgs:
                print(f"  {m}  (sum check {year})")

    print("=" * 60)
    print("Result: PASS" if overall_ok else "Result: FAIL")
    return 0 if overall_ok else 1


if __name__ == "__main__":
    sys.exit(main())
