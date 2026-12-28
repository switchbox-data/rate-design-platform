"""Keep the derived columns of an adjusted ResStock load curve consistent with its loads.

ResStock publishes three columns that are calculated from other columns, with the
same formulas in its hourly and annual files (PV is negative, and electricity.total
excludes it):

- ``electricity.net     = electricity.total + electricity.pv``
- ``site_energy.total   = electricity.total + natural_gas.total + fuel_oil.total + propane.total``
- ``site_energy.net     = site_energy.total + electricity.pv``

A step that changes a fuel total must call :func:`recompute_net_and_site_energy`
before it writes, or these columns keep their old values.

The hourly ``out.total.lrmer_*.co2e_kg`` columns are NREL's emissions for the
original loads. Nothing recalculates them, so an adjusted release drops them:
see :func:`drop_emissions_hourly_dir`.

Command line, for a release that is already on disk (from the project root)::

    # Report buildings whose derived columns don't match their fuel totals.
    uv run python -m data.resstock.load_curve.derived_columns check \\
        --path-release /ebs/data/nrel/resstock/res_2024_amy2018_2_sb \\
        --state NJ --upgrade-ids "00 01 02"

    # Recompute them, and drop the emissions columns, in the hourly, monthly and
    # annual files. Every other column is left exactly as it was.
    uv run python -m data.resstock.load_curve.derived_columns repair ...
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import overload

import polars as pl

from data.resstock.manifest import MANIFEST_FILENAME, finish_run, new_run_record, record_step, upsert_run

FUELS = ("electricity", "natural_gas", "fuel_oil", "propane")
CONSUMPTION_SUFFIX = ".energy_consumption"
INTENSITY_SUFFIX = ".energy_consumption_intensity"
ANNUAL_SUFFIX = ".energy_consumption.kwh"
HOURLY_SUFFIXES = (CONSUMPTION_SUFFIX, INTENSITY_SUFFIX)
ANNUAL_SUFFIXES = (ANNUAL_SUFFIX,)

EMISSIONS_PREFIX = "out.total.lrmer_"

# File types with one parquet per building, which share the hourly column names.
PER_BUILDING_FILE_TYPES = ("load_curve_hourly", "load_curve_monthly")
ANNUAL_FILE_TYPE = "load_curve_annual"

# Largest annual gap, in kWh per building, that counts as floating-point noise.
TOLERANCE_KWH = 1.0


def _input_cols(suffix: str) -> list[str]:
    return [f"out.{fuel}.total{suffix}" for fuel in FUELS] + [f"out.electricity.pv{suffix}"]


def derived_cols(suffix: str) -> list[str]:
    """The three derived columns for one column suffix."""
    return [f"out.{name}{suffix}" for name in ("electricity.net", "site_energy.total", "site_energy.net")]


def _derived_exprs(suffix: str) -> list[pl.Expr]:
    """Expressions for the three derived columns, from fuel totals and PV only."""
    electricity = pl.col(f"out.electricity.total{suffix}")
    pv = pl.col(f"out.electricity.pv{suffix}")
    site_total = electricity
    for fuel in FUELS[1:]:
        site_total = site_total + pl.col(f"out.{fuel}.total{suffix}")
    net, site, site_net = derived_cols(suffix)
    return [
        (electricity + pv).alias(net),
        site_total.alias(site),
        (site_total + pv).alias(site_net),
    ]


@overload
def recompute_net_and_site_energy(df: pl.DataFrame, suffixes: Iterable[str] = ...) -> pl.DataFrame: ...
@overload
def recompute_net_and_site_energy(df: pl.LazyFrame, suffixes: Iterable[str] = ...) -> pl.LazyFrame: ...
def recompute_net_and_site_energy(
    df: pl.DataFrame | pl.LazyFrame, suffixes: Iterable[str] = HOURLY_SUFFIXES
) -> pl.DataFrame | pl.LazyFrame:
    """Recalculate electricity.net, site_energy.total and site_energy.net.

    Calculates them from scratch from the fuel totals and PV, so it doesn't matter
    what the columns held before. Fuel totals, PV and end uses are not touched.
    Raises if a column it reads or writes is missing, because skipping one would
    leave stale values behind.
    """
    schema = set(df.collect_schema().names())
    exprs: list[pl.Expr] = []
    for suffix in suffixes:
        missing = [c for c in _input_cols(suffix) + derived_cols(suffix) if c not in schema]
        if missing:
            raise ValueError(f"Cannot recompute net and site energy; load curve is missing {missing}.")
        exprs.extend(_derived_exprs(suffix))
    return df.with_columns(exprs)


def is_emissions_column(name: str) -> bool:
    """True for NREL's hourly emissions columns (``out.total.lrmer_*.co2e_kg``)."""
    return name.startswith(EMISSIONS_PREFIX)


def _write_in_place(df: pl.DataFrame, path: Path) -> None:
    """Replace *path* in one step, so an interrupted run can't leave a cut-off file."""
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        df.write_parquet(str(tmp))
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _map_files[T](fn: Callable[[Path], T], load_curve_hourly_dir: Path, max_workers: int) -> list[T]:
    paths = sorted(load_curve_hourly_dir.glob("*.parquet"))
    if not paths:
        raise FileNotFoundError(f"No hourly parquet files in {load_curve_hourly_dir}.")
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        return list(executor.map(fn, paths))


def drop_emissions_hourly_dir(load_curve_hourly_dir: Path, max_workers: int = 128) -> int:
    """Drop the emissions columns from every hourly parquet in the directory.

    Covers buildings no step adjusted too: files with different columns can't be
    read in one scan. Files without the columns are left alone. Returns the number
    of files rewritten.
    """

    def _drop_one(path: Path) -> bool:
        emissions = [c for c in pl.read_parquet_schema(str(path)) if is_emissions_column(c)]
        if emissions:
            _write_in_place(pl.read_parquet(str(path)).drop(emissions), path)
        return bool(emissions)

    return sum(_map_files(_drop_one, load_curve_hourly_dir, max_workers))


def _repair_file(path: Path, suffixes: tuple[str, ...]) -> bool:
    """Recompute the derived columns and drop emissions in one parquet. True if it was rewritten.

    Reads the new file back before it replaces the old one, and raises if any
    other column differs from the original, so a repair can't change a load.
    """
    before = pl.read_parquet(str(path), hive_partitioning=False)
    after = recompute_net_and_site_energy(before, suffixes)
    after = after.drop([c for c in after.columns if is_emissions_column(c)])
    if after.equals(before):
        return False
    derived = {c for suffix in suffixes for c in derived_cols(suffix)}
    kept = [c for c in after.columns if c not in derived]
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        after.write_parquet(str(tmp))
        written = pl.read_parquet(str(tmp), hive_partitioning=False)
        if not (written.equals(after) and written.select(kept).equals(before.select(kept))):
            raise RuntimeError(f"{path}: a column other than the derived ones would change. File left as it was.")
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    return True


def repair_load_curve_dir(load_curve_dir: Path, max_workers: int = 128) -> int:
    """Recompute the derived columns and drop emissions in every hourly or monthly parquet.

    For releases built before the load-adjustment steps did this themselves.
    Returns the number of files rewritten.
    """
    return sum(_map_files(lambda path: _repair_file(path, HOURLY_SUFFIXES), load_curve_dir, max_workers))


def repair_annual_dir(load_curve_annual_dir: Path) -> int:
    """Recompute the derived columns in a state and upgrade's annual file. Returns the number rewritten."""
    return sum(_map_files(lambda path: _repair_file(path, ANNUAL_SUFFIXES), load_curve_annual_dir, 1))


def _gap_exprs(suffix: str) -> list[pl.Expr]:
    """Absolute difference between each stored derived column and its formula."""
    return [
        (pl.col(col) - expr).abs().alias(col)
        for col, expr in zip(derived_cols(suffix), _derived_exprs(suffix), strict=True)
    ]


def check_load_curve_dir(load_curve_dir: Path, max_workers: int = 128) -> pl.DataFrame:
    """One row per building: kWh gap of each derived column over the year, and emissions columns left.

    For a directory of hourly or monthly files. A gap is the sum over rows of the
    absolute difference between the stored column and its formula, so rows that
    are off in opposite directions still count.
    """
    derived = derived_cols(CONSUMPTION_SUFFIX)
    columns = list(dict.fromkeys(_input_cols(CONSUMPTION_SUFFIX) + derived))

    def _check_one(path: Path) -> pl.DataFrame:
        n_emissions = sum(is_emissions_column(c) for c in pl.read_parquet_schema(str(path)))
        df = pl.read_parquet(str(path), columns=columns, hive_partitioning=False)
        return df.select(
            pl.lit(path.name).alias("building"),
            *(gap.sum() for gap in _gap_exprs(CONSUMPTION_SUFFIX)),
            pl.lit(n_emissions).alias("emissions_columns"),
        )

    return pl.concat(_map_files(_check_one, load_curve_dir, max_workers))


def check_annual_dir(load_curve_annual_dir: Path) -> pl.DataFrame:
    """The same report as :func:`check_load_curve_dir`, for an annual file with one row per building."""
    derived = derived_cols(ANNUAL_SUFFIX)
    columns = list(dict.fromkeys(["bldg_id", *_input_cols(ANNUAL_SUFFIX), *derived]))

    def _check_one(path: Path) -> pl.DataFrame:
        n_emissions = sum(is_emissions_column(c) for c in pl.read_parquet_schema(str(path)))
        df = pl.read_parquet(str(path), columns=columns, hive_partitioning=False)
        return df.select(
            pl.col("bldg_id").cast(pl.String).alias("building"),
            *_gap_exprs(ANNUAL_SUFFIX),
            pl.lit(n_emissions).alias("emissions_columns"),
        ).rename(dict(zip(derived, derived_cols(CONSUMPTION_SUFFIX), strict=True)))

    return pl.concat(_map_files(_check_one, load_curve_annual_dir, 1))


def _record_repair(path_release: Path, state: str, files_rewritten: dict[str, dict[str, int]]) -> None:
    """Add the repair to the release's manifest, when the release has one."""
    if not (path_release / MANIFEST_FILENAME).exists():
        return
    run = new_run_record(
        release=path_release.name.split("_sb")[0],
        release_sb=path_release.name,
        states=[state],
        upgrade_ids=list(files_rewritten),
        file_types=sorted({file_type for by_type in files_rewritten.values() for file_type in by_type}),
        flags={},
    )
    record_step(run, "repair_derived_columns", files_rewritten=files_rewritten)
    finish_run(run)
    upsert_run(path_release, run)


def main() -> int:
    parser = argparse.ArgumentParser(description="Check or repair the derived columns of an adjusted ResStock release.")
    parser.add_argument("action", choices=("check", "repair"))
    parser.add_argument("--path-release", required=True, help="Local release root, e.g. .../res_2024_amy2018_2_sb")
    parser.add_argument("--state", required=True, help="Two-letter state code, e.g. NY")
    parser.add_argument("--upgrade-ids", required=True, help='Space-separated upgrade IDs, e.g. "00 02"')
    parser.add_argument("--workers", type=int, default=64)
    args = parser.parse_args()

    path_release = Path(args.path_release)
    derived = derived_cols(CONSUMPTION_SUFFIX)
    n_bad_total = 0
    files_rewritten: dict[str, dict[str, int]] = {}
    for upgrade in (u.zfill(2) for u in args.upgrade_ids.split()):
        partition = Path(f"state={args.state}") / f"upgrade={upgrade}"
        file_types = [
            file_type
            for file_type in (*PER_BUILDING_FILE_TYPES, ANNUAL_FILE_TYPE)
            if (path_release / file_type / partition).is_dir()
        ]
        if not file_types:
            raise FileNotFoundError(f"No load curves for {partition} under {path_release}.")
        for file_type in file_types:
            load_curve_dir = path_release / file_type / partition
            loc = f"state={args.state} upgrade={upgrade} {file_type}"
            annual = file_type == ANNUAL_FILE_TYPE
            if args.action == "repair":
                n = repair_annual_dir(load_curve_dir) if annual else repair_load_curve_dir(load_curve_dir, args.workers)
                files_rewritten.setdefault(upgrade, {})[file_type] = n
                print(f"{loc}: {n:,} files rewritten", flush=True)
            gaps = check_annual_dir(load_curve_dir) if annual else check_load_curve_dir(load_curve_dir, args.workers)
            counts = gaps.select((pl.col(derived) > TOLERANCE_KWH).sum()).row(0, named=True)
            n_emissions = gaps.filter(pl.col("emissions_columns") > 0).height
            n_bad_total += gaps.filter(
                pl.any_horizontal(pl.col(derived) > TOLERANCE_KWH) | (pl.col("emissions_columns") > 0)
            ).height
            print(
                f"{loc}: {gaps.height:,} buildings; off by more than {TOLERANCE_KWH:g} kWh/yr: "
                + ", ".join(
                    f"{col.removesuffix(CONSUMPTION_SUFFIX).removeprefix('out.')} {n:,}" for col, n in counts.items()
                )
                + f"; with emissions columns: {n_emissions:,}",
                flush=True,
            )
    if files_rewritten:
        _record_repair(path_release, args.state, files_rewritten)
    return 1 if n_bad_total else 0


if __name__ == "__main__":
    sys.exit(main())
