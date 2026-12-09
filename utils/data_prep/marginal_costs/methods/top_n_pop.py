"""Allocate an annual $/kW-yr by top-N load shares averaged over several years.

The top-N load-share rule (:mod:`top_n_load_share`) applied to a history of
years, combined on month x day-type x hour cells so that different years'
calendars never have to line up date by date.

1. For each history year, take the ``n_hours`` highest-load hours and weight
   each by its load over the sum of load in those hours. Each year's weights
   sum to 1.
2. Label every hour by month, hour beginning, and day type with
   :func:`pop_kde.label_hour_types`. Weekend-and-holiday days are Saturday,
   Sunday and the US federal holidays.
3. Sum the weights in each month x day-type x hour cell for each year, then
   average over years with equal weight. The result is a probability of peak
   over the 576 cells that sums to 1; cells no year's top hours fell in are 0.
4. ``$/kWh = ($/kW-yr) * PoP / num_days`` with ``num_days`` from the target
   calendar, expanded onto the 8760 with the weekday / weekend-and-holiday
   lookup (:func:`pop_kde.allocate_annual_cost_by_pop`). A flat 1 kW load
   pays the annual cost exactly.

Each year counts equally whatever its load level, so one hot year shifts
cost toward its cells by at most one ``1 / len(years)`` share.

The load is naive local standard time, one row per hour, ``timestamp`` and
``load_mw``, each year on its own dates. This module does not know the state,
the utility, the ISO, where the file came from, or the manifest.
See context/methods/marginal_costs/top_n_pop_allocation.md.

Usage:
    uv run python utils/data_prep/marginal_costs/methods/top_n_pop.py \\
        --path-load history.parquet \\
        --annual-cost-kw-year 57.74 \\
        --n-hours 150 \\
        --year 2025 \\
        --path-output allocated.parquet
"""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

from utils.data_prep.marginal_costs.methods.pop_kde import (
    DAY_TYPES,
    MIN_HOURS_PER_YEAR,
    allocate_annual_cost_by_pop,
    label_hour_types,
)
from utils.data_prep.marginal_costs.methods.top_n_load_share import top_n_load_share

_LOAD_COLUMNS = ("timestamp", "load_mw")


def _check_load(load: pl.DataFrame) -> pl.DataFrame:
    missing = set(_LOAD_COLUMNS) - set(load.columns)
    if missing:
        raise ValueError(f"Load is missing columns: {sorted(missing)}")
    dtype = load.schema["timestamp"]
    if not isinstance(dtype, pl.Datetime):
        raise ValueError(f"timestamp must be a Datetime, got {dtype}")
    if dtype.time_zone is not None:
        raise ValueError(
            f"timestamp is tz-aware ({dtype.time_zone}); convert to naive local standard time first, "
            "so month, day type and hour are read on the clock the costs are placed on"
        )
    frame = load.select("timestamp", "load_mw")
    if frame.select(pl.col("timestamp").is_duplicated().any()).item():
        raise ValueError("Load has duplicate timestamps")
    return frame


def probability_of_peak_top_n(load: pl.DataFrame, n_hours: int) -> pl.DataFrame:
    """Top-N load shares per year, averaged over years on month x day-type x hour cells.

    Args:
        load: ``timestamp`` (naive local standard time) and ``load_mw``, one row
            per hour, one or more complete years.
        n_hours: Top hours taken from each year.

    Returns:
        576 rows: ``month``, ``daytype``, ``hour``, ``probability_of_peak``
        (sums to 1), sorted by month, daytype and hour.

    Raises:
        ValueError: A column is missing, timestamps are tz-aware or duplicated,
            or a year has fewer than ``MIN_HOURS_PER_YEAR`` hours.
    """
    frame = _check_load(load).with_columns(pl.col("timestamp").dt.year().alias("_year"))
    counts = frame.group_by("_year").len().sort("_year")
    short = counts.filter(pl.col("len") < MIN_HOURS_PER_YEAR)
    if short.height:
        raise ValueError(
            f"Each history year needs at least {MIN_HOURS_PER_YEAR} hours; short years: {dict(short.iter_rows())}"
        )
    years = counts["_year"].to_list()

    shares = []
    for year in years:
        year_load = frame.filter(pl.col("_year") == year).select(_LOAD_COLUMNS)
        weights = top_n_load_share(year_load, 1.0, n_hours, output_column="share")
        shares.append(weights.filter(pl.col("share") > 0).with_columns(pl.lit(year).alias("_year")))
    labelled = label_hour_types(pl.concat(shares))

    by_cell = (
        labelled.group_by("month", "daytype", "hour")
        .agg((pl.col("share").sum() / len(years)).alias("probability_of_peak"))
    )
    grid = (
        pl.DataFrame({"month": list(range(1, 13))})
        .join(pl.DataFrame({"daytype": list(DAY_TYPES)}), how="cross")
        .join(pl.DataFrame({"hour": list(range(24))}), how="cross")
        .with_columns(pl.col("month").cast(pl.Int8), pl.col("hour").cast(pl.Int8))
    )
    by_cell = by_cell.with_columns(pl.col("month").cast(pl.Int8), pl.col("hour").cast(pl.Int8))
    return (
        grid.join(by_cell, on=["month", "daytype", "hour"], how="left")
        .with_columns(pl.col("probability_of_peak").fill_null(0.0))
        .sort("month", "daytype", "hour")
    )


def top_n_pop(
    load: pl.DataFrame,
    annual_cost_kw_year: float,
    n_hours: int,
    year: int,
    *,
    calendar_year: int | None = None,
    output_column: str = "mc_total_per_kwh",
) -> pl.DataFrame:
    """Hourly 8760 of ``output_column`` from multi-year top-N load shares.

    Args:
        load: ``timestamp`` (naive local standard time) and ``load_mw`` for every
            history year, each year on its own dates.
        annual_cost_kw_year: The ``$/kW-yr`` the 8760 must sum to.
        n_hours: Top hours taken from each history year.
        year: Year stamped on the output timestamps.
        calendar_year: Calendar whose weekdays and holidays place the cells
            (default ``year``).
        output_column: Name of the cost column.

    Returns:
        ``timestamp`` (naive, hour beginning, 8,760 rows) and ``output_column``,
        summing to ``annual_cost_kw_year``.
    """
    if output_column in _LOAD_COLUMNS:
        raise ValueError(f"output_column {output_column!r} collides with a load column")
    cells = probability_of_peak_top_n(load, n_hours)
    return allocate_annual_cost_by_pop(
        cells,
        annual_cost_kw_year,
        year,
        calendar_year=calendar_year,
        value_col=output_column,
    )


def main(argv: list[str] | None = None) -> None:
    """Read one multi-year load parquet, allocate, and write the hourly cost parquet."""
    parser = argparse.ArgumentParser(
        description=(
            "Allocate an annual $/kW-yr by top-N load shares averaged over several years "
            "on month x day-type x hour cells."
        )
    )
    parser.add_argument(
        "--path-load",
        type=Path,
        required=True,
        help="Parquet with timestamp (naive local standard time) and load_mw for every history year.",
    )
    parser.add_argument(
        "--annual-cost-kw-year",
        type=float,
        required=True,
        help="Annual cost to recover, in $/kW-yr. The output cost column sums to this.",
    )
    parser.add_argument("--n-hours", type=int, required=True, help="Top hours taken from each history year.")
    parser.add_argument("--year", type=int, required=True, help="Year stamped on the output timestamps.")
    parser.add_argument(
        "--calendar-year",
        type=int,
        default=None,
        help="Calendar for weekdays and holidays (default: --year).",
    )
    parser.add_argument(
        "--output-column",
        type=str,
        default="mc_total_per_kwh",
        help="Cost column name (default: mc_total_per_kwh). PJM bulk tx uses bulk_tx_cost_enduse.",
    )
    parser.add_argument(
        "--path-output",
        type=Path,
        required=True,
        help="Parquet to write. Columns: timestamp and the cost column.",
    )
    args = parser.parse_args(argv)

    allocated = top_n_pop(
        pl.read_parquet(args.path_load),
        args.annual_cost_kw_year,
        args.n_hours,
        args.year,
        calendar_year=args.calendar_year,
        output_column=args.output_column,
    )
    args.path_output.parent.mkdir(parents=True, exist_ok=True)
    allocated.write_parquet(args.path_output)
    total = float(allocated[args.output_column].sum())
    nonzero = allocated.filter(pl.col(args.output_column) > 0).height
    print(f"Wrote {allocated.height} rows to {args.path_output}")
    print(f"Non-zero hours: {nonzero}")
    print(f"Sum of {args.output_column}: {total:.6f}")


if __name__ == "__main__":
    main()
