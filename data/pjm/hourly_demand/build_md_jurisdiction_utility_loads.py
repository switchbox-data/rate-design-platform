"""Build Maryland-only utility loads for Maryland distribution marginal costs.

PJM's ``PEPCO`` load area covers Pepco's District of Columbia and Maryland
systems together; PJM publishes no split. This script removes the DC part:

    Pepco MD load (MW) = PJM PEPCO load area − loss factor × Pepco DC retail sales

- PJM ``PEPCO`` load area: ``utilities_by_load_area/utility=pepco`` (SMECO
  already excluded), metered at the transmission level, so it includes line
  losses and unaccounted-for energy.
- Pepco DC: the PHI supplier portal's "Sales Without UFE" for ``PEPCO DC``,
  summed over service types (``s3://data.sb/phi/sales_without_ufe/``). It is
  retail, meter-level energy and matches EIA-861 DC sales within ~2%.
- Loss factor (default 1.06): lifts DC meter-level sales to the transmission
  level, so the subtraction removes DC's losses too. Pepco's tariff loss
  factors are 1.061 (energy) and 1.069 (demand).

The portal omits the repeated EST 01:00 hour on the fall-back day, so that one
DC hour is filled by linear interpolation and flagged ``interpolated``. More
than one missing DC hour in a year raises, as does a nonpositive result.

Utilities with no DC portion (``bge``: PJM's ``BC`` load area lies wholly in
Maryland) are copied unchanged, so one directory serves every Maryland utility
in ``allocation.yaml``'s ``dist_and_sub_tx`` block.

Output: ``utility={slug}/year=YYYY/month=MM/data.parquet`` with ``timestamp``,
``load_mw``, ``interpolated``, the same layout as ``utilities_by_load_area``.
Why and how this series is used: context/methods/marginal_costs/
md_pepco_dist_mc_methodology.md §5.2.
"""

from __future__ import annotations

import argparse
import sys
from typing import Any

import polars as pl

from data.pjm.hourly_demand.aggregate_pjm_utility_loads import write_utility_loads_local
from data.pjm.hourly_demand.validate_pjm_demand_parquet import expected_hours_in_year
from utils.file_io import get_aws_storage_options

# Utility -> PHI "Sales Without UFE" jurisdiction to subtract from its PJM series.
JURISDICTION_TO_SUBTRACT = {"pepco": "pepco_dc"}
DEFAULT_LOSS_FACTOR = 1.06
DEFAULT_UTILITIES = ("bge", "pepco")


def _scan_kwargs(path: str) -> dict[str, Any]:
    kwargs: dict[str, Any] = {"hive_partitioning": True}
    if path.startswith("s3://"):
        kwargs["storage_options"] = get_aws_storage_options()
    return kwargs


def load_pjm_utility_year(path_base: str, utility: str, year: int) -> pl.DataFrame:
    """PJM utility load for one Eastern calendar year: ``timestamp``, ``load_mw``, ``interpolated``."""
    base = path_base.rstrip("/") + "/"
    df = (
        pl.scan_parquet(base, **_scan_kwargs(base))
        .filter(pl.col("utility") == utility, pl.col("year") == year)
        .select("timestamp", "load_mw", "interpolated")
        .collect()
    )
    if not isinstance(df, pl.DataFrame) or df.is_empty():
        raise FileNotFoundError(f"No PJM load for utility={utility}, year={year} under {base}")
    return df.sort("timestamp")


def load_phi_total_mw(path_base: str, jurisdiction: str, year: int) -> pl.DataFrame:
    """PHI sales summed over service types, in MW: ``timestamp``, ``sales_mw``."""
    base = path_base.rstrip("/") + "/"
    df = (
        pl.scan_parquet(base, **_scan_kwargs(base))
        .filter(pl.col("jurisdiction") == jurisdiction, pl.col("year") == year)
        .group_by("timestamp")
        .agg((pl.col("load_kwh").sum() / 1000).alias("sales_mw"))
        .collect()
    )
    if not isinstance(df, pl.DataFrame) or df.is_empty():
        raise FileNotFoundError(f"No PHI sales for jurisdiction={jurisdiction}, year={year} under {base}")
    return df.sort("timestamp")


def subtract_jurisdiction(pjm: pl.DataFrame, sales: pl.DataFrame, loss_factor: float) -> pl.DataFrame:
    """PJM load minus ``loss_factor`` × retail sales, hour by hour, on PJM's timestamps.

    At most one sales hour may be missing (the fall-back hour the portal omits);
    it is filled by linear interpolation and flagged in ``interpolated``.
    """
    joined = pjm.join(sales, on="timestamp", how="left").sort("timestamp")
    missing = joined.filter(pl.col("sales_mw").is_null())
    if len(missing) > 1:
        raise ValueError(
            f"{len(missing)} PJM hours have no retail sales (at most 1, the fall-back hour, is allowed); "
            f"first: {missing['timestamp'].head(3).to_list()}"
        )
    out = joined.with_columns(
        pl.col("sales_mw").interpolate().alias("sales_mw"),
        (pl.col("interpolated") | pl.col("sales_mw").is_null()).alias("interpolated"),
    ).with_columns((pl.col("load_mw") - loss_factor * pl.col("sales_mw")).alias("load_mw"))
    if out["sales_mw"].null_count():
        raise ValueError("A missing retail-sales hour is at the edge of the year and cannot be interpolated")
    nonpositive = out.filter(pl.col("load_mw") <= 0)
    if not nonpositive.is_empty():
        raise ValueError(f"{len(nonpositive)} hours with nonpositive load after subtraction")
    return out.select("timestamp", "load_mw", "interpolated")


def build_utility_year(
    utility: str, year: int, path_pjm_utilities: str, path_phi_sales: str, loss_factor: float
) -> pl.DataFrame:
    """One utility-year of Maryland-only load, with a ``utility`` column for the writer."""
    pjm = load_pjm_utility_year(path_pjm_utilities, utility, year)
    expected = expected_hours_in_year(year)
    if len(pjm) != expected:
        raise ValueError(f"PJM {utility} {year} has {len(pjm)} hours, expected {expected}")
    jurisdiction = JURISDICTION_TO_SUBTRACT.get(utility)
    if jurisdiction is None:
        out = pjm
        print(f"  {utility} {year}: copied PJM series ({len(out)} hours, peak {out['load_mw'].max():,.0f} MW)")
    else:
        sales = load_phi_total_mw(path_phi_sales, jurisdiction, year)
        out = subtract_jurisdiction(pjm, sales, loss_factor)
        share = float(out["load_mw"].sum()) / float(pjm["load_mw"].sum())
        print(
            f"  {utility} {year}: PJM − {loss_factor} × {jurisdiction}; peak {out['load_mw'].max():,.0f} MW "
            f"(PJM peak {pjm['load_mw'].max():,.0f}); energy share of PJM {share:.1%}; "
            f"{int(out['interpolated'].sum())} interpolated hours"
        )
    return out.with_columns(pl.lit(utility).alias("utility"))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--years", type=int, nargs="+", required=True)
    parser.add_argument("--utilities", default=",".join(DEFAULT_UTILITIES), help="Comma-separated utility slugs.")
    parser.add_argument("--path-pjm-utilities", required=True, help="utilities_by_load_area root (S3 or local).")
    parser.add_argument("--path-phi-sales", required=True, help="PHI sales_without_ufe root (S3 or local).")
    parser.add_argument("--path-local-utilities-by-jurisdiction", required=True)
    parser.add_argument("--loss-factor", type=float, default=DEFAULT_LOSS_FACTOR)
    args = parser.parse_args()

    if "{{" in args.path_local_utilities_by_jurisdiction or "}}" in args.path_local_utilities_by_jurisdiction:
        sys.exit(f"Unrendered Just variable: {args.path_local_utilities_by_jurisdiction}")
    utilities = [u.strip() for u in args.utilities.split(",") if u.strip()]
    for year in args.years:
        print(f"Year {year}")
        for utility in utilities:
            df = build_utility_year(utility, year, args.path_pjm_utilities, args.path_phi_sales, args.loss_factor)
            write_utility_loads_local(df, args.path_local_utilities_by_jurisdiction, utility)


if __name__ == "__main__":
    main()
