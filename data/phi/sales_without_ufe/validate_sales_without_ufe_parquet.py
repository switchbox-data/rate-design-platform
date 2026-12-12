"""Validate local PHI "Sales Without UFE" parquet before upload.

Checks each ``jurisdiction=<slug>/year=YYYY/data.parquet`` partition for:

- the expected columns and types, and no nulls;
- service types ``LARGE``, ``RESIDENTIAL`` and ``SMALL``, each with the same timestamps;
- no duplicate timestamps per service type;
- every date between the partition's first and last date present;
- 24 hours per day, except 23 on the spring-forward day. The fall-back day also
  has 24 because the portal omits the repeated 01:00 hour (see the converter);
- negative loads are reported but allowed: the loads are net of customer
  generation, and SMALL goes negative on sunny spring middays (net metering).

Reads local files only. Exits non-zero on any failure.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

EXPECTED_SCHEMA = {
    "timestamp": pl.Datetime("us", "America/New_York"),
    "date": pl.Date,
    "hour_ending": pl.Int8,
    "service_type": pl.String,
    "load_kwh": pl.Float64,
}
SERVICE_TYPES = {"LARGE", "RESIDENTIAL", "SMALL"}
_ET = ZoneInfo("America/New_York")


def hours_in_day(day: date) -> int:
    """Hours the portal reports for one day: 23 on spring forward, otherwise 24."""
    start = datetime(day.year, day.month, day.day, tzinfo=_ET)
    nxt = day + timedelta(days=1)
    end = datetime(nxt.year, nxt.month, nxt.day, tzinfo=_ET)
    # Subtract in UTC: aware datetimes in the same zone subtract by wall clock.
    hours = round((end.astimezone(UTC) - start.astimezone(UTC)).total_seconds() / 3600)
    return min(hours, 24)


def validate_partition(df: pl.DataFrame, label: str) -> list[str]:
    """Return a list of problems with one partition (empty when it passes)."""
    problems: list[str] = []
    schema = dict(df.schema)
    if schema != EXPECTED_SCHEMA:
        return [f"{label}: schema {schema} != {EXPECTED_SCHEMA}"]
    nulls = {c: n for c, n in zip(df.columns, df.null_count().row(0), strict=True) if n}
    if nulls:
        problems.append(f"{label}: null values {nulls}")
    types = set(df["service_type"].unique().to_list())
    if types != SERVICE_TYPES:
        problems.append(f"{label}: service types {sorted(types)} != {sorted(SERVICE_TYPES)}")
    dupes = df.group_by("service_type", "timestamp").len().filter(pl.col("len") > 1)
    if not dupes.is_empty():
        problems.append(f"{label}: {len(dupes)} duplicate service_type/timestamp rows")
    negatives = df.filter(pl.col("load_kwh") < 0)
    if not negatives.is_empty():
        by_type = dict(negatives.group_by("service_type").len().iter_rows())
        print(
            f"  note {label}: {len(negatives)} negative (net-export) hours {by_type}, min {negatives['load_kwh'].min():,.0f} kWh"
        )

    first, last = df["date"].min(), df["date"].max()
    if not isinstance(first, date) or not isinstance(last, date):
        return [*problems, f"{label}: no dates"]
    expected_days = pl.date_range(first, last, "1d", eager=True)
    counts = df.group_by("service_type", "date").len()
    for service_type in sorted(types & SERVICE_TYPES):
        got = counts.filter(pl.col("service_type") == service_type)
        missing_days = set(expected_days.to_list()) - set(got["date"].to_list())
        if missing_days:
            problems.append(f"{label} {service_type}: {len(missing_days)} missing days, first {min(missing_days)}")
        wrong = [(d, n) for d, n in got.select("date", "len").iter_rows() if n != hours_in_day(d)]
        if wrong:
            problems.append(f"{label} {service_type}: {len(wrong)} days with unexpected hour counts, first {wrong[0]}")
    stamps = {
        st: set(df.filter(pl.col("service_type") == st)["timestamp"].to_list()) for st in sorted(types & SERVICE_TYPES)
    }
    reference = next(iter(stamps.values()), set())
    if any(s != reference for s in stamps.values()):
        problems.append(f"{label}: service types do not share the same timestamps")
    return problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--path-local-parquet", type=Path, required=True)
    args = parser.parse_args()

    partitions = sorted(args.path_local_parquet.glob("jurisdiction=*/year=*/data.parquet"))
    if not partitions:
        sys.exit(f"No partitions under {args.path_local_parquet}; run convert first")
    problems: list[str] = []
    for path in partitions:
        label = f"{path.parent.parent.name}/{path.parent.name}"
        df = pl.read_parquet(path)
        found = validate_partition(df, label)
        problems.extend(found)
        status = "FAIL" if found else "ok"
        print(f"  {label}: {len(df):,} rows, {df['date'].min()} to {df['date'].max()} [{status}]")
    if problems:
        sys.exit("Validation failed:\n  " + "\n  ".join(problems))
    print(f"All {len(partitions)} partitions passed.")


if __name__ == "__main__":
    main()
