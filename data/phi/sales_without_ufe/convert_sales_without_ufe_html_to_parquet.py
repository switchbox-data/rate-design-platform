"""Convert PHI "Sales Without UFE" HTML tables to hourly Hive parquet.

Input: ``<jurisdiction_slug>_<year>.html`` files written by
``fetch_sales_without_ufe_html.py``. Each holds one table with columns
``Date, JURISDICTION, SERVICE TYPE, HOUR_1 … HOUR_24`` and one row per day and
service type. Values are kWh in each hour, so they equal average kW.

Output: ``jurisdiction=<slug>/year=YYYY/data.parquet`` with columns

- ``timestamp``: start of the hour, tz-aware ``America/New_York`` (the same
  convention as the PJM hourly demand pipeline);
- ``date``: the portal's date;
- ``hour_ending``: the portal's hour number, 1–24;
- ``service_type``: ``LARGE``, ``RESIDENTIAL`` or ``SMALL``;
- ``load_kwh``: as published.

Time convention, checked against PJM metered load: ``HOUR_n`` is the hour
ending at n:00 Eastern Prevailing Time, so its start is (n − 1):00.

Daylight saving:

- Spring forward: ``HOUR_3`` (02:00–03:00) does not exist. The portal prints 0;
  that row is dropped. A nonzero value there raises.
- Fall back: the day has 25 hours but the portal prints 24 columns, with no
  doubled value. ``HOUR_2`` is taken as the first (EDT) 01:00–02:00 hour, so the
  repeated EST 01:00 hour is absent from the output. Consumers that need a full
  year should fill that one hour.
"""

from __future__ import annotations

import argparse
import re
import sys
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path

import polars as pl

TIMEZONE = "America/New_York"
FILENAME_PATTERN = re.compile(r"^(?P<slug>[a-z_]+)_(?P<year>\d{4})\.html$")
HOUR_COLUMNS = [f"HOUR_{h}" for h in range(1, 25)]
REQUIRED_COLUMNS = ["Date", "JURISDICTION", "SERVICE TYPE", *HOUR_COLUMNS]
OUTPUT_SCHEMA = pl.Schema(
    {
        "timestamp": pl.Datetime("us", TIMEZONE),
        "date": pl.Date,
        "hour_ending": pl.Int8,
        "service_type": pl.String,
        "load_kwh": pl.Float64,
    }
)


class _TableParser(HTMLParser):
    """Collect the text of every cell in every row of one table, by element id."""

    def __init__(self, table_id: str) -> None:
        super().__init__()
        self.table_id = table_id
        self.in_table = False
        self.depth = 0
        self.rows: list[list[str]] = []
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table":
            if self.in_table:
                self.depth += 1
            elif dict(attrs).get("id") == self.table_id:
                self.in_table = True
        elif self.in_table and tag == "tr":
            self.rows.append([])
        elif self.in_table and tag in ("td", "th"):
            self._cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "table" and self.in_table:
            if self.depth:
                self.depth -= 1
            else:
                self.in_table = False
        elif tag in ("td", "th") and self._cell is not None:
            self.rows[-1].append(" ".join("".join(self._cell).split()))
            self._cell = None

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)


def parse_sales_html(html: str, table_id: str = "cph_MainContent_gridUFEdata") -> pl.DataFrame:
    """Return the portal table as a wide frame of strings, one row per day and service type."""
    parser = _TableParser(table_id)
    parser.feed(html)
    rows = [r for r in parser.rows if r]
    if not rows:
        raise ValueError(f"No table with id {table_id!r} in the HTML")
    header, body = rows[0], rows[1:]
    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        raise ValueError(f"Table header is missing columns {missing}; got {header}")
    bad = [r for r in body if len(r) != len(header)]
    if bad:
        raise ValueError(f"{len(bad)} table rows do not have {len(header)} cells; first: {bad[0]}")
    return pl.DataFrame(body, schema=header, orient="row").select(REQUIRED_COLUMNS)


def to_hourly(wide: pl.DataFrame) -> pl.DataFrame:
    """Wide portal table -> one row per hour and service type, with tz-aware hour-start timestamps."""
    long = (
        wide.unpivot(index=["Date", "SERVICE TYPE"], on=HOUR_COLUMNS, variable_name="hour", value_name="value")
        .with_columns(
            pl.col("Date").str.strptime(pl.Date, "%m/%d/%Y").alias("date"),
            pl.col("hour").str.strip_prefix("HOUR_").cast(pl.Int8).alias("hour_ending"),
            pl.col("value").str.replace_all(",", "").cast(pl.Float64).alias("load_kwh"),
            pl.col("SERVICE TYPE").alias("service_type"),
        )
        .with_columns(
            (pl.col("date").cast(pl.Datetime("us")) + pl.duration(hours=pl.col("hour_ending").cast(pl.Int64) - 1))
            .dt.replace_time_zone(TIMEZONE, ambiguous="earliest", non_existent="null")
            .alias("timestamp")
        )
    )
    nonexistent = long.filter(pl.col("timestamp").is_null())
    nonzero = nonexistent.filter(pl.col("load_kwh") != 0)
    if not nonzero.is_empty():
        raise ValueError(
            "Nonzero load in an hour that does not exist (spring-forward 02:00):\n"
            f"{nonzero.select('date', 'hour_ending', 'service_type', 'load_kwh')}"
        )
    return (
        long.filter(pl.col("timestamp").is_not_null())
        .select(list(OUTPUT_SCHEMA))
        .cast(OUTPUT_SCHEMA)
        .sort("service_type", "timestamp")
    )


def convert_file(path_html: Path, path_local_parquet: Path) -> Path:
    """Convert one ``<slug>_<year>.html`` file and write its partition."""
    match = FILENAME_PATTERN.match(path_html.name)
    if match is None:
        raise ValueError(f"Unexpected file name {path_html.name}; expected <jurisdiction_slug>_<year>.html")
    slug, year = match["slug"], int(match["year"])
    wide = parse_sales_html(path_html.read_text(encoding="utf-8"))
    hourly = to_hourly(wide)
    outside = hourly.filter(pl.col("date").dt.year() != year)
    if not outside.is_empty():
        raise ValueError(f"{path_html.name} has {len(outside)} rows outside {year}")
    part_dir = path_local_parquet / f"jurisdiction={slug}" / f"year={year}"
    part_dir.mkdir(parents=True, exist_ok=True)
    path_out = part_dir / "data.parquet"
    hourly.write_parquet(path_out, compression="zstd")
    first, last = hourly["date"].min(), hourly["date"].max()
    print(f"  {path_html.name}: {len(hourly):,} rows, {first} to {last} -> {path_out}")
    return path_out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--path-local-html", type=Path, required=True)
    parser.add_argument("--path-local-parquet", type=Path, required=True)
    args = parser.parse_args()
    for path in (args.path_local_html, args.path_local_parquet):
        if "{{" in str(path) or "}}" in str(path):
            sys.exit(f"Unrendered Just variable in path: {path}")

    files = sorted(p for p in args.path_local_html.glob("*.html") if FILENAME_PATTERN.match(p.name))
    if not files:
        sys.exit(f"No <jurisdiction>_<year>.html files in {args.path_local_html}; run fetch first")
    print(f"Converting {len(files)} files ({datetime.now():%Y-%m-%d %H:%M})")
    for path_html in files:
        convert_file(path_html, args.path_local_parquet)


if __name__ == "__main__":
    main()
