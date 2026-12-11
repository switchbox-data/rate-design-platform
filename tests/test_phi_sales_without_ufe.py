"""Unit tests for the PHI "Sales Without UFE" pipeline (no network, no S3)."""

import sys
from datetime import date
from pathlib import Path

import polars as pl
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from data.phi.sales_without_ufe.convert_sales_without_ufe_html_to_parquet import (
    convert_file,
    parse_sales_html,
    to_hourly,
)
from data.phi.sales_without_ufe.fetch_sales_without_ufe_html import jurisdiction_slug, year_date_range
from data.phi.sales_without_ufe.validate_sales_without_ufe_parquet import hours_in_day, validate_partition

SERVICE_TYPES = ("LARGE", "RESIDENTIAL", "SMALL")


def _html(days: list[str], spring_day: str | None = None) -> str:
    """A portal-like table: one row per day and service type, HOUR_n = 1000*n kWh (0 for spring 02:00)."""
    header = "".join(
        f'<th scope="col">{c}</th>'
        for c in ["Date", "JURISDICTION", "SERVICE TYPE", *[f"HOUR_{h}" for h in range(1, 25)]]
    )
    rows = []
    for day in days:
        for service_type in SERVICE_TYPES:
            values = ["0.000" if (day == spring_day and h == 3) else f"{1000 * h:,.3f}" for h in range(1, 25)]
            cells = "".join(f"<td>{v}</td>" for v in [day, "PEPCO MD", service_type, *values])
            rows.append(f"<tr>{cells}</tr>")
    return (
        '<html><body><table id="other"><tr><td>x</td></tr></table>'
        f'<table class="GridViewStyle" id="cph_MainContent_gridUFEdata"><tr>{header}</tr>{"".join(rows)}</table>'
        "</body></html>"
    )


def test_jurisdiction_slug():
    assert jurisdiction_slug("PEPCO MD") == "pepco_md"
    assert jurisdiction_slug("PEPCO DC") == "pepco_dc"
    assert jurisdiction_slug("DPLDE") == "dpl_de"


def test_year_date_range_clips_to_coverage_and_today():
    assert year_date_range(2019, date(2026, 12, 11)) is None
    assert year_date_range(2020, date(2026, 12, 11)) == (date(2020, 3, 1), date(2020, 12, 31))
    assert year_date_range(2026, date(2026, 12, 11)) == (date(2026, 1, 1), date(2026, 12, 10))


def test_parse_reads_only_the_data_table():
    wide = parse_sales_html(_html(["7/16/2024"]))
    assert wide.height == 3
    assert wide["HOUR_24"][0] == "24,000.000"


def test_hour_ending_maps_to_hour_start_eastern():
    hourly = to_hourly(parse_sales_html(_html(["7/16/2024"])))
    res = hourly.filter(pl.col("service_type") == "RESIDENTIAL").sort("timestamp")
    assert res.height == 24
    first = res.row(0, named=True)
    assert first["hour_ending"] == 1
    assert first["timestamp"].hour == 0
    assert first["load_kwh"] == 1000.0
    assert str(hourly.schema["timestamp"]) == "Datetime(time_unit='us', time_zone='America/New_York')"


def test_spring_forward_drops_nonexistent_hour():
    hourly = to_hourly(parse_sales_html(_html(["3/10/2024"], spring_day="3/10/2024")))
    res = hourly.filter(pl.col("service_type") == "RESIDENTIAL")
    assert res.height == 23
    assert 3 not in res["hour_ending"].to_list()


def test_spring_forward_nonzero_value_raises():
    with pytest.raises(ValueError, match="does not exist"):
        to_hourly(parse_sales_html(_html(["3/10/2024"])))


def test_fall_back_keeps_24_hours_with_first_one_am():
    hourly = to_hourly(parse_sales_html(_html(["11/3/2024"])))
    res = hourly.filter(pl.col("service_type") == "RESIDENTIAL").sort("timestamp")
    assert res.height == 24
    one_am = res.filter(pl.col("hour_ending") == 2)["timestamp"][0]
    assert one_am.utcoffset().total_seconds() == -4 * 3600  # EDT, the first 01:00


def test_convert_file_writes_partition(tmp_path):
    path_html = tmp_path / "pepco_md_2024.html"
    path_html.write_text(_html(["7/16/2024", "7/17/2024"]), encoding="utf-8")
    path_out = convert_file(path_html, tmp_path / "parquet")
    assert path_out == tmp_path / "parquet" / "jurisdiction=pepco_md" / "year=2024" / "data.parquet"
    assert pl.read_parquet(path_out).height == 2 * 24 * 3


def test_convert_file_rejects_rows_outside_year(tmp_path):
    path_html = tmp_path / "pepco_md_2023.html"
    path_html.write_text(_html(["7/16/2024"]), encoding="utf-8")
    with pytest.raises(ValueError, match="outside 2023"):
        convert_file(path_html, tmp_path / "parquet")


def test_hours_in_day():
    assert hours_in_day(date(2024, 3, 10)) == 23
    assert hours_in_day(date(2024, 11, 3)) == 24
    assert hours_in_day(date(2024, 7, 16)) == 24


def test_validate_partition_passes_and_catches_gaps():
    days = ["3/9/2024", "3/10/2024", "3/11/2024"]
    hourly = to_hourly(parse_sales_html(_html(days, spring_day="3/10/2024")))
    assert validate_partition(hourly, "ok") == []
    gap = hourly.filter(pl.col("date") != date(2024, 3, 10))
    assert any("missing days" in p for p in validate_partition(gap, "gap"))
    short = hourly.filter(~((pl.col("date") == date(2024, 3, 9)) & (pl.col("hour_ending") == 5)))
    assert any("unexpected hour counts" in p for p in validate_partition(short, "short"))
