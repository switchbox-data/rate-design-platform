"""Download PHI "Sales Without UFE" hourly load tables as raw HTML.

Pepco Holdings' Supplier Relations portal publishes hourly retail sales by
jurisdiction and service type (LARGE, RESIDENTIAL, SMALL), with no login:

    https://supplierrt.pepcoholdings.com/login/suppliersupport/SalesWithoutUFE.aspx

The page is an ASP.NET form. A GET returns the hidden ``__VIEWSTATE`` fields; a
POST with a date range and a jurisdiction returns one HTML table with one row
per day and service type and columns ``HOUR_1`` … ``HOUR_24`` (kWh, hour ending,
Eastern Prevailing Time). Coverage starts 3/1/2020; earlier ranges return "No
data Available".

This script requests one calendar year per jurisdiction and saves each response
unchanged as ``<jurisdiction_slug>_<year>.html`` under ``--path-local-html``.
Parsing is ``convert_sales_without_ufe_html_to_parquet.py``.

The portal rejects some browser-like User-Agent strings ("Request Rejected"),
so requests are sent with the requests library's default User-Agent.
"""

from __future__ import annotations

import argparse
import re
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from pathlib import Path

import requests

URL_FORM = "https://supplierrt.pepcoholdings.com/login/suppliersupport/SalesWithoutUFE.aspx"
FIRST_AVAILABLE_DATE = date(2020, 3, 1)
JURISDICTIONS = ("PEPCO MD", "PEPCO DC", "DPL MD", "DPLDE")
TABLE_ID = "cph_MainContent_gridUFEdata"
TIMEOUT_SECONDS = 300


def jurisdiction_slug(jurisdiction: str) -> str:
    """``PEPCO MD`` -> ``pepco_md``; ``DPLDE`` -> ``dpl_de``."""
    if jurisdiction == "DPLDE":
        return "dpl_de"
    return jurisdiction.lower().replace(" ", "_")


def year_date_range(year: int, today: date) -> tuple[date, date] | None:
    """The requestable part of a calendar year, or None when none of it is available."""
    start = max(date(year, 1, 1), FIRST_AVAILABLE_DATE)
    end = min(date(year, 12, 31), today - timedelta(days=1))
    if start > end:
        return None
    return start, end


def _hidden_fields(html: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    for name in ("__VIEWSTATE", "__VIEWSTATEGENERATOR", "__EVENTVALIDATION"):
        match = re.search(rf'id="{name}" value="([^"]*)"', html)
        if match is None:
            raise RuntimeError(f"Form field {name} not found on {URL_FORM}; the page layout may have changed")
        fields[name] = match.group(1)
    return fields


def fetch_one(jurisdiction: str, start: date, end: date) -> str:
    """POST the form for one jurisdiction and date range; return the response HTML."""
    with requests.Session() as session:
        page = session.get(URL_FORM, timeout=TIMEOUT_SECONDS)
        page.raise_for_status()
        payload = {
            **_hidden_fields(page.text),
            "__EVENTTARGET": "",
            "__EVENTARGUMENT": "",
            "ctl00$cph_MainContent$txtFromDate": start.strftime("%m/%d/%Y"),
            "ctl00$cph_MainContent$txtToDate": end.strftime("%m/%d/%Y"),
            "ctl00$cph_MainContent$ddldataRange": jurisdiction,
            "ctl00$cph_MainContent$btnRefresh": "Submit",
        }
        response = session.post(URL_FORM, data=payload, timeout=TIMEOUT_SECONDS)
        response.raise_for_status()
    return response.text


def fetch_year(jurisdiction: str, year: int, path_local_html: Path, today: date) -> Path | None:
    """Download one jurisdiction-year and write it to disk. Returns the path, or None if unavailable."""
    span = year_date_range(year, today)
    if span is None:
        print(f"  {jurisdiction} {year}: no data published for this year, skipped")
        return None
    html = fetch_one(jurisdiction, *span)
    if f'id="{TABLE_ID}"' not in html:
        if "No data" in html:
            print(f"  {jurisdiction} {year}: portal returned no data, skipped")
            return None
        raise RuntimeError(f"{jurisdiction} {year}: response has no data table and no 'No data' message")
    path_out = path_local_html / f"{jurisdiction_slug(jurisdiction)}_{year}.html"
    path_out.write_text(html, encoding="utf-8")
    print(f"  {jurisdiction} {year}: {span[0]} to {span[1]} -> {path_out.name} ({len(html):,} bytes)")
    return path_out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-year", type=int, default=FIRST_AVAILABLE_DATE.year)
    parser.add_argument("--end-year", type=int, default=None, help="Defaults to the current year.")
    parser.add_argument(
        "--jurisdictions",
        default="PEPCO MD,PEPCO DC",
        help=f"Comma-separated portal jurisdiction names. Choices: {', '.join(JURISDICTIONS)}.",
    )
    parser.add_argument("--path-local-html", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=2, help="Concurrent requests (keep small).")
    args = parser.parse_args()

    if "{{" in str(args.path_local_html) or "}}" in str(args.path_local_html):
        sys.exit(f"Unrendered Just variable in --path-local-html: {args.path_local_html}")
    jurisdictions = [j.strip() for j in args.jurisdictions.split(",") if j.strip()]
    unknown = sorted(set(jurisdictions) - set(JURISDICTIONS))
    if unknown:
        sys.exit(f"Unknown jurisdiction(s) {unknown}. Choices: {', '.join(JURISDICTIONS)}")

    today = date.today()
    end_year = args.end_year or today.year
    args.path_local_html.mkdir(parents=True, exist_ok=True)
    jobs = [(j, y) for j in jurisdictions for y in range(args.start_year, end_year + 1)]
    print(f"Fetching {len(jobs)} jurisdiction-years from {URL_FORM}")

    failures: list[str] = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch_year, j, y, args.path_local_html, today): (j, y) for j, y in jobs}
        for future in as_completed(futures):
            j, y = futures[future]
            try:
                future.result()
            except Exception as exc:
                failures.append(f"{j} {y}: {exc}")
    if failures:
        sys.exit("Failed:\n  " + "\n  ".join(failures))


if __name__ == "__main__":
    main()
