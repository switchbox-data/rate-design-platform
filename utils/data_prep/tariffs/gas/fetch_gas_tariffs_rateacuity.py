"""
Fetch gas tariffs from Rate Acuity (URDB) using a state-specific YAML config.

Reads rateacuity_tariffs.yaml (utility_shortcode -> tariff_key -> exact schedule name).
Resolves shortcodes to Rate Acuity names via utils/utility_codes.py. Validates all
schedule names against the Rate Acuity dropdown before downloading; writes one
<tariff_key>.json per entry to the output directory, next to the raw
<tariff_key>.csv exactly as Rate Acuity returned it.

Four adjustments are applied to the URDB JSON and not to the raw CSV. A
tax_rows.yaml next to the config, if there is one, names the rows that are a
tax billed per therm, per ccf or per month; they are left out of the tariff.
UTILITY_EMBEDDED_SALES_TAX_RATES divides a sales tax out of the rows that carry
it. An embedded_revenue_taxes.yaml next to the config, if there is one, names
the rows that include a tax on the utility's revenue with no row of its own;
that share is taken out of them. A customer_baseline_excess_charges.yaml next to the config, if there is
one, names the row that is billed on each customer's use above their own
baseline. That row is kept out of the volumetric rate and written to the JSON
as "customer_baseline_excess_charge" (see utils/bills/gas_bills.py). What the
fetch does, the config files and how to check the output are in
context/methods/data_prep/tariffs/gas_tariff_fetch.md.

Requires RATEACUITY_USERNAME and RATEACUITY_PASSWORD in the environment.
"""

from __future__ import annotations

import argparse
import ast
import json
import logging
import os
import re
import time
from calendar import monthrange
from collections.abc import Collection
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import date, datetime
from pathlib import Path
from statistics import mean

import polars as pl
import yaml
from tariff_fetch.rateacuity import LoginState, create_context
from tariff_fetch.urdb.rateacuity_history_gas import build_urdb
from tariff_fetch.urdb.rateacuity_history_gas.history_data import (
    HistoryData,
    PercentageRow,
    Row,
)
from tariff_fetch.urdb.rateacuity_history_gas.shared import kwh_multiplier

from utils.bills.gas_bills import (
    BASELINE_EXCESS_CHARGE_KEY,
    BaselineExcessCharge,
    parse_baseline_excess_charge,
)
from utils.data_prep.tariffs.fetch_dates import check_month_not_after_current
from utils.taxes import REVENUE, SALES, TaxInside
from utils.utility_codes import get_rate_acuity_utility_names, get_utilities_for_state
from utils.validations.tax_removal import Removal, gas_report_removals, require_all_match

# Load .env from project root (same as utils/__init__.py)
_env_path = Path(__file__).resolve().parents[4] / ".env"
if _env_path.exists():
    from dotenv import load_dotenv

    load_dotenv(_env_path)

log = logging.getLogger(__name__)

# Utilities whose rates on Rate Acuity have a sales tax inside the rate. The
# platform does not model taxes, and a tax that is part of a rate cannot be
# dropped as a row, so the fetch divides it out before building the URDB JSON.
# See context/methods/data_prep/tariffs/charge_decisions.md ("Taxes").
UTILITY_EMBEDDED_SALES_TAX_RATES: dict[str, float] = {
    # New Jersey Sales and Use Tax, 6.625% since 2018-01-01. These three tariff
    # books print each rate including SUT, and Rate Acuity carries that figure.
    # PSE&G's book prints each rate before and including SUT and Rate Acuity
    # carries the before-tax figure, so pseg is not listed.
    "njng": 0.06625,
    "sjg": 0.06625,
    "etg": 0.06625,
}

# Rows (by Rate Acuity "rate" name) that are already before tax for a utility
# listed above, and so are left as fetched.
UTILITY_PRE_TAX_RATE_NAMES: dict[str, frozenset[str]] = {
    # South Jersey Gas: Rate Acuity carries the BGSS charge before tax (0.372009
    # in 2025; the tariff's figure with tax is 0.396655) and the delivery and
    # customer charges with tax.
    "sjg": frozenset({"basic gas supply"}),
}

# Decimal places kept after dividing a tax out, by rate_determinant. A monthly
# charge matches the tariff books ($11.50 -> $10.79); anything else is a
# per-therm or per-ccf rate, which the books print to six places at most.
_PRE_TAX_DECIMALS_PER_MONTH = 2
_PRE_TAX_DECIMALS_PER_UNIT = 6
_DATE_COLUMN = re.compile(r"^\d{1,2}/\d{1,2}/\d{4}$")
_START_MONTH = re.compile(r"^(\d{4})-(\d{2})$")

# The file, next to rateacuity_tariffs.yaml, that says which Rate Acuity row is a
# tariff's customer baseline excess charge. A state without such a charge has
# no file.
BASELINE_EXCESS_CONFIG_FILENAME = "customer_baseline_excess_charges.yaml"
_BASELINE_EXCESS_CONFIG_FIELDS = (
    "name",
    "rateacuity_rate",
    "rateacuity_rate_determinant",
    "billed_per",
    "baseline_months",
    "source",
)
_SEASON = re.compile(r"^\s*(\d{1,2})/(\d{1,2})\s*-\s*(\d{1,2})/(\d{1,2})\s*$")

# The file, next to rateacuity_tariffs.yaml, that says which Rate Acuity rows are
# a tax billed per therm, per ccf or per month. A state without such rows has
# no file.
TAX_ROWS_CONFIG_FILENAME = "tax_rows.yaml"
_TAX_ROW_FIELDS = (
    "tariff_keys",
    "rateacuity_rate",
    "rateacuity_rate_determinant",
    "tax",
    "source",
)
# A row whose name matches this may be a tax. The fetch stops on one that
# tax_rows.yaml does not list, so a tax row can never be summed into a rate
# because nobody looked at it.
_TAX_LIKE_RATE_NAME = re.compile(r"\btax(es)?\b|franchise", re.IGNORECASE)
# Rows whose name matches _TAX_LIKE_RATE_NAME and that are not a tax: each
# returns tax savings to customers, which the platform treats as a revenue
# offset (context/methods/data_prep/tariffs/charge_decisions.md, "Taxes").
RATE_NAMES_THAT_ARE_NOT_TAXES: frozenset[str] = frozenset(
    {
        # PSE&G (NJ) Tax Adjustment Credit: returns excess deferred income taxes.
        "tax adjustment credit",
        # NYSEG and RG&E (NY) Tax Credit: returns federal income tax savings.
        "tax credit",
    }
)
# Rate Acuity's rate_determinant for a row billed as a percentage of the bill.
# Those rows are applied only with --apply-percentages, so they are not checked.
_PERCENT_DETERMINANT = "percent"

# The file, next to rateacuity_tariffs.yaml, of before-tax rates that replace a
# Rate Acuity row's value in given months, where Rate Acuity has it wrong. A
# state without such corrections has no file.
RATE_CORRECTIONS_CONFIG_FILENAME = "rate_corrections.yaml"
_RATE_CORRECTION_FIELDS = (
    "tariff_keys",
    "rateacuity_rate",
    "rateacuity_rate_determinant",
    "first_month",
    "last_month",
    "rateacuity_value",
    "corrected_value",
    "rateacuity_correct_after",
    "reason",
    "sources",
)
# How far a Rate Acuity value may be from the recorded one and still match:
# half a unit in the sixth decimal place, the precision of the tariff books.
_RATE_CORRECTION_TOLERANCE = 5e-7
# Decimal places of a $/kWh rate, as tariff_fetch rounds the volumetric rates.
_RATE_PER_KWH_DECIMALS = 6


@dataclass(frozen=True)
class BaselineExcessChargeSource:
    """Which Rate Acuity row is a tariff's customer baseline excess charge.

    One entry of customer_baseline_excess_charges.yaml. ``name`` is the
    utility's name for the charge, ``rateacuity_rate`` and
    ``rateacuity_rate_determinant`` identify the row, ``billed_per`` is the
    unit of its rate ("therm" or "ccf"), ``baseline_months`` are the months
    whose average daily use is the customer's baseline, and ``source`` says
    where the utility's tariff states the charge.
    """

    name: str
    rateacuity_rate: str
    rateacuity_rate_determinant: str
    billed_per: str
    baseline_months: tuple[int, ...]
    source: str


@dataclass(frozen=True)
class TaxRow:
    """A Rate Acuity row that is a tax, left out of the tariffs it is listed for.

    One entry of tax_rows.yaml. The rows are those whose ``rate`` and
    ``rate_determinant`` are ``rateacuity_rate`` and
    ``rateacuity_rate_determinant`` in each tariff of ``tariff_keys``. ``tax``
    names the tax and who levies it; ``source`` says where the filed tariff or
    the law states it.
    """

    tariff_keys: tuple[str, ...]
    rateacuity_rate: str
    rateacuity_rate_determinant: str
    tax: str
    source: str

    @property
    def label(self) -> str:
        return f"{self.rateacuity_rate!r} ({self.rateacuity_rate_determinant})"


def load_tax_rows(yaml_path: Path, tariff_keys: Collection[str]) -> list[TaxRow]:
    """Load tax_rows.yaml as a list of :class:`TaxRow`.

    Returns an empty list if the file does not exist. Raises if an entry is
    malformed, names a tariff key that ``tariff_keys`` (the keys being
    fetched) does not have, or repeats a row of a tariff another entry lists.
    """
    if not yaml_path.exists():
        return []
    data = yaml.safe_load(yaml_path.read_text())
    if not isinstance(data, list) or not data:
        raise ValueError(f"{yaml_path}: expected a list of tax rows")
    tax_rows: list[TaxRow] = []
    for index, entry in enumerate(data, 1):
        where = f"{yaml_path}: tax row {index}"
        if not isinstance(entry, dict):
            raise ValueError(f"{where}: expected a mapping")
        missing = [f for f in _TAX_ROW_FIELDS if f not in entry]
        if missing:
            raise ValueError(f"{where}: missing {', '.join(missing)}")
        unknown = sorted(str(f) for f in entry if f not in _TAX_ROW_FIELDS)
        if unknown:
            raise ValueError(f"{where}: unknown field(s) {', '.join(unknown)}")
        keys = entry["tariff_keys"]
        if not isinstance(keys, list) or not keys or not all(isinstance(k, str) for k in keys):
            raise ValueError(f"{where}: tariff_keys must be a non-empty list of tariff keys, got {keys!r}")
        unknown_keys = sorted(k for k in keys if k not in tariff_keys)
        if unknown_keys:
            raise ValueError(f"{where}: tariff key(s) {unknown_keys} are not in the Rate Acuity config")
        for field in ("rateacuity_rate", "rateacuity_rate_determinant", "tax", "source"):
            if not isinstance(entry[field], str) or not entry[field].strip():
                raise ValueError(f"{where}: {field} must be a non-empty string, got {entry[field]!r}")
        if entry["rateacuity_rate_determinant"].strip() == _PERCENT_DETERMINANT:
            raise ValueError(
                f"{where}: a {_PERCENT_DETERMINANT} row is never summed into a rate, so it is not listed here"
            )
        tax_rows.append(
            TaxRow(
                tariff_keys=tuple(keys),
                rateacuity_rate=entry["rateacuity_rate"].strip(),
                rateacuity_rate_determinant=entry["rateacuity_rate_determinant"].strip(),
                tax=entry["tax"].strip(),
                source=entry["source"].strip(),
            )
        )
    seen: set[tuple[str, str, str]] = set()
    for t in tax_rows:
        for key in t.tariff_keys:
            row = (key, t.rateacuity_rate, t.rateacuity_rate_determinant)
            if row in seen:
                raise ValueError(f"{yaml_path}: {t.label} is listed more than once for {key}")
            seen.add(row)
    return tax_rows


def drop_tax_rows(df: pl.DataFrame, tax_rows: Collection[TaxRow], tariff_key: str) -> tuple[pl.DataFrame, list[str]]:
    """Take the tax rows listed for ``tariff_key`` out of a Rate Acuity report.

    Returns the report without them and one note per tax. Every row with the
    entry's ``rate`` and ``rate_determinant`` is dropped: Rate Acuity repeats a
    tax once per location or season.

    Raises, so a tax never reaches a tariff without notice:

    - if an entry matches no row: Rate Acuity may have renamed the row, and
      the tax would be summed into the rate under its new name;
    - if a row that is billed per unit or per month has a name that looks like
      a tax (``_TAX_LIKE_RATE_NAME``) and is neither listed for this tariff nor
      in ``RATE_NAMES_THAT_ARE_NOT_TAXES``.
    """
    notes: list[str] = []
    for t in tax_rows:
        if tariff_key not in t.tariff_keys:
            continue
        is_tax = (
            (pl.col("rate") == t.rateacuity_rate) & (pl.col("rate_determinant") == t.rateacuity_rate_determinant)
        ).fill_null(False)
        matched = df.filter(is_tax).height
        if matched == 0:
            present = sorted(
                {
                    (rate, determinant)
                    for rate, determinant in df.select("rate", "rate_determinant").iter_rows()
                    if determinant is not None
                }
            )
            raise ValueError(
                f"{tariff_key}: no row with rate {t.rateacuity_rate!r} and rate_determinant "
                f"{t.rateacuity_rate_determinant!r}, which {TAX_ROWS_CONFIG_FILENAME} lists as a tax ({t.tax}). "
                f"(rate, rate_determinant) pairs present: {present}"
            )
        df = df.filter(~is_tax)
        notes.append(f"Rates are before tax: Rate Acuity's {t.rateacuity_rate} row ({t.tax}) is left out.")
        log.info("%s: left out %d tax row(s) %s (%s)", tariff_key, matched, t.label, t.tax)
    unlisted = sorted(
        {
            (rate, determinant)
            for rate, determinant in df.select("rate", "rate_determinant").iter_rows()
            if rate is not None
            and determinant is not None
            and determinant != _PERCENT_DETERMINANT
            and _TAX_LIKE_RATE_NAME.search(rate)
            and rate.strip().lower() not in RATE_NAMES_THAT_ARE_NOT_TAXES
        }
    )
    if unlisted:
        raise ValueError(
            f"{tariff_key}: row(s) {unlisted} look like a tax and would be summed into the tariff. Read the filed "
            f"tariff: list a tax in {TAX_ROWS_CONFIG_FILENAME}, or add the name of a row that is not a tax to "
            "RATE_NAMES_THAT_ARE_NOT_TAXES in the fetch script."
        )
    return df, notes


@dataclass(frozen=True)
class RateCorrection:
    """A before-tax rate that replaces a Rate Acuity row's value in a run of months.

    One entry of rate_corrections.yaml. The row is the one whose ``rate`` and
    ``rate_determinant`` are ``rateacuity_rate`` and ``rateacuity_rate_determinant``
    in each tariff of ``tariff_keys``. From ``first_month`` to ``last_month``
    (first-of-month dates) its value, after any sales tax is divided out, is
    ``rateacuity_value``, and the filed tariff's is ``corrected_value``.
    ``rateacuity_correct_after`` is true when the filed tariff was checked for
    the months after ``last_month`` and Rate Acuity has the right rate there,
    false when Rate Acuity is not known to be right after the correction.
    ``reason`` says what Rate Acuity gets wrong; ``sources`` where the filed
    tariff states the corrected rate.
    """

    tariff_keys: tuple[str, ...]
    rateacuity_rate: str
    rateacuity_rate_determinant: str
    first_month: date
    last_month: date
    rateacuity_value: float
    corrected_value: float
    rateacuity_correct_after: bool
    reason: str
    sources: str

    @property
    def label(self) -> str:
        return f"{self.rateacuity_rate!r} ({self.rateacuity_rate_determinant})"


def load_rate_corrections(yaml_path: Path, tariff_keys: Collection[str]) -> list[RateCorrection]:
    """Load rate_corrections.yaml as a list of :class:`RateCorrection`.

    Returns an empty list if the file does not exist. Raises if an entry is
    malformed or names a tariff key that ``tariff_keys`` (the keys being
    fetched) does not have, or if two entries correct the same row of the same
    tariff, since the fetch could then not tell which months are corrected.
    """
    if not yaml_path.exists():
        return []
    data = yaml.safe_load(yaml_path.read_text())
    if not isinstance(data, list) or not data:
        raise ValueError(f"{yaml_path}: expected a list of corrections")
    corrections: list[RateCorrection] = []
    for index, entry in enumerate(data, 1):
        where = f"{yaml_path}: correction {index}"
        if not isinstance(entry, dict):
            raise ValueError(f"{where}: expected a mapping")
        missing = [f for f in _RATE_CORRECTION_FIELDS if f not in entry]
        if missing:
            raise ValueError(f"{where}: missing {', '.join(missing)}")
        unknown = sorted(str(f) for f in entry if f not in _RATE_CORRECTION_FIELDS)
        if unknown:
            raise ValueError(f"{where}: unknown field(s) {', '.join(unknown)}")
        keys = entry["tariff_keys"]
        if not isinstance(keys, list) or not keys or not all(isinstance(k, str) for k in keys):
            raise ValueError(f"{where}: tariff_keys must be a non-empty list of tariff keys, got {keys!r}")
        unknown_keys = sorted(k for k in keys if k not in tariff_keys)
        if unknown_keys:
            raise ValueError(f"{where}: tariff key(s) {unknown_keys} are not in the Rate Acuity config")
        for field in ("rateacuity_rate", "rateacuity_rate_determinant", "reason", "sources"):
            if not isinstance(entry[field], str) or not entry[field].strip():
                raise ValueError(f"{where}: {field} must be a non-empty string, got {entry[field]!r}")
        months: dict[str, date] = {}
        for field in ("first_month", "last_month"):
            try:
                months[field] = parse_start_month(str(entry[field]))
            except ValueError:
                raise ValueError(f"{where}: {field} must be YYYY-MM, got {entry[field]!r}") from None
        if months["first_month"] > months["last_month"]:
            raise ValueError(f"{where}: first_month is after last_month")
        values: dict[str, float] = {}
        for field in ("rateacuity_value", "corrected_value"):
            value = entry[field]
            if isinstance(value, bool) or not isinstance(value, int | float):
                raise ValueError(f"{where}: {field} must be a number, got {value!r}")
            values[field] = float(value)
        correct_after = entry["rateacuity_correct_after"]
        if not isinstance(correct_after, bool):
            raise ValueError(f"{where}: rateacuity_correct_after must be true or false, got {correct_after!r}")
        corrections.append(
            RateCorrection(
                tariff_keys=tuple(keys),
                rateacuity_rate=entry["rateacuity_rate"].strip(),
                rateacuity_rate_determinant=entry["rateacuity_rate_determinant"].strip(),
                first_month=months["first_month"],
                last_month=months["last_month"],
                rateacuity_value=values["rateacuity_value"],
                corrected_value=values["corrected_value"],
                rateacuity_correct_after=correct_after,
                reason=entry["reason"].strip(),
                sources=entry["sources"].strip(),
            )
        )
    seen: set[tuple[str, str, str]] = set()
    for c in corrections:
        for key in c.tariff_keys:
            row = (key, c.rateacuity_rate, c.rateacuity_rate_determinant)
            if row in seen:
                raise ValueError(f"{yaml_path}: more than one correction of {c.label} for {key}")
            seen.add(row)
    return corrections


def apply_rate_corrections(
    df: pl.DataFrame, corrections: Collection[RateCorrection], tariff_key: str
) -> tuple[pl.DataFrame, list[str]]:
    """Replace Rate Acuity's value with the filed tariff's in each corrected month.

    ``df`` is a report after any sales tax is divided out, with Rate Acuity's
    dated month columns. Only corrections that list ``tariff_key`` apply.
    Returns the corrected report and one note per correction applied.

    Raises, so a wrong rate never reaches a tariff without notice:

    - unless exactly one row matches a correction;
    - if Rate Acuity's value in a corrected month is no longer
      ``rateacuity_value``: Rate Acuity may have fixed or changed it, and the
      correction must be checked again;
    - if the window has a month after ``last_month`` and
      ``rateacuity_correct_after`` is false: Rate Acuity is known to get this
      row wrong, and nobody has checked the filed tariff for that month.
    """
    month_columns = {datetime.strptime(c, "%m/%d/%Y").date(): c for c in df.columns if _DATE_COLUMN.match(c)}
    notes: list[str] = []
    for c in corrections:
        if tariff_key not in c.tariff_keys:
            continue
        where = f"{tariff_key}: correction of {c.label}"
        later = sorted(m for m in month_columns if m > c.last_month)
        if later and not c.rateacuity_correct_after:
            raise ValueError(
                f"{where}: Rate Acuity is known to get this row wrong ({c.reason}) and the correction ends in "
                f"{c.last_month:%Y-%m}, but the window includes {', '.join(f'{m:%Y-%m}' for m in later)}. "
                "Check the filed tariff for those months, then extend the correction, or set "
                "rateacuity_correct_after to true if Rate Acuity has the right value after it."
            )
        corrected = sorted(m for m in month_columns if c.first_month <= m <= c.last_month)
        if not corrected:
            continue
        is_row = (
            (pl.col("rate") == c.rateacuity_rate) & (pl.col("rate_determinant") == c.rateacuity_rate_determinant)
        ).fill_null(False)
        matched = df.filter(is_row)
        if matched.height != 1:
            raise ValueError(f"{where}: expected one matching row, found {matched.height}")
        row = matched.row(0, named=True)
        for month in corrected:
            value = row[month_columns[month]]
            if value is None or abs(float(value) - c.rateacuity_value) > _RATE_CORRECTION_TOLERANCE:
                raise ValueError(
                    f"{where}: Rate Acuity gives {value!r} for {month:%Y-%m}, not the {c.rateacuity_value} "
                    "the correction was written for. Check whether Rate Acuity has fixed its data, then update "
                    "or remove the correction."
                )
        df = df.with_columns(
            pl.when(is_row).then(pl.lit(c.corrected_value)).otherwise(pl.col(month_columns[m])).alias(month_columns[m])
            for m in corrected
        )
        span = f"{corrected[0]:%Y-%m}" + (f" to {corrected[-1]:%Y-%m}" if len(corrected) > 1 else "")
        notes.append(
            f"Rate Acuity's {c.rateacuity_rate} ({c.rateacuity_value}) is replaced by the filed tariff's "
            f"{c.corrected_value} before tax in {span}: {c.reason}"
        )
        log.info("%s: %s -> %s in %s", where, c.rateacuity_value, c.corrected_value, span)
    return df, notes


def _get_rateacuity_credentials() -> tuple[str, str]:
    """Return (username, password) from env."""
    username = os.environ.get("RATEACUITY_USERNAME")
    password = os.environ.get("RATEACUITY_PASSWORD")
    if not username or not password:
        raise RuntimeError("Set RATEACUITY_USERNAME and RATEACUITY_PASSWORD in the environment")
    return (username, password)


def _resolve_utility(state: str, utilities: list[str], std_name: str) -> str:
    """Return exact utility string from dropdown; std_name from utils/utility_codes."""
    name = std_name.strip()
    if name in utilities:
        return name
    lower_opt = {opt.lower(): opt for opt in utilities}
    if name.lower() in lower_opt:
        return lower_opt[name.lower()]
    candidates = get_rate_acuity_utility_names(state.upper(), name.lower().replace(" ", "_"))
    for candidate in candidates:
        if candidate in utilities:
            return candidate
        if candidate.lower() in lower_opt:
            return lower_opt[candidate.lower()]
    raise ValueError(
        f"Utility {std_name!r} not found for {state}. Candidates: {candidates!r}; "
        f"dropdown: {utilities[:5]!r}{'...' if len(utilities) > 5 else ''}"
    )


def _reraise_with_formatted_options(e: ValueError) -> None:
    """Re-raise ValueError with 'Available options' list formatted as newline-separated lines."""
    msg = str(e)
    if "Available options are:" not in msg:
        raise
    prefix = "Available options are:"
    idx = msg.index(prefix) + len(prefix)
    rest = msg[idx:].strip()
    match = re.match(r"^(\[.*\])\s*$", rest, re.DOTALL)
    if match:
        try:
            options = ast.literal_eval(match.group(1))
            opts_text = "\n".join(f"  - {o!r}" for o in sorted(options))
            new_msg = msg[: msg.index(prefix)] + prefix + "\n" + opts_text
            raise ValueError(new_msg) from e
        except (ValueError, SyntaxError):
            pass
    raise


def _get_percentage_columns(
    rows: Collection[Row],
) -> list[tuple[str, str | None, float]]:
    return [
        (
            row.rate,
            row.location,
            mean(row.month_value_float(month) for month in range(12)),
        )
        for row in rows
        if isinstance(row, PercentageRow)
    ]


def parse_start_month(value: str) -> date:
    """Parse a YYYY-MM argument as the first day of that month."""
    match = _START_MONTH.fullmatch(value.strip())
    if match is None or not 1 <= int(match.group(2)) <= 12:
        raise ValueError(f"Start month must be YYYY-MM, got {value!r}")
    return date(int(match.group(1)), int(match.group(2)), 1)


def window_months(start_month: date) -> list[date]:
    """The 12 first-of-month dates of the window that starts at start_month."""
    months = []
    for offset in range(12):
        index = start_month.month - 1 + offset
        months.append(date(start_month.year + index // 12, index % 12 + 1, 1))
    return months


def relabel_month_columns(df: pl.DataFrame, start_month: date) -> pl.DataFrame:
    """Give the report's 12 month columns one nominal year so tariff_fetch can read them.

    A URDB tariff has one rate period per calendar month, January to December.
    For a window that crosses a year (July 2025 to June 2026), Rate Acuity's
    month columns span two years, which tariff_fetch rejects. Each column keeps
    its month and takes the year of the window's February, the only month whose
    length depends on the year (it sets how much of February a seasonal row
    covers). So the URDB January period holds January 2026's rates, and July
    holds July 2025's.

    Raises if the report's months are not exactly the window's 12 months.
    """
    columns = [c for c in df.columns if _DATE_COLUMN.match(c)]
    dates = [datetime.strptime(c, "%m/%d/%Y").date() for c in columns]
    expected = window_months(start_month)
    if sorted(dates) != expected:
        raise ValueError(
            f"Rate Acuity returned months {[d.isoformat()[:7] for d in sorted(dates)]}, "
            f"expected {expected[0].isoformat()[:7]} through {expected[-1].isoformat()[:7]}"
        )
    february_year = next(d.year for d in expected if d.month == 2)
    return df.rename({c: f"{d.month}/1/{february_year}" for c, d in zip(columns, dates, strict=True)})


def load_baseline_excess_config(yaml_path: Path, tariff_keys: Collection[str]) -> dict[str, BaselineExcessChargeSource]:
    """Load customer_baseline_excess_charges.yaml as ``{tariff_key: BaselineExcessChargeSource}``.

    Returns an empty dict if the file does not exist: the state has no such
    charge. Raises if an entry is malformed or names a tariff key that
    ``tariff_keys`` (the keys being fetched) does not have, since that charge
    would otherwise be left out of every tariff without notice.
    """
    if not yaml_path.exists():
        return {}
    data = yaml.safe_load(yaml_path.read_text())
    if not isinstance(data, dict) or not data:
        raise ValueError(f"{yaml_path}: expected a mapping of tariff_key -> charge")
    unknown_keys = sorted(str(k) for k in data if k not in tariff_keys)
    if unknown_keys:
        raise ValueError(f"{yaml_path}: tariff key(s) {unknown_keys} are not in the Rate Acuity config")
    sources: dict[str, BaselineExcessChargeSource] = {}
    for tariff_key, entry in data.items():
        where = f"{yaml_path}: {tariff_key}"
        if not isinstance(entry, dict):
            raise ValueError(f"{where}: expected a mapping")
        missing = [f for f in _BASELINE_EXCESS_CONFIG_FIELDS if f not in entry]
        if missing:
            raise ValueError(f"{where}: missing {', '.join(missing)}")
        unknown = sorted(str(f) for f in entry if f not in _BASELINE_EXCESS_CONFIG_FIELDS)
        if unknown:
            raise ValueError(f"{where}: unknown field(s) {', '.join(unknown)}")
        for field in ("name", "rateacuity_rate", "rateacuity_rate_determinant", "source"):
            if not isinstance(entry[field], str) or not entry[field].strip():
                raise ValueError(f"{where}: {field} must be a non-empty string, got {entry[field]!r}")
        if entry["billed_per"] not in ("therm", "ccf"):
            raise ValueError(f"{where}: billed_per must be 'therm' or 'ccf', got {entry['billed_per']!r}")
        months = entry["baseline_months"]
        if (
            not isinstance(months, list)
            or not months
            or not all(isinstance(m, int) and not isinstance(m, bool) and 1 <= m <= 12 for m in months)
            or len(set(months)) != len(months)
        ):
            raise ValueError(f"{where}: baseline_months must be a list of distinct months 1-12, got {months!r}")
        sources[tariff_key] = BaselineExcessChargeSource(
            name=entry["name"].strip(),
            rateacuity_rate=entry["rateacuity_rate"].strip(),
            rateacuity_rate_determinant=entry["rateacuity_rate_determinant"].strip(),
            billed_per=entry["billed_per"],
            baseline_months=tuple(months),
            source=entry["source"].strip(),
        )
    return sources


def _season_months(season: object, where: str) -> list[int]:
    """Return the calendar months a Rate Acuity season such as ``10/01 - 05/31`` covers.

    Raises unless the season starts on the first day of a month and ends on
    the last day of one: the charge is billed by whole billing months.
    """
    match = _SEASON.fullmatch(season) if isinstance(season, str) else None
    if match is None:
        raise ValueError(f"{where}: season {season!r} does not say which months the charge is billed in")
    start_month, start_day, end_month, end_day = (int(part) for part in match.groups())
    if not (1 <= start_month <= 12 and 1 <= end_month <= 12):
        raise ValueError(f"{where}: season {season!r} is not a range of months")
    # 2024 is a leap year, so a season may end on February 28 or 29.
    last_days = {monthrange(2024, end_month)[1], monthrange(2025, end_month)[1]}
    if start_day != 1 or end_day not in last_days:
        raise ValueError(f"{where}: season {season!r} does not cover whole months")
    months = [start_month]
    while months[-1] != end_month:
        months.append(months[-1] % 12 + 1)
    return months


def split_baseline_excess_charge(
    df: pl.DataFrame, source: BaselineExcessChargeSource, tariff_key: str
) -> tuple[pl.DataFrame, BaselineExcessCharge]:
    """Take a tariff's customer baseline excess charge out of a Rate Acuity report.

    Returns the report without the row ``source`` names, and that row as a
    :class:`BaselineExcessCharge`: its rate in each month of its season, in
    $/kWh. ``df`` still has Rate Acuity's dated month columns, so each
    calendar month takes the rate of that month in the fetched window.

    Raises unless exactly one row matches: a row Rate Acuity has renamed would
    otherwise be dropped from the tariff without notice, and a second match
    would be billed twice or not at all.
    """
    where = f"{tariff_key} {BASELINE_EXCESS_CHARGE_KEY}"
    is_charge = (
        (pl.col("rate") == source.rateacuity_rate) & (pl.col("rate_determinant") == source.rateacuity_rate_determinant)
    ).fill_null(False)
    matched = df.filter(is_charge)
    if matched.height != 1:
        present = sorted(
            {
                (rate, determinant)
                for rate, determinant in df.select("rate", "rate_determinant").iter_rows()
                if determinant is not None
            }
        )
        raise ValueError(
            f"{where}: expected one row with rate {source.rateacuity_rate!r} and rate_determinant "
            f"{source.rateacuity_rate_determinant!r}, found {matched.height}. "
            f"(rate, rate_determinant) pairs present: {present}"
        )
    row = matched.row(0, named=True)
    charge_months = _season_months(row["season"], where)
    month_columns = [c for c in df.columns if _DATE_COLUMN.match(c)]
    column_by_month = {datetime.strptime(c, "%m/%d/%Y").month: c for c in month_columns}
    if len(month_columns) != 12 or len(column_by_month) != 12:
        raise ValueError(f"{where}: expected one column for each of 12 months, got {month_columns}")
    kwh_per_unit = kwh_multiplier("per therm" if source.billed_per == "therm" else "per ccf")
    rates: dict[int, float] = {}
    for month in charge_months:
        value = row[column_by_month[month]]
        if value is None or (isinstance(value, str) and not value.strip()):
            raise ValueError(f"{where}: no rate for month {month} ({column_by_month[month]})")
        rates[month] = round(float(value) / kwh_per_unit, _RATE_PER_KWH_DECIMALS)
    charge = BaselineExcessCharge(name=source.name, baseline_months=source.baseline_months, rate_per_kwh_by_month=rates)
    # Reading the entry back applies the bill calculation's own checks to it.
    parse_baseline_excess_charge({BASELINE_EXCESS_CHARGE_KEY: charge.to_tariff_entry()}, tariff_key)
    return df.filter(~is_charge), charge


def remove_embedded_sales_tax(
    df: pl.DataFrame,
    tax_rate: float,
    pre_tax_rate_names: Collection[str] = (),
) -> pl.DataFrame:
    """Return df with a sales tax divided out of every monthly value.

    Rows whose ``rate`` is in ``pre_tax_rate_names`` are left as fetched. Raises
    if one of those names matches no row: a row Rate Acuity has renamed would
    otherwise have the tax divided out of a figure that never carried it.
    """
    present = set(df["rate"].drop_nulls().to_list())
    missing = sorted(set(pre_tax_rate_names) - present)
    if missing:
        raise ValueError(f"pre-tax rate name(s) {missing} match no row; rate names present: {sorted(present)}")
    month_columns = [c for c in df.columns if _DATE_COLUMN.match(c)]
    carries_tax = ~pl.col("rate").is_in(list(pre_tax_rate_names))
    is_monthly = pl.col("rate_determinant").str.contains("per month", literal=True).fill_null(False)
    return df.with_columns(
        pl.when(carries_tax & is_monthly)
        .then((pl.col(c).cast(pl.Float64) / (1 + tax_rate)).round(_PRE_TAX_DECIMALS_PER_MONTH))
        .when(carries_tax)
        .then((pl.col(c).cast(pl.Float64) / (1 + tax_rate)).round(_PRE_TAX_DECIMALS_PER_UNIT))
        .otherwise(pl.col(c).cast(pl.Float64))
        .alias(c)
        for c in month_columns
    )


def load_config(yaml_path: Path) -> tuple[str, dict[str, dict[str, str]]]:
    """Load rateacuity_tariffs.yaml; return (state, { utility_shortcode: { tariff_key: schedule_name } })."""
    data = yaml.safe_load(yaml_path.read_text())
    if not isinstance(data, dict):
        raise ValueError(f"{yaml_path}: expected a YAML mapping")
    state = data.get("state")
    if not state or not isinstance(state, str):
        raise ValueError(f"{yaml_path}: top-level 'state' (e.g. NY, RI) is required")
    state_upper = state.upper()
    utilities = {k: v for k, v in data.items() if k != "state" and isinstance(v, dict)}
    for u, tariffs in utilities.items():
        if not all(isinstance(tk, str) and isinstance(sn, str) for tk, sn in tariffs.items()):
            raise ValueError(f"{yaml_path}: under {u!r} expect tariff_key -> schedule name strings")
    return state_upper, utilities


def list_utilities(state: str) -> list[str]:
    """Log in, select state, return utility names from the gas history dropdown."""
    username, password = _get_rateacuity_credentials()
    with create_context() as context:
        scraping_state = LoginState(context).login(username, password).gas().history().select_state(state.upper())
        return [u for u in scraping_state.get_utilities() if u]


EMBEDDED_REVENUE_TAXES_CONFIG_FILENAME = "embedded_revenue_taxes.yaml"
_EMBEDDED_REVENUE_TAX_FIELDS = ("tariff_keys", "tax", "tax_rate", "rateacuity_rates", "source")


@dataclass(frozen=True)
class EmbeddedRevenueTax:
    """A tax on the utility's revenue that is inside some rows, with no row of its own.

    One entry of embedded_revenue_taxes.yaml. The utility pays the tax on what
    it bills, so a row that includes it is ``before_tax / (1 - tax_rate)`` and
    the before-tax value is ``row * (1 - tax_rate)``.
    """

    tariff_keys: tuple[str, ...]
    tax: str
    tax_rate: float
    rateacuity_rates: tuple[str, ...]
    source: str


def load_embedded_revenue_taxes(yaml_path: Path, tariff_keys: Collection[str]) -> list[EmbeddedRevenueTax]:
    """Load embedded_revenue_taxes.yaml; a missing file means no tariff has one.

    Every entry must give all of ``tariff_keys``, ``tax``, ``tax_rate``,
    ``rateacuity_rates`` and ``source``, and name only tariff keys of the Rate
    Acuity configs next to it.
    """
    if not yaml_path.exists():
        return []
    data = yaml.safe_load(yaml_path.read_text()) or {}
    entries = data.get("embedded_revenue_taxes") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        raise ValueError(f"{yaml_path}: expected a top-level 'embedded_revenue_taxes' list")
    taxes: list[EmbeddedRevenueTax] = []
    for i, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise ValueError(f"{yaml_path}: entry {i} is not a mapping")
        missing = [f for f in _EMBEDDED_REVENUE_TAX_FIELDS if not entry.get(f)]
        unknown = sorted(str(f) for f in entry if f not in _EMBEDDED_REVENUE_TAX_FIELDS)
        if missing or unknown:
            raise ValueError(f"{yaml_path}: entry {i} is missing {missing} or has unknown fields {unknown}")
        keys = tuple(str(k) for k in entry["tariff_keys"])
        not_in_config = sorted(set(keys) - set(tariff_keys))
        if not_in_config:
            raise ValueError(f"{yaml_path}: entry {i} names tariff keys {not_in_config} not in the Rate Acuity config")
        tax_rate = float(entry["tax_rate"])
        if not 0 < tax_rate < 1:
            raise ValueError(f"{yaml_path}: entry {i} has tax_rate {tax_rate}; give it as a fraction (0.02 for 2%)")
        taxes.append(
            EmbeddedRevenueTax(
                tariff_keys=keys,
                tax=str(entry["tax"]),
                tax_rate=tax_rate,
                rateacuity_rates=tuple(str(r) for r in entry["rateacuity_rates"]),
                source=str(entry["source"]).strip(),
            )
        )
    return taxes


def remove_embedded_revenue_taxes(
    df: pl.DataFrame, taxes: Collection[EmbeddedRevenueTax], tariff_key: str
) -> tuple[pl.DataFrame, list[str]]:
    """Return df with each embedded revenue tax taken out of its rows, and a note for each.

    Raises if a listed row is not in the report: a row Rate Acuity has renamed
    would otherwise keep the tax without anyone noticing.
    """
    notes: list[str] = []
    month_columns = [c for c in df.columns if _DATE_COLUMN.match(c)]
    for t in taxes:
        if tariff_key not in t.tariff_keys:
            continue
        present = set(df["rate"].drop_nulls().to_list())
        missing = sorted(set(t.rateacuity_rates) - present)
        if missing:
            raise ValueError(
                f"{tariff_key}: row(s) {missing} listed in {EMBEDDED_REVENUE_TAXES_CONFIG_FILENAME} ({t.tax}) "
                f"are not in the report; rate names present: {sorted(present)}"
            )
        carries_tax = pl.col("rate").is_in(list(t.rateacuity_rates))
        df = df.with_columns(
            pl.when(carries_tax)
            .then((pl.col(c).cast(pl.Float64) * (1 - t.tax_rate)).round(_EMBEDDED_REVENUE_TAX_DECIMALS))
            .otherwise(pl.col(c).cast(pl.Float64))
            .alias(c)
            for c in month_columns
        )
        rows = ", ".join(t.rateacuity_rates)
        notes.append(f"Rates are before the {t.tax}: {t.tax_rate:.3%} of these rows is left out: {rows}.")
        log.info("%s: took %.3f%% (%s) out of rows %s", tariff_key, t.tax_rate * 100, t.tax, list(t.rateacuity_rates))
    return df, notes


# Decimal places kept in a row with a revenue tax taken out. No tariff prints
# this figure, so it is not rounded to tariff precision.
_EMBEDDED_REVENUE_TAX_DECIMALS = 8


@dataclass(frozen=True)
class FetchConfigs:
    """The optional config files next to rateacuity_tariffs.yaml, loaded."""

    baseline_excess_sources: dict[str, BaselineExcessChargeSource]
    rate_corrections: list[RateCorrection]
    tax_rows: list[TaxRow]
    embedded_revenue_taxes: list[EmbeddedRevenueTax] = dataclass_field(default_factory=list)


def load_fetch_configs(
    yaml_path: Path,
    utilities_config: dict[str, dict[str, str]],
    *,
    path_baseline_excess_yaml: Path | None = None,
    path_rate_corrections_yaml: Path | None = None,
    path_tax_rows_yaml: Path | None = None,
) -> FetchConfigs:
    """Load the optional config files, each from next to ``yaml_path`` unless a path is given."""
    all_tariff_keys = {key for tariff_map in utilities_config.values() for key in tariff_map}
    if path_baseline_excess_yaml is None:
        path_baseline_excess_yaml = yaml_path.parent / BASELINE_EXCESS_CONFIG_FILENAME
    baseline_excess_sources = load_baseline_excess_config(path_baseline_excess_yaml, all_tariff_keys)
    if path_rate_corrections_yaml is None:
        path_rate_corrections_yaml = yaml_path.parent / RATE_CORRECTIONS_CONFIG_FILENAME
    rate_corrections = load_rate_corrections(path_rate_corrections_yaml, all_tariff_keys)
    if path_tax_rows_yaml is None:
        path_tax_rows_yaml = yaml_path.parent / TAX_ROWS_CONFIG_FILENAME
    tax_rows = load_tax_rows(path_tax_rows_yaml, all_tariff_keys | _sibling_config_tariff_keys(yaml_path))
    if tax_rows:
        log.info("Tax rows from %s: %d", path_tax_rows_yaml, len(tax_rows))
    path_embedded_yaml = yaml_path.parent / EMBEDDED_REVENUE_TAXES_CONFIG_FILENAME
    embedded_revenue_taxes = load_embedded_revenue_taxes(
        path_embedded_yaml, all_tariff_keys | _sibling_config_tariff_keys(yaml_path)
    )
    if embedded_revenue_taxes:
        log.info("Embedded revenue taxes from %s: %d", path_embedded_yaml, len(embedded_revenue_taxes))
    if rate_corrections:
        log.info("Rate corrections from %s: %d", path_rate_corrections_yaml, len(rate_corrections))
    if baseline_excess_sources:
        log.info(
            "Customer baseline excess charges from %s: %s",
            path_baseline_excess_yaml,
            {key: source.name for key, source in baseline_excess_sources.items()},
        )
    return FetchConfigs(baseline_excess_sources, rate_corrections, tax_rows, embedded_revenue_taxes)


def _sibling_config_tariff_keys(yaml_path: Path) -> set[str]:
    """Tariff keys of every rateacuity_tariffs*.yaml next to ``yaml_path``.

    A directory can hold more than one fetch config (Maryland fetches
    Chesapeake's phase 2 rates from a second one), and one tax_rows.yaml serves
    them all, so it may name keys of a config that is not the one being fetched.
    """
    keys: set[str] = set()
    for path in sorted(yaml_path.parent.glob("rateacuity_tariffs*.yaml")):
        _state, utilities = load_config(path)
        keys.update(key for tariff_map in utilities.values() for key in tariff_map)
    return keys


def _window_label(start_month: date) -> str:
    months = window_months(start_month)
    return f"{months[0]:%Y-%m} to {months[-1]:%Y-%m}"


def take_taxes_out(
    df: pl.DataFrame,
    *,
    tariff_key: str,
    utility_shortcode: str,
    configs: FetchConfigs,
) -> tuple[pl.DataFrame, list[Removal], list[str], list[str]]:
    """Take every tax out of a Rate Acuity report as fetched.

    Applies, in order: tax rows, the embedded sales tax and embedded revenue
    taxes. Returns the before-tax report, each fetched value paired with its
    before-tax value (for utils.validations.tax_removal), the notes on the tax
    rows and the notes on the revenue taxes.
    """
    as_fetched = df
    df, tax_notes = drop_tax_rows(df, configs.tax_rows, tariff_key)
    tax_rate = UTILITY_EMBEDDED_SALES_TAX_RATES.get(utility_shortcode)
    pre_tax_rate_names = UTILITY_PRE_TAX_RATE_NAMES.get(utility_shortcode, frozenset())
    if tax_rate is not None:
        log.info(
            "Dividing %.3f%% sales tax out of %s (rows already before tax: %s)",
            tax_rate * 100,
            tariff_key,
            sorted(pre_tax_rate_names) or "none",
        )
        df = remove_embedded_sales_tax(df, tax_rate, pre_tax_rate_names)
    df, revenue_tax_notes = remove_embedded_revenue_taxes(df, configs.embedded_revenue_taxes, tariff_key)
    removals = gas_report_removals(
        as_fetched,
        df,
        tariff_key=tariff_key,
        tax_rows=[
            (t.rateacuity_rate, t.rateacuity_rate_determinant) for t in configs.tax_rows if tariff_key in t.tariff_keys
        ],
        sales_tax=None if tax_rate is None else TaxInside(tax="sales tax", how=SALES, rate=tax_rate),
        rates_without_sales_tax=pre_tax_rate_names,
        revenue_taxes=[
            (TaxInside(tax=t.tax, how=REVENUE, rate=t.tax_rate), t.rateacuity_rates)
            for t in configs.embedded_revenue_taxes
            if tariff_key in t.tariff_keys
        ],
        sales_tax_decimals_per_month=_PRE_TAX_DECIMALS_PER_MONTH,
        sales_tax_decimals_per_unit=_PRE_TAX_DECIMALS_PER_UNIT,
        revenue_tax_decimals=_EMBEDDED_REVENUE_TAX_DECIMALS,
    )
    return df, removals, tax_notes, revenue_tax_notes


def build_tariff_item(
    df: pl.DataFrame,
    *,
    tariff_key: str,
    utility_shortcode: str,
    utility_name: str,
    schedule_name: str,
    start_month: date,
    apply_percentages: bool,
    configs: FetchConfigs,
) -> dict[str, object]:
    """Turn one Rate Acuity report, as fetched, into the tariff's URDB item.

    ``df`` has Rate Acuity's dated month columns for the 12 months starting at
    ``start_month``. Applies, in order: tax rows, the embedded sales tax, embedded
    revenue taxes, rate corrections and the customer baseline excess charge.
    Stops if a before-tax value, with the taxes put back, is not the fetched
    figure (utils.validations.tax_removal).
    """
    log.info("Converting %s to URDB...", tariff_key)
    df, removals, tax_notes, revenue_tax_notes = take_taxes_out(
        df, tariff_key=tariff_key, utility_shortcode=utility_shortcode, configs=configs
    )
    require_all_match(removals, f"{tariff_key}: tax removal")
    log.info("%s: %d before-tax value(s) give the fetched figure with the taxes put back", tariff_key, len(removals))
    tax_rate = UTILITY_EMBEDDED_SALES_TAX_RATES.get(utility_shortcode)
    df, correction_notes = apply_rate_corrections(df, configs.rate_corrections, tariff_key)
    baseline_excess_source = configs.baseline_excess_sources.get(tariff_key)
    baseline_excess_charge: BaselineExcessCharge | None = None
    if baseline_excess_source is not None:
        df, baseline_excess_charge = split_baseline_excess_charge(df, baseline_excess_source, tariff_key)
        log.info(
            "%s: %r is the customer baseline excess charge, billed in months %s",
            tariff_key,
            baseline_excess_source.name,
            list(baseline_excess_charge.charge_months),
        )
    df = relabel_month_columns(df, start_month)
    hd = HistoryData(df)
    validation_errors = hd.validate_rows()
    if validation_errors:
        for err in validation_errors:
            log.warning("Validation: %s", err.row)
    rows = list(hd.rows())
    pct_columns = _get_percentage_columns(rows)
    apply_pct = apply_percentages and bool(pct_columns)
    urdb = build_urdb(rows, apply_pct)
    notes: list[str] = [f"Monthly rates for {_window_label(start_month)}, each month in its calendar-month period."]
    notes.extend(tax_notes)
    if tax_rate is not None:
        notes.append(f"Rates are before sales tax: {tax_rate:.3%} divided out of the Rate Acuity figures.")
    notes.extend(revenue_tax_notes)
    notes.extend(correction_notes)
    if baseline_excess_charge is not None:
        notes.append(
            f"The {baseline_excess_charge.name} is not in the volumetric rates: it is billed on "
            f"each customer's use above their own baseline ({BASELINE_EXCESS_CHARGE_KEY})."
        )
    urdb["utility"] = utility_name
    urdb["name"] = schedule_name
    urdb["description"] = " ".join(notes)
    item: dict[str, object] = dict(urdb)
    if baseline_excess_charge is not None:
        item[BASELINE_EXCESS_CHARGE_KEY] = baseline_excess_charge.to_tariff_entry()
    return item


def fetch_gas_urdb(
    yaml_path: Path,
    output_dir: Path,
    *,
    start_month: date = date(2025, 1, 1),
    apply_percentages: bool = False,
    path_baseline_excess_yaml: Path | None = None,
    path_rate_corrections_yaml: Path | None = None,
    path_tax_rows_yaml: Path | None = None,
) -> None:
    """Load YAML config and fetch all listed gas tariffs; write <tariff_key>.json to output_dir.

    Each tariff holds the rates of the 12 months starting at start_month, one
    URDB period per calendar month. The raw CSV keeps Rate Acuity's dates.

    path_baseline_excess_yaml defaults to customer_baseline_excess_charges.yaml,
    path_rate_corrections_yaml to rate_corrections.yaml and path_tax_rows_yaml
    to tax_rows.yaml, all next to yaml_path; none need exist.
    """
    months = window_months(start_month)
    check_month_not_after_current(months[-1], what=f"The 12-month window starting {months[0]:%Y-%m}")
    log.info("Rate window: %s", _window_label(start_month))
    log.info("Loading config from %s", yaml_path)
    state_upper, utilities_config = load_config(yaml_path)
    total_tariffs = sum(len(m) for m in utilities_config.values())
    log.info(
        "Config: state=%s, %d utilit(ies), %d tariff(s) to fetch",
        state_upper,
        len(utilities_config),
        total_tariffs,
    )
    valid_std = get_utilities_for_state(state_upper, "gas")
    configs = load_fetch_configs(
        yaml_path,
        utilities_config,
        path_baseline_excess_yaml=path_baseline_excess_yaml,
        path_rate_corrections_yaml=path_rate_corrections_yaml,
        path_tax_rows_yaml=path_tax_rows_yaml,
    )

    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    written: list[tuple[str, Path]] = []

    username, password = _get_rateacuity_credentials()
    log.info("Logging in to Rate Acuity and opening gas history...")

    with create_context() as context:
        scraping_state = LoginState(context).login(username, password).gas().history().select_state(state_upper)
        dropdown_utilities = [u for u in scraping_state.get_utilities() if u]
        log.info(
            "Selected state %s; found %d utilit(ies) in dropdown",
            state_upper,
            len(dropdown_utilities),
        )

        for utility_shortcode, tariff_map in utilities_config.items():
            if utility_shortcode not in valid_std:
                raise ValueError(
                    f"Utility {utility_shortcode!r} in YAML is not a gas utility for {state_upper}. "
                    f"Valid std_names: {valid_std}"
                )
            log.info("Looking up utility %r -> Rate Acuity name...", utility_shortcode)
            selected_utility = _resolve_utility(state_upper, dropdown_utilities, utility_shortcode)
            log.info("Utility %r: selected %r", utility_shortcode, selected_utility)
            try:
                scraping_state = scraping_state.select_utility(selected_utility)
            except ValueError as e:
                _reraise_with_formatted_options(e)
            all_schedules = [
                s
                for s in scraping_state.get_schedules()  # ty: ignore[unresolved-attribute]
                if s
            ]
            schedule_names = list(tariff_map.values())
            log.info(
                "Utility %r: found %d schedule(s) in dropdown; validating %d tariff(s) from YAML",
                utility_shortcode,
                len(all_schedules),
                len(tariff_map),
            )

            # Validate all schedule names exist before downloading any for this utility.
            missing = [s for s in schedule_names if s not in all_schedules]
            if missing:
                matched = [s for s in schedule_names if s in all_schedules]
                lines = [
                    f"Some schedule names in YAML are not in the Rate Acuity list for {selected_utility!r}.",
                    "",
                    "Matched (will fetch):",
                    *([f"  - {s!r}" for s in matched] if matched else ["  (none)"]),
                    "",
                    "Not found (update rateacuity_tariffs.yaml to match the Schedules currently available on Rate Acuity):",
                    *[f"  - {s!r}" for s in missing],
                    "",
                    "Schedules currently available for this utility (alphabetical):",
                    *[f"  - {s!r}" for s in sorted(all_schedules)],
                ]
                raise ValueError("\n".join(lines))

            for idx, (tariff_key, schedule_name) in enumerate(tariff_map.items(), 1):
                log.info(
                    "Downloading tariff %d/%d for %r: %s -> %s",
                    idx,
                    len(tariff_map),
                    utility_shortcode,
                    schedule_name,
                    tariff_key,
                )
                report = (
                    scraping_state.select_schedule(schedule_name)  # ty: ignore[unresolved-attribute]
                    .set_enddate(months[-1])
                    .set_number_of_comparisons(12)
                    .set_frequency(1)
                )
                for attempt in range(3):
                    try:
                        df = report.as_dataframe(timeout=60)
                        break
                    except StopIteration:
                        if attempt < 2:
                            log.warning(
                                "Download timeout for %s (attempt %d/3), retrying in 5s...",
                                tariff_key,
                                attempt + 1,
                            )
                            time.sleep(5)
                        else:
                            raise RuntimeError(
                                f"Excel download failed after 3 attempts for '{schedule_name}' "
                                f"(tariff_key={tariff_key}). RateAcuity may be unresponsive."
                            ) from None
                csv_path = output_dir / f"{tariff_key}.csv"
                if csv_path.exists():
                    log.info("Overwriting existing %s", csv_path)
                df.write_csv(csv_path)
                log.info("Wrote raw CSV %s", csv_path)
                item = build_tariff_item(
                    df,
                    tariff_key=tariff_key,
                    utility_shortcode=utility_shortcode,
                    utility_name=selected_utility,
                    schedule_name=schedule_name,
                    start_month=start_month,
                    apply_percentages=apply_percentages,
                    configs=configs,
                )
                out_path = output_dir / f"{tariff_key}.json"
                if out_path.exists():
                    log.info("Overwriting existing %s", out_path)
                out_path.write_text(json.dumps({"items": [item]}, indent=2) + "\n")
                written.append((tariff_key, out_path))
                log.info("Wrote %s -> %s", tariff_key, out_path)

                # After this schedule: if more schedules for this utility, return to schedule dropdown;
                # if last schedule for this utility, return to state-only so next utility sees utility dropdown.
                scraping_state = report.back_to_selections().history().select_state(state_upper)
                if idx < len(tariff_map):
                    scraping_state = scraping_state.select_utility(selected_utility)

    log.info("Done: wrote %d tariff file(s) to %s", len(written), output_dir)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    parser = argparse.ArgumentParser(
        description="Fetch gas tariffs from Rate Acuity using a state rateacuity_tariffs.yaml."
    )
    parser.add_argument(
        "yaml_path",
        type=Path,
        help="Path to rateacuity_tariffs.yaml (state + utility_shortcode -> tariff_key -> schedule name).",
    )
    parser.add_argument(
        "output_dir",
        type=Path,
        help="Output directory for <tariff_key>.json files (e.g. config/tariffs/gas).",
    )
    window = parser.add_mutually_exclusive_group()
    window.add_argument(
        "--year",
        type=int,
        help="Calendar year of rates; same as --start-month YEAR-01 (default: 2025)",
    )
    window.add_argument(
        "--start-month",
        type=parse_start_month,
        help="First month (YYYY-MM) of the 12-month rate window, e.g. 2025-07 for July 2025 to June 2026",
    )
    parser.add_argument(
        "--list-utilities",
        action="store_true",
        help="Ignore YAML; print Rate Acuity utility names for the state in YAML and exit.",
    )
    parser.add_argument(
        "--apply-percentages",
        action="store_true",
        help="Apply percentage columns when present (default: false)",
    )
    args = parser.parse_args()

    if args.list_utilities:
        state, _ = load_config(args.yaml_path)
        for u in list_utilities(state):
            print(u)
        return

    args.yaml_path = args.yaml_path.resolve()
    if not args.yaml_path.is_file():
        raise SystemExit(f"YAML file not found: {args.yaml_path}")

    start_month = args.start_month or date(args.year or 2025, 1, 1)
    fetch_gas_urdb(
        args.yaml_path,
        args.output_dir,
        start_month=start_month,
        apply_percentages=args.apply_percentages,
    )


if __name__ == "__main__":
    main()
