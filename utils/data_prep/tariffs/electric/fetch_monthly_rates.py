#!/usr/bin/env python3
"""Fetch monthly volumetric rates for all classified charges and write to YAML.

For a given utility and month range, calls Genability Get Tariff with effectiveOn
per month and lookupVariableRates=true, matches CONSUMPTION_BASED rates to entries
in the topup charge list (all decisions), resolves day-weighted rates per month,
and writes a YAML with every charge labeled by its decision.

Rider fallback: populateRates=true on the base tariff doesn't always resolve
rider-sourced rates (EV Make Ready, VDER, Arrears, etc.).  When classified
tariffRateIds are missing from the base response and have a ``rider_id`` in
the charge list, the script fetches the rider tariff directly to get the rate.

Zone-specific delivery rates (e.g. ConEd zones H/I/J, NatGrid zones) that have
multiple tariffRateIds for the same master_charge will be day-weighted and
deduplicated.

Discovery mode (--discover): enumerate all active rates for a masterTariffId at
a given effective date and write a rump charge_decisions JSON with expanded
schema but no decision labels.  This is the first step in (re)building
charge_decisions from scratch -- the output needs human review to fill in
``decision``, ``master_charge``, and ``master_type``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from collections import defaultdict
from collections.abc import Collection
from dataclasses import dataclass
from datetime import date, datetime
from itertools import pairwise
from pathlib import Path

import requests
import yaml
from dotenv import load_dotenv

from utils.data_prep.tariffs.fetch_dates import check_month_not_after_current
from utils.taxes import REVENUE, SALES, TaxInside, to_decimal
from utils.validations.tax_removal import Removal, TaxRemovalError, comparison_precision, require_all_match

log = logging.getLogger(__name__)

# Utility shortcode (scenario YAML) -> Genability masterTariffId
UTILITY_MASTER_TARIFF_IDS: dict[str, int] = {
    "coned": 809,
    "psegli": 3439408,
    "rge": 2001956,
    "nyseg": 80701,
    "nimo": 803,
    "or": 81134,
    "cenhud": 85880,
    "rie": 859,
    "bge": 674,
    "pepco": 832,
    "ct_eversource": 614,  # Genability masterTariffId (EIA 4176 / historical CL&P), Rate 1 (Residential, DEFAULT)
    "ct_eversource_elecheat": 616,  # Rate 5, Residential Electric Heating Service (ALTERNATIVE, tariff_code "5"), lse_id 2250
    "ct_eversource_tou": 615,  # Rate 7, Residential Time-of-Day Electric Service (ALTERNATIVE, tariff_code "7"), lse_id 2250
    "ct_ui": 3153052,  # Genability masterTariffId (EIA 19497 / United Illuminating)
    "pseg": 577,  # NJ PSE&G Rate Schedule RS (Residential, DEFAULT), EIA 15477, lse_id 918. Not PSEG-LI (psegli).
}


@dataclass(frozen=True)
class EmbeddedRevenueTax:
    """A tax on the utility's revenue that is inside some of its rates, with no line."""

    rate: float
    # Keys of the charges that carry it, as written in the monthly-rate file
    # (the slug of the charge's master_charge, e.g. "customer_charge").
    charges: frozenset[str]


# Utilities whose rates in Arcadia have a sales tax inside every rate. The
# platform does not model taxes, and a tax that is part of each rate cannot be
# dropped with an exclude_* decision, so the fetch divides it out. See
# context/methods/data_prep/tariffs/charge_decisions.md ("Taxes").
UTILITY_EMBEDDED_SALES_TAX_RATES: dict[str, float] = {
    # New Jersey Sales and Use Tax, 6.625% since 2018-01-01. PSE&G's tariff
    # prints each rate before and including SUT; Arcadia carries the latter.
    "pseg": 0.06625,
}

# Utilities whose rates carry a tax on the utility's revenue that the tariff
# does not print as a line. The utility pays the tax on what it bills, so a
# rate that includes it is rate_before_tax / (1 - tax rate), and the before-tax
# rate is rate * (1 - tax rate). Other utilities bill the same tax as a line
# (Pepco's 2.0408% Gross Receipts Tax is 0.02 / 0.98) and it is excluded there
# as a tax, so it is taken out here too. Only the charges a filed document shows
# the tax in are listed, by their key in the monthly-rate file. See
# context/methods/data_prep/tariffs/charge_decisions.md ("Taxes").
_CT_EVERSOURCE_GROSS_EARNINGS_TAX = EmbeddedRevenueTax(
    rate=0.068,
    charges=frozenset({"customer_charge", "core_delivery_rate", "electric_system_improvements_esi"}),
)
UTILITY_EMBEDDED_REVENUE_TAXES: dict[str, EmbeddedRevenueTax] = {
    # Maryland franchise tax, 2% of gross receipts (Tax-General 8-403(a)).
    # Base distribution: BGE's revenue conversion factor lists "Gross Receipts
    # Tax 2.0000%" (Case 9888, Frain Direct, Exhibit JCF-4E). Transmission:
    # Rider 1 prints the "Transm. Rate incl. GRT, PSC Assess." with "Gross
    # Receipts Tax (GRT) = 2% (Transmission only)". BGE's other riders do not
    # say and are left as fetched. See
    # context/decisions/2026_md_hp_rates/rates/md_taxes_left_out.md.
    "bge": EmbeddedRevenueTax(
        rate=0.02,
        charges=frozenset({"customer_charge", "core_delivery_rate", "transmission_rate_adjustment"}),
    ),
    # Connecticut gross earnings tax, 6.8% of residential distribution revenue.
    # Eversource's rate exhibit (PURA Docket 26-05-10, Exhibit CLP-RATES-2.4)
    # adds a "GET Adj. (6.8%)" to the customer charge and the distribution
    # charge only ($11.52 -> $12.36: 11.52 / 0.932), and Exh 2.1 takes GET out
    # of current-rate revenue from the customer charge, distribution, Electric
    # System Improvements and decoupling. Transmission and the other riders
    # have no GET adjustment. See
    # context/decisions/2026_ct_hp_rates/rates/ct_taxes_left_out.md.
    "ct_eversource": _CT_EVERSOURCE_GROSS_EARNINGS_TAX,
    "ct_eversource_elecheat": _CT_EVERSOURCE_GROSS_EARNINGS_TAX,
    "ct_eversource_tou": _CT_EVERSOURCE_GROSS_EARNINGS_TAX,
}

# Decimal places kept in a rate with a revenue tax taken out. No tariff prints
# this figure, so it is not rounded to tariff precision.
_REVENUE_TAX_DECIMALS = 8

# Decimal places tariff books print, by charge unit. Rounding the pre-tax rate
# to these places recovers the tariff's own pre-tax figure ($6.00 -> $5.63),
# because the taxed figure was itself rounded from it.
_PRE_TAX_DECIMALS: dict[str, int] = {"$/kWh": 6, "$/month": 2}


def _slug(s: str) -> str:
    """Lowercase, replace non-alphanumeric with underscore, collapse underscores."""
    s = s.lower().strip()
    s = re.sub(r"[^a-z0-9]+", "_", s)
    return re.sub(r"_+", "_", s).strip("_")


def _parse_iso(s: str) -> datetime:
    if not s:
        return datetime.min
    s = s.replace("T", " ")
    if "+" in s[10:]:
        s = s[: s.index("+", 10)]
    elif s.count("-") > 2:
        last_dash = s.rindex("-")
        if last_dash > 10:
            s = s[:last_dash]
    return datetime.fromisoformat(s.strip())


def _resolve_effective_rate(entries: list[dict], month_start: str, month_end: str) -> float | None:
    """Day-weighted average rate for the calendar month."""
    if len(entries) == 1:
        return entries[0]["rateAmount"]

    ms = datetime.fromisoformat(month_start)
    me = datetime.fromisoformat(month_end)
    total_days = (me - ms).days
    if total_days <= 0:
        return entries[0]["rateAmount"]

    weighted_sum = 0.0
    counted_days = 0
    for e in entries:
        amt = e["rateAmount"]
        if amt is None:
            continue
        e_from = _parse_iso(e["fromDateTime"])
        e_to = _parse_iso(e["toDateTime"])
        overlap_start = max(ms, e_from)
        overlap_end = min(me, e_to)
        overlap_days = max(0, (overlap_end - overlap_start).days)
        if overlap_days > 0:
            weighted_sum += amt * overlap_days
            counted_days += overlap_days

    if counted_days == 0:
        return entries[0]["rateAmount"]
    return weighted_sum / counted_days


def _match_charge_slug(
    api_trid: int,
    info: dict,
    trid_to_slug: dict[int, str],
    excluded_trids: Collection[int],
    vrk_to_slug: dict[str, str],
    name_to_slug: dict[str, str],
) -> str | None:
    """Map an API rate to an active charge slug: by tariffRateId, then variableRateKey, then name.

    A rate classified as excluded never falls through to the key/name match:
    riders reuse base-tariff names (e.g. Pepco's Rider ERR "Customer Charge")
    and would otherwise overwrite the base rate's monthly values.
    """
    slug = trid_to_slug.get(api_trid)
    if slug:
        return slug
    if api_trid in excluded_trids:
        return None
    vrk = info.get("variableRateKey")
    if vrk:
        slug = vrk_to_slug.get(vrk)
        if slug:
            return slug
    rn = (info.get("rateName") or "").lower().strip()
    if rn:
        return name_to_slug.get(rn)
    return None


def _zero_months_from(monthly_rates: dict[str, float], exclude_from: str) -> None:
    """Set every month at or after ``exclude_from`` (YYYY-MM) to 0.0, in place.

    For a charge whose decision holds only until a date: an Arcadia rate ID
    that changes meaning partway through the window, such as PSE&G's ZEC
    charge, which carries a refund of past collections from June 2026.
    """
    for month_key in monthly_rates:
        if month_key >= exclude_from:
            monthly_rates[month_key] = 0.0


def _remove_embedded_revenue_tax(rate: float, tax_rate: float) -> float:
    """Return ``rate`` before a tax of ``tax_rate`` on the utility's revenue."""
    return round(rate * (1.0 - tax_rate), _REVENUE_TAX_DECIMALS)


def _remove_embedded_tax(rate: float, tax_rate: float, charge_unit: str) -> float:
    """Return ``rate`` with a tax of ``tax_rate`` divided out, at tariff precision."""
    return round(rate / (1.0 + tax_rate), _PRE_TAX_DECIMALS.get(charge_unit, 10))


def _rate_series(info: dict) -> list[dict[str, float]]:
    """Return a charge's monthly-rate mappings: its own and one per band."""
    return [info["monthly_rates"]] + [b["monthly_rates"] for b in info["band_monthly_rates"] or []]


def monthly_rate_removals(
    as_fetched: dict[str, list[dict[str, float]]],
    charges_data: dict[str, dict],
    sales_tax_rate: float,
    revenue_tax: EmbeddedRevenueTax | None,
) -> list[Removal]:
    """Pair every monthly rate as fetched with its before-tax value, for utils.validations.tax_removal.

    ``as_fetched`` holds, for each key of ``charges_data``, the rate series
    (see :func:`_rate_series`) before any tax was taken out; ``charges_data``
    holds them after. Months zeroed by ``exclude_from`` are zero in both.
    """
    removals: list[Removal] = []
    for key, info in charges_data.items():
        unit = info["charge_unit"]
        taxes: list[TaxInside] = []
        kept = 12
        if revenue_tax is not None and _slug(info["master_charge"]) in revenue_tax.charges:
            taxes.append(TaxInside(tax="revenue tax inside the rate", how=REVENUE, rate=revenue_tax.rate))
            kept = _REVENUE_TAX_DECIMALS
        if sales_tax_rate:
            taxes.append(TaxInside(tax="sales tax inside the rate", how=SALES, rate=sales_tax_rate))
            kept = _PRE_TAX_DECIMALS.get(unit, 10)
        for n, (fetched_series, series) in enumerate(zip(as_fetched[key], _rate_series(info), strict=True)):
            band = f", band {n}" if n else ""
            for month_key, fetched in fetched_series.items():
                decimals, units_off = comparison_precision(fetched, at_least=2 if unit == "$/month" else 4, kept=kept)
                removals.append(
                    Removal(
                        label=f"{info['master_charge']}{band}, {month_key}",
                        as_filed=to_decimal(fetched),
                        before_tax=to_decimal(series[month_key]),
                        taxes=tuple(taxes),
                        decimals=decimals,
                        units_off=units_off,
                    )
                )
    return removals


_CORRECTION_SECTIONS = ("already_in_drr", "add_to_drr", "add_to_srr")
_CORRECTION_FIELDS = ("charge", "month", "arcadia_rate", "rate_segments", "reason", "sources")


def load_rate_corrections(path: Path, utility: str) -> list[dict]:
    """Read a utility's rate corrections file and check that every entry is complete.

    A corrections file replaces Arcadia's rate for one charge in one month with
    the rate the utility's tariff prints, where Arcadia has the rate wrong. Every
    entry must give the reason and at least one source.
    """
    with open(path) as f:
        data = yaml.safe_load(f) or {}
    if data.get("utility") != utility:
        raise ValueError(f"{path.name} is for utility {data.get('utility')!r}, not {utility!r}")
    corrections = data.get("corrections") or []
    for i, c in enumerate(corrections):
        missing = [k for k in _CORRECTION_FIELDS if not c.get(k) and c.get(k) != 0]
        if missing:
            raise ValueError(f"{path.name}: correction {i + 1} is missing {', '.join(missing)}")
        if not re.fullmatch(r"\d{4}-\d{2}", str(c["month"])):
            raise ValueError(f"{path.name}: correction {i + 1} month must be YYYY-MM, got {c['month']!r}")
    return corrections


def _day_weighted_month_rate(month: str, segments: list[dict]) -> float:
    """Day-weighted rate for ``month`` (YYYY-MM) from the rates in force during it.

    Each segment has ``from`` (YYYY-MM-DD, inside the month) and ``rate``, and
    runs until the next segment's ``from`` or the end of the month. The first
    segment starts on the 1st, so every day of the month has a rate. This is
    how the fetch weights a rate change inside a month.
    """
    year, mon = (int(x) for x in month.split("-"))
    month_start, month_end = (date.fromisoformat(d) for d in _month_range(year, mon))
    starts = [date.fromisoformat(str(seg["from"])) for seg in segments]
    if not starts or starts[0] != month_start:
        raise ValueError(f"{month}: the first rate segment must start on {month_start}")
    if any(b <= a for a, b in pairwise(starts)):
        raise ValueError(f"{month}: rate segments must be in date order, one per date")
    if starts[-1] >= month_end:
        raise ValueError(f"{month}: rate segment starting {starts[-1]} is after the month")
    ends = [*starts[1:], month_end]
    weighted = sum(
        (end - start).days * float(seg["rate"]) for start, end, seg in zip(starts, ends, segments, strict=True)
    )
    return weighted / (month_end - month_start).days


def apply_rate_corrections(out: dict, corrections: list[dict]) -> list[dict]:
    """Replace Arcadia's monthly rates in ``out`` with the corrections, in place.

    ``out`` is the grouped output of ``_build_grouped_output``, already before
    tax, and every correction rate is a before-tax tariff figure. Each
    correction names the rate Arcadia gave (``arcadia_rate``); if the fetched
    rate differs, Arcadia's data has changed and the correction stops the run
    for review instead of overwriting it. Months outside the fetched window
    are skipped. A correction applies to a flat charge, or, when it names a
    ``period`` (such as ``winter_on_peak``), to that period of a charge held
    by period. Tiered charges cannot be corrected. Returns the corrections
    applied, as recorded in the output.
    """
    applied: list[dict] = []
    for c in corrections:
        name, month = str(c["charge"]), str(c["month"])
        period = None if c.get("period") is None else str(c["period"])
        found = [
            out[sec]["charges"][name] for sec in _CORRECTION_SECTIONS if name in (out.get(sec) or {}).get("charges", {})
        ]
        if len(found) != 1:
            raise ValueError(f"Rate correction for {name!r}: found in {len(found)} sections, expected 1")
        charge = found[0]
        rates = charge.get("monthly_rates")
        if period is not None:
            if not isinstance(rates, dict) or not isinstance(rates.get(period), dict):
                raise ValueError(f"Rate correction for {name!r}: the charge has no period {period!r}")
            rates = rates[period]
            name = f"{name} [{period}]"
        if not isinstance(rates, dict) or not all(isinstance(v, (int, float)) for v in rates.values()):
            raise ValueError(
                f"Rate correction for {name!r}: only flat charges can be corrected, "
                "or one period of a charge held by period when the correction names the period"
            )
        if month not in rates:
            log.info("Rate correction for %s %s: month outside the window, skipped", name, month)
            continue
        expected = float(c["arcadia_rate"])
        if abs(rates[month] - expected) > 5e-7:
            raise ValueError(
                f"Rate correction for {name!r} {month}: Arcadia now gives {rates[month]}, not "
                f"{expected} as when the correction was written. Check whether Arcadia fixed "
                "its data, then update or remove the correction."
            )
        rate = round(
            _day_weighted_month_rate(month, c["rate_segments"]),
            _PRE_TAX_DECIMALS.get(charge.get("charge_unit", ""), 10),
        )
        log.info("Rate correction for %s %s: %s -> %s", name, month, expected, rate)
        rates[month] = rate
        record: dict = {"charge": str(c["charge"])}
        if period is not None:
            record["period"] = period
        applied.append({**record, "month": month, "arcadia_rate": expected, "rate": rate})
    return applied


def _month_range(year: int, month: int) -> tuple[str, str]:
    from_dt = f"{year}-{month:02d}-01"
    to_dt = f"{year + 1}-01-01" if month == 12 else f"{year}-{month + 1:02d}-01"
    return from_dt, to_dt


def _extract_season(r: dict) -> dict | None:
    """Extract season metadata from a Genability rate entry."""
    s = r.get("season")
    if not s or not isinstance(s, dict):
        return None
    return {
        "name": s.get("seasonName", ""),
        "from_month": s.get("seasonFromMonth"),
        "from_day": s.get("seasonFromDay"),
        "to_month": s.get("seasonToMonth"),
        "to_day": s.get("seasonToDay"),
    }


def _extract_tou(r: dict) -> dict | None:
    """Extract time-of-use metadata from a Genability rate entry."""
    tou = r.get("timeOfUse")
    if not tou or not isinstance(tou, dict):
        return None
    periods = tou.get("touPeriods", [])
    from_hour = periods[0].get("fromHour") if periods else None
    to_hour = periods[0].get("toHour") if periods else None
    from_dow = periods[0].get("fromDayOfWeek") if periods else None
    to_dow = periods[0].get("toDayOfWeek") if periods else None
    weekdays_only = from_dow == 0 and to_dow == 4 if from_dow is not None else None
    return {
        "name": tou.get("touName", ""),
        "type": tou.get("touType", ""),
        "from_hour": from_hour,
        "to_hour": to_hour,
        "weekdays_only": weekdays_only,
    }


def _signed_rate(band: dict) -> float | None:
    """Return the band's rateAmount with correct sign for credits.

    Genability uses two conventions for credits: either a natively negative
    ``rateAmount``, or a positive ``rateAmount`` with ``isCredit: true``.
    This helper normalises the second form so callers always get a signed value.
    """
    amt = band.get("rateAmount")
    if amt is not None and band.get("isCredit") and amt > 0:
        return -amt
    return amt


def _extract_bands(r: dict) -> list[dict]:
    """Extract all rate bands from a Genability rate entry."""
    return [
        {
            "rateAmount": _signed_rate(b),
            "consumptionUpperLimit": b.get("consumptionUpperLimit"),
            "rateSequenceNumber": b.get("rateSequenceNumber"),
        }
        for b in r.get("rateBands", [])
    ]


def _fetch_tariff_rates(
    base_url: str,
    auth: tuple[str, str],
    master_tariff_id: int,
    from_dt: str,
) -> tuple[dict[int, dict], set[int]]:
    """Fetch tariff with effectiveOn + lookupVariableRates.

    Returns (rate_map, unresolved_rider_ids) where rate_map is keyed by
    tariffRateId and unresolved_rider_ids lists the ``riderId`` values of
    rider placeholders that were NOT resolved into actual rate entries.

    Each rate_map entry includes season/TOU metadata and all rate bands
    (not just the first), so callers can handle tiered and seasonal rates.
    """
    resp = requests.get(
        f"{base_url}/rest/public/tariffs/{master_tariff_id}",
        auth=auth,
        params={
            "populateRates": "true",
            "effectiveOn": from_dt,
            "lookupVariableRates": "true",
        },
    )
    resp.raise_for_status()
    tariff = resp.json()["results"][0]

    rate_map: dict[int, dict] = {}
    placeholder_rider_ids: set[int] = set()
    resolved_rider_ids: set[int] = set()
    for r in tariff["rates"]:
        if r.get("riderId"):
            placeholder_rider_ids.add(r["riderId"])
            continue
        if r.get("riderTariffId"):
            resolved_rider_ids.add(r["riderTariffId"])
        trid = r["tariffRateId"]
        bands = r.get("rateBands", [])
        amt = _signed_rate(bands[0]) if bands else None
        if trid not in rate_map:
            rate_map[trid] = {
                "rateName": r["rateName"],
                "chargeType": r.get("chargeType"),
                "variableRateKey": r.get("variableRateKey"),
                "season": _extract_season(r),
                "timeOfUse": _extract_tou(r),
                "rateBands": _extract_bands(r),
                "entries": [],
            }
        rate_map[trid]["entries"].append(
            {
                "rateAmount": amt,
                "fromDateTime": r.get("fromDateTime", ""),
                "toDateTime": r.get("toDateTime", ""),
            }
        )
    unresolved = placeholder_rider_ids - resolved_rider_ids
    return rate_map, unresolved


# ---------------------------------------------------------------------------
# Discovery helpers
# ---------------------------------------------------------------------------


# Arcadia quantityKey -> the unit a QUANTITY charge is priced per.
_QUANTITY_KEY_UNITS: dict[str, str] = {
    # Installed solar capacity: New York's Customer Benefit Contribution.
    "systemSize": "$/kW",
}


def _derive_charge_unit(
    charge_type: str | None,
    charge_period: str | None,
    rate_unit: str | None = None,
    quantity_key: str | None = None,
) -> str:
    """Best-effort charge_unit from Genability chargeType, chargePeriod and the band's rateUnit.

    A QUANTITY charge is a percentage of the bill only when its bands say
    ``rateUnit: PERCENTAGE``. The rest are priced per unit of ``quantityKey``.
    """
    if charge_type == "CONSUMPTION_BASED":
        return "$/kWh"
    if charge_type == "FIXED_PRICE":
        if charge_period == "DAILY":
            return "$/day"
        return "$/month"
    if charge_type == "QUANTITY":
        if rate_unit == "PERCENTAGE":
            return "%"
        return _QUANTITY_KEY_UNITS.get(quantity_key or "", "unknown")
    if charge_type == "MINIMUM":
        return "$/month"
    return "unknown"


def _band_factor(band: dict) -> float | None:
    """The band's calculationFactor, or None when it has none or it is 1."""
    factor = band.get("calculationFactor")
    return None if factor is None or factor == 1 else factor


def _charged_rate(band: dict) -> float | None:
    """What a band charges per unit: the signed rateAmount times its calculationFactor.

    Arcadia bills ``rateAmount x calculationFactor x quantity``. Pepco's Gross
    Receipts Tax components carry the charge they tax as ``rateAmount`` ($8.44
    for the customer charge) and 0.020408 as the factor, so the tax is $0.17,
    not $8.44.
    """
    amount = _signed_rate(band)
    factor = _band_factor(band)
    if amount is None or factor is None:
        return amount
    return round(amount * factor, 8)


def _discovered_rate_fields(r: dict) -> dict:
    """charge_unit, sample_rate and (when the rate has one) calculation_factor, for discovery."""
    bands = r.get("rateBands", [])
    first = bands[0] if bands else {}
    fields: dict = {
        "charge_unit": _derive_charge_unit(
            r.get("chargeType"), r.get("chargePeriod"), first.get("rateUnit"), r.get("quantityKey")
        ),
        "sample_rate": _charged_rate(first) if bands else None,
    }
    factor = _band_factor(first)
    if factor is not None:
        fields["calculation_factor"] = factor
    return fields


def _discover_tariff_rates(
    base_url: str,
    auth: tuple[str, str],
    master_tariff_id: int,
    effective_date: str,
) -> tuple[dict[int, dict], set[int]]:
    """Fetch all rates for a tariff and return a rich map for discovery.

    Unlike ``_fetch_tariff_rates`` this includes placeholder entries
    (rider stubs with no resolved rate data) and captures extra fields
    (chargeClass, chargePeriod, rateGroupName, masterTariffRateId, etc.)
    needed for building a rump charge_decisions JSON.
    """
    resp = requests.get(
        f"{base_url}/rest/public/tariffs/{master_tariff_id}",
        auth=auth,
        params={
            "populateRates": "true",
            "effectiveOn": effective_date,
            "lookupVariableRates": "true",
            "fields": "ext",
        },
    )
    resp.raise_for_status()
    tariff = resp.json()["results"][0]

    discovered: dict[int, dict] = {}
    placeholder_rider_ids: set[int] = set()
    resolved_rider_ids: set[int] = set()

    for r in tariff["rates"]:
        trid = r["tariffRateId"]
        bands = r.get("rateBands", [])
        charge_type = r.get("chargeType")
        charge_period = r.get("chargePeriod")

        if r.get("riderId"):
            # Rider placeholder stub: the API returns both a resolved entry
            # (with actual rate data, tagged with riderTariffId) AND an
            # unresolved "- SC1" stub (tagged with riderId, no rate data)
            # for the same underlying charge.  We track the riderId so we
            # can fetch unresolved riders separately, but drop the stub
            # itself — including it would create duplicate entries in
            # charge_decisions that shadow the resolved versions.
            placeholder_rider_ids.add(r["riderId"])
            continue

        rider_tariff_id = r.get("riderTariffId")
        if rider_tariff_id:
            resolved_rider_ids.add(rider_tariff_id)

        any_credit = any(b.get("isCredit") for b in bands)
        source = "rider_resolved" if rider_tariff_id else "base_tariff"

        if trid not in discovered:
            discovered[trid] = {
                "rate_name": r.get("rateName"),
                "charge_type": charge_type,
                "charge_class": r.get("chargeClass"),
                "charge_period": charge_period,
                "variable_rate_key": r.get("variableRateKey"),
                "rate_group_name": r.get("rateGroupName"),
                "rider_tariff_id": rider_tariff_id,
                "master_tariff_rate_id": r.get("masterTariffRateId"),
                **_discovered_rate_fields(r),
                "is_credit": any_credit,
                "is_tiered": len(bands) > 1,
                "rate_bands": [
                    {
                        "rate_amount": _charged_rate(b),
                        "upper_limit": b.get("consumptionUpperLimit"),
                    }
                    for b in bands
                ],
                "season": _extract_season(r),
                "time_of_use": _extract_tou(r),
                "source": source,
            }

    unresolved = placeholder_rider_ids - resolved_rider_ids
    return discovered, unresolved


def _discover_rider_rates(
    base_url: str,
    auth: tuple[str, str],
    rider_id: int,
    effective_date: str,
) -> dict[int, dict]:
    """Fetch a rider tariff and return discovered entries."""
    resp = requests.get(
        f"{base_url}/rest/public/tariffs/{rider_id}",
        auth=auth,
        params={
            "populateRates": "true",
            "effectiveOn": effective_date,
            "lookupVariableRates": "true",
            "fields": "ext",
        },
    )
    resp.raise_for_status()
    tariff = resp.json()["results"][0]

    entries: dict[int, dict] = {}
    for r in tariff["rates"]:
        trid = r["tariffRateId"]
        if trid in entries:
            continue
        bands = r.get("rateBands", [])
        charge_type = r.get("chargeType")
        charge_period = r.get("chargePeriod")
        any_credit = any(b.get("isCredit") for b in bands)
        entries[trid] = {
            "rate_name": r.get("rateName"),
            "charge_type": charge_type,
            "charge_class": r.get("chargeClass"),
            "charge_period": charge_period,
            "variable_rate_key": r.get("variableRateKey"),
            "rate_group_name": r.get("rateGroupName"),
            "rider_tariff_id": rider_id,
            "master_tariff_rate_id": r.get("masterTariffRateId"),
            **_discovered_rate_fields(r),
            "is_credit": any_credit,
            "is_tiered": len(bands) > 1,
            "source": "rider_fetched",
        }
    return entries


# ---------------------------------------------------------------------------
# Output generation: decision-grouped YAML with rate_structure discriminator
# ---------------------------------------------------------------------------


def _collapse_redundant_bands(entries: list[dict]) -> None:
    """Collapse duplicate rate bands when a charge has no real tier structure.

    Genability sometimes models a flat-within-season charge as multi-band with
    repeated identical amounts (e.g. CT Rate 1 Generation Service: 5 bands at
    the same $/kWh with alternating null/800 upper limits). Emitting those as
    tiers produces a malformed tier list (an unlimited tier before a bounded
    one) even though the charge is flat within each season.

    Only collapses when *no* entry in the group varies rate across its bands.
    A single entry with genuinely differing bands (e.g. ConEd's summer
    250 kWh boundary) proves the tier structure is real, so the whole group is
    left untouched -- including sibling entries whose rates happen to be equal
    across tiers (ConEd's winter rate is the same above and below 250 kWh).

    Mutates entries in-place, and keeps a one-band ``band_monthly_rates`` so
    ``_determine_rate_structure`` still classifies the group as seasonal.
    """
    multi_band = [e for e in entries if len(e.get("band_monthly_rates") or []) > 1]
    if not multi_band:
        return

    def _bands_are_uniform(entry: dict) -> bool:
        bands = entry["band_monthly_rates"]
        first = bands[0].get("monthly_rates", {})
        return all(b.get("monthly_rates", {}) == first for b in bands[1:])

    if not all(_bands_are_uniform(e) for e in multi_band):
        return

    for e in multi_band:
        bands = e["band_monthly_rates"]
        log.warning(
            "Collapsing %d duplicate rate bands for %r (master_charge %r) — all "
            "bands carry identical rates, so this is not a real tier structure.",
            len(bands),
            e.get("rate_name", "?"),
            e.get("master_charge", "?"),
        )
        e["band_monthly_rates"] = [{"upper_limit": None, "monthly_rates": bands[0].get("monthly_rates", {})}]


def _determine_rate_structure(
    entries: list[dict],
) -> str:
    """Determine rate_structure from a group of per-trid entries.

    - seasonal_tou: any entry has TOU metadata
    - seasonal_tiered: any entry has season metadata AND multi-band rates
    - flat: everything else
    """
    has_tou = any(e.get("tou_meta") for e in entries)
    if has_tou:
        return "seasonal_tou"
    has_season = any(e.get("season_meta") for e in entries)
    # Only a surviving multi-band entry counts as a real tier structure.
    # _collapse_redundant_bands must run first: it reduces duplicate-band
    # charges (CT Rate 1 generation) to one band while leaving genuine tier
    # structures (ConEd's 250 kWh boundary) untouched. A seasonal charge with
    # no real tiers is expressed as flat month-keyed rates instead -- see
    # _build_flat_charge's season resolution.
    has_real_tiers = any(len(e.get("band_monthly_rates") or []) > 1 for e in entries)
    if has_season and has_real_tiers:
        return "seasonal_tiered"
    return "flat"


def _collect_seasons(entries: list[dict]) -> dict:
    """Extract unique season definitions from a group of entries."""
    seasons: dict[str, dict] = {}
    for e in entries:
        sm = e.get("season_meta")
        if sm and isinstance(sm, dict):
            name = sm.get("name", "").lower()
            if name and name not in seasons:
                seasons[name] = {
                    "from_month": sm.get("from_month"),
                    "from_day": sm.get("from_day"),
                    "to_month": sm.get("to_month"),
                    "to_day": sm.get("to_day"),
                }
    return seasons


def _collect_tou_periods(entries: list[dict]) -> dict:
    """Extract unique TOU period definitions from a group of entries."""
    periods: dict[str, dict] = {}
    for e in entries:
        tm = e.get("tou_meta")
        if tm and isinstance(tm, dict):
            ttype = (tm.get("type") or tm.get("name", "")).lower().replace("-", "_")
            if ttype and ttype not in periods:
                periods[ttype] = {
                    "name": tm.get("name", ""),
                    "from_hour": tm.get("from_hour"),
                    "to_hour": tm.get("to_hour"),
                    "weekdays_only": tm.get("weekdays_only"),
                }
    return periods


def _season_label(entry: dict) -> str:
    """Return the lowercase season name for an entry, or '' if none."""
    sm = entry.get("season_meta")
    if sm and isinstance(sm, dict):
        return (sm.get("name") or "").lower()
    return ""


def _tou_label(entry: dict) -> str:
    """Return a lowercase TOU type label for an entry, or '' if none."""
    tm = entry.get("tou_meta")
    if tm and isinstance(tm, dict):
        return (tm.get("type") or tm.get("name", "")).lower().replace("-", "_")
    return ""


def _sum_monthly_rates(existing: dict[str, float], incoming: dict[str, float]) -> dict[str, float]:
    """Sum two monthly-rate dicts month-by-month, rounded to 10 decimals like other monthly rates."""
    merged = dict(existing)
    for mo, val in incoming.items():
        merged[mo] = round(merged.get(mo, 0.0) + val, 10)
    return merged


def _season_contains_month(season_meta: dict, month: int) -> bool:
    """Whether a season's month window covers the given 1-indexed month.

    Handles windows that wrap the year end (e.g. winter Oct-May).
    """
    from_month = season_meta.get("from_month")
    to_month = season_meta.get("to_month")
    if from_month is None or to_month is None:
        return True
    if from_month <= to_month:
        return from_month <= month <= to_month
    return month >= from_month or month <= to_month


def _build_flat_charge(entries: list[dict]) -> dict:
    """Build a flat charge entry (single monthly_rates dict).

    If multiple entries share the same master_charge, they are additive
    (e.g. two components of the same conceptual charge). Sum them per
    month and warn when more than one entry contributes.

    When the entries span **different seasons**, they are not additive across
    seasons -- they are alternatives that each apply in their own months. The
    API returns a rate for every queried month regardless of whether that
    month is in the rate's season, so blindly summing would double-count
    (e.g. CT Rate 1 generation: a Jan-Jun rate and a Jul-Dec rate both
    resolve in all 12 months). Each month therefore takes only the entries
    whose season window covers it; entries with no season apply in all
    months. Because monthly_rates is already keyed by month, this preserves
    the seasonal shape without needing a seasonal rate_structure -- the
    downstream tariff builder re-derives period boundaries from the monthly
    series.
    """
    base = entries[0]
    if len(entries) == 1:
        return {
            "charge_unit": base["charge_unit"],
            "monthly_rates": base["monthly_rates"],
        }

    distinct_seasons = {_season_label(e) for e in entries if e.get("season_meta")}
    if len(distinct_seasons) > 1:
        log.warning(
            "Flat merge: %d entries for master_charge %r span seasons %s — "
            "selecting per month by season window, summing within each month.",
            len(entries),
            base.get("master_charge", "?"),
            sorted(distinct_seasons),
        )
        all_months = sorted({mo for e in entries for mo in e["monthly_rates"]})
        merged: dict[str, float] = {}
        for month_key in all_months:
            month_num = int(month_key.split("-")[1])
            for e in entries:
                season_meta = e.get("season_meta")
                if season_meta and not _season_contains_month(season_meta, month_num):
                    continue
                val = e["monthly_rates"].get(month_key)
                if val is not None:
                    merged[month_key] = merged.get(month_key, 0.0) + val
        return {"charge_unit": base["charge_unit"], "monthly_rates": merged}

    log.warning(
        "Flat merge: %d entries for master_charge %r — summing per month. "
        "If these should NOT be additive, give them different master_charges.",
        len(entries),
        base.get("master_charge", "?"),
    )
    merged = {}
    for e in entries:
        merged = _sum_monthly_rates(merged, e["monthly_rates"])
    return {"charge_unit": base["charge_unit"], "monthly_rates": merged}


def _build_seasonal_tiered_charge(entries: list[dict]) -> dict:
    """Build a seasonal-tiered charge entry.

    Entries are grouped by season; each has band_monthly_rates with
    per-tier monthly rates.  When multiple entries map to the same
    season slot (e.g. GSC + FMCC both tagged "winter"), their rates
    are summed month-by-month — consistent with the flat-merge rule
    that same master_charge = additive.

    Output shape:
        tiers: [{upper_limit_kwh, monthly_rates: {season: {month: rate}}}]
    """
    base = entries[0]
    bmr = base.get("band_monthly_rates") or []
    num_bands = max(len(e.get("band_monthly_rates") or []) for e in entries)

    # Detect whether multiple entries land in the same season (additive case)
    season_counts: dict[str, int] = {}
    for e in entries:
        s = _season_label(e) or "all"
        season_counts[s] = season_counts.get(s, 0) + 1
    has_collision = any(c > 1 for c in season_counts.values())
    if has_collision:
        log.warning(
            "Seasonal-tiered merge: %d entries for master_charge %r share a "
            "season slot — summing per month (same rule as flat merge).",
            len(entries),
            base.get("master_charge", "?"),
        )

    tiers: list[dict] = []
    for band_idx in range(num_bands):
        upper = None
        if band_idx < len(bmr) and bmr[band_idx].get("upper_limit") is not None:
            upper = bmr[band_idx]["upper_limit"]
        per_season: dict[str, dict] = {}
        for e in entries:
            season = _season_label(e) or "all"
            ebmr = e.get("band_monthly_rates") or []
            rates = ebmr[band_idx]["monthly_rates"] if band_idx < len(ebmr) else e["monthly_rates"]
            if season in per_season:
                per_season[season] = _sum_monthly_rates(per_season[season], rates)
            else:
                per_season[season] = dict(rates)
        tiers.append({"upper_limit_kwh": upper, "monthly_rates": per_season})

    return {"charge_unit": base["charge_unit"], "tiers": tiers}


def _tou_slot_label(entry: dict) -> str:
    """Return the '{season}_{tou}' slot label for an entry ('all' if neither)."""
    season = _season_label(entry) or "all"
    tou = _tou_label(entry) or "all"
    return f"{season}_{tou}" if season != "all" or tou != "all" else "all"


def _build_seasonal_tou_charge(entries: list[dict]) -> dict:
    """Build a seasonal-TOU charge entry.

    Entries represent different season x TOU combinations for the same
    conceptual charge. Two merge rules apply, both following from
    "same master_charge = additive":

    1. Entries landing in the same slot are summed month-by-month (e.g. two
       components both tagged summer/on-peak).
    2. Entries with **no** TOU period of their own are broadcast into every
       TOU slot. A non-TOU component of a TOU charge applies in all hours,
       so it must be added to each slot rather than emitted as a separate
       "all" key -- downstream (`_extract_tou_supply_monthly`) would treat a
       stray "all" inside a per-slot mapping as a phantom TOU slot and drop
       or mis-apply it. Example: CT Rate 7 splits Generation Service into
       on/off-peak while the FMCC Generation credit has no TOU split.

    Output shape:
        monthly_rates: {season_tou_label: {month: rate}}
    """
    base = entries[0]
    tou_entries = [e for e in entries if e.get("tou_meta")]
    non_tou_entries = [e for e in entries if not e.get("tou_meta")]

    per_period: dict[str, dict] = {}
    for e in tou_entries:
        label = _tou_slot_label(e)
        if label in per_period:
            log.warning(
                "Seasonal-TOU merge: master_charge %r has multiple entries in slot %r — summing per month.",
                base.get("master_charge", "?"),
                label,
            )
            per_period[label] = _sum_monthly_rates(per_period[label], e["monthly_rates"])
        else:
            per_period[label] = dict(e["monthly_rates"])

    for e in non_tou_entries:
        if not per_period:
            # No TOU slots in this group at all; keep a single unsplit series.
            label = _tou_slot_label(e)
            per_period[label] = _sum_monthly_rates(per_period.get(label, {}), e["monthly_rates"])
            continue
        log.warning(
            "Seasonal-TOU merge: %r (master_charge %r) has no TOU period — broadcasting it into all %d TOU slot(s).",
            e.get("rate_name", "?"),
            base.get("master_charge", "?"),
            len(per_period),
        )
        for label in per_period:
            per_period[label] = _sum_monthly_rates(per_period[label], e["monthly_rates"])

    return {"charge_unit": base["charge_unit"], "monthly_rates": per_period}


def _build_grouped_output(
    utility: str,
    master_tariff_id: int,
    start_month: str,
    end_month: str,
    charges_data: dict[str, dict],
    excluded_entries: dict[int, dict],
    embedded_sales_tax_removed: float = 0.0,
    embedded_revenue_tax_removed: EmbeddedRevenueTax | None = None,
) -> dict:
    """Build the decision-grouped YAML output structure.

    ``embedded_sales_tax_removed`` is recorded in the output when nonzero, and
    ``embedded_revenue_tax_removed`` when given; the rates in ``charges_data``
    must already be pre-tax.
    """

    # Group per-trid entries by (decision, master_charge)
    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for _s, info in charges_data.items():
        key = (info["decision"], info["master_charge"])
        groups[key].append(info)

    # Build per-decision sections
    decision_sections: dict[str, list[list[dict]]] = defaultdict(list)
    for (decision, _mc), entries in groups.items():
        decision_sections[decision].append(entries)

    result: dict = {
        "utility": utility,
        "master_tariff_id": master_tariff_id,
        "start_month": start_month,
        "end_month": end_month,
    }
    if embedded_sales_tax_removed:
        result["embedded_sales_tax_removed"] = embedded_sales_tax_removed
    if embedded_revenue_tax_removed is not None:
        result["embedded_revenue_tax_removed"] = {
            "rate": embedded_revenue_tax_removed.rate,
            "charges": sorted(embedded_revenue_tax_removed.charges),
        }

    for decision in ("add_to_drr", "add_to_srr", "already_in_drr"):
        entry_groups: list[list[dict]] = decision_sections.get(decision, [])
        if not entry_groups:
            result[decision] = {"rate_structure": "flat", "charges": {}}
            continue

        all_entries = [e for grp in entry_groups for e in grp]
        for grp in entry_groups:
            _collapse_redundant_bands(grp)
        rate_structure = _determine_rate_structure(all_entries)

        section: dict = {"rate_structure": rate_structure}
        if rate_structure != "flat":
            seasons = _collect_seasons(all_entries)
            if seasons:
                section["seasons"] = seasons
        if rate_structure == "seasonal_tou":
            tou_periods = _collect_tou_periods(all_entries)
            if tou_periods:
                section["tou_periods"] = tou_periods

        charges: dict[str, dict] = {}
        for grp in entry_groups:
            mc = grp[0]["master_charge"]
            slug = _slug(mc) or "charge"
            base_slug = slug
            idx = 0
            while slug in charges:
                idx += 1
                slug = f"{base_slug}_{idx}"

            has_season_or_tou = any(e.get("season_meta") or e.get("tou_meta") for e in grp)

            if rate_structure == "flat" or not has_season_or_tou:
                charges[slug] = _build_flat_charge(grp)
            elif rate_structure == "seasonal_tiered":
                charges[slug] = _build_seasonal_tiered_charge(grp)
            elif rate_structure == "seasonal_tou":
                charges[slug] = _build_seasonal_tou_charge(grp)

        section["charges"] = charges
        result[decision] = section

    # Excluded charges
    excluded_data: dict[str, dict] = {}
    for _trid, einfo in sorted(excluded_entries.items()):
        rn = einfo["rate_name"]
        slug_key = _slug(rn) if rn else f"excluded_{_trid}"
        base_key = slug_key
        idx = 0
        while slug_key in excluded_data:
            idx += 1
            slug_key = f"{base_key}_{idx}"
        excluded_data[slug_key] = {"decision": einfo["decision"]}
    result["excluded"] = excluded_data

    return result


def discover_charges(
    utility: str,
    effective_date: str,
    output: Path,
) -> None:
    """Discover all active rates and write a rump charge_decisions JSON."""
    load_dotenv(Path(__file__).resolve().parents[4] / ".env")
    app_id = os.environ.get("ARCADIA_APP_ID")
    app_key = os.environ.get("ARCADIA_APP_KEY")
    if not app_id or not app_key:
        raise SystemExit("ARCADIA_APP_ID and ARCADIA_APP_KEY must be set")
    auth = (app_id, app_key)
    base_url = "https://api.genability.com"

    utility = utility.lower()
    if utility not in UTILITY_MASTER_TARIFF_IDS:
        raise SystemExit(f"Unknown utility {utility!r}. Known: {sorted(UTILITY_MASTER_TARIFF_IDS)}")
    master_tariff_id = UTILITY_MASTER_TARIFF_IDS[utility]

    log.info(
        "Discovering charges for %s (masterTariffId=%d, effectiveOn=%s)",
        utility,
        master_tariff_id,
        effective_date,
    )

    discovered, unresolved_rider_ids = _discover_tariff_rates(base_url, auth, master_tariff_id, effective_date)
    log.info(
        "Base tariff: %d rate entries, %d unresolved rider(s)",
        len(discovered),
        len(unresolved_rider_ids),
    )

    for rid in sorted(unresolved_rider_ids):
        try:
            rider_entries = _discover_rider_rates(base_url, auth, rid, effective_date)
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else "?"
            log.warning("Rider %d returned %s; skipping", rid, status)
            continue
        time.sleep(0.2)
        for trid, entry in rider_entries.items():
            if trid not in discovered:
                discovered[trid] = entry
        log.info("  Rider %d: %d rate entries", rid, len(rider_entries))

    rump: dict[str, dict] = {}
    for trid in sorted(discovered):
        entry = discovered[trid]
        entry["decision"] = None
        entry["master_charge"] = None
        entry["master_type"] = None
        rump[str(trid)] = entry

    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "w") as f:
        json.dump(rump, f, indent=2, default=str)
        f.write("\n")

    log.info("Wrote %d entries to %s", len(rump), output)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    parser = argparse.ArgumentParser(
        description="Fetch monthly volumetric rates for all classified charges from Genability."
    )
    parser.add_argument("--utility", required=True, help="Utility shortcode (e.g. coned, rie)")
    parser.add_argument(
        "--discover",
        action="store_true",
        help="Discovery mode: enumerate all active rates and write a rump charge_decisions JSON.",
    )
    parser.add_argument(
        "--effective-date",
        metavar="YYYY-MM-DD",
        help="Effective date for discovery mode (e.g. 2025-01-01)",
    )
    parser.add_argument(
        "--start",
        metavar="YYYY-MM",
        help="Start month inclusive (e.g. 2025-01)",
    )
    parser.add_argument(
        "--end",
        metavar="YYYY-MM",
        help="End month inclusive (e.g. 2025-12)",
    )
    parser.add_argument(
        "--path-charge-list",
        type=Path,
        help="Path to <utility>_charge_decisions.json",
    )
    parser.add_argument(
        "--path-rate-corrections",
        type=Path,
        help=(
            "Optional <utility>_rate_corrections.yaml: before-tax tariff rates that replace "
            "Arcadia's rate for a charge in a given month, where Arcadia has it wrong"
        ),
    )
    parser.add_argument("--output", type=Path, required=True, help="Output path")
    args = parser.parse_args()

    if args.discover:
        if not args.effective_date:
            raise SystemExit("--effective-date is required when using --discover")
        discover_charges(args.utility, args.effective_date, args.output)
        return

    if not args.start or not args.end or not args.path_charge_list:
        raise SystemExit("--start, --end, and --path-charge-list are required in normal mode")

    start_parts = args.start.split("-")
    end_parts = args.end.split("-")
    if len(start_parts) != 2 or len(end_parts) != 2:
        raise SystemExit("--start and --end must be YYYY-MM")
    start_year, start_month = int(start_parts[0]), int(start_parts[1])
    end_year, end_month = int(end_parts[0]), int(end_parts[1])
    if (start_year, start_month) > (end_year, end_month):
        raise SystemExit("--start must be <= --end")
    check_month_not_after_current(date(end_year, end_month, 1), what="--end")

    load_dotenv(Path(__file__).resolve().parents[4] / ".env")
    app_id = os.environ.get("ARCADIA_APP_ID")
    app_key = os.environ.get("ARCADIA_APP_KEY")
    if not app_id or not app_key:
        raise SystemExit("ARCADIA_APP_ID and ARCADIA_APP_KEY must be set")
    auth = (app_id, app_key)
    base_url = "https://api.genability.com"

    utility = args.utility.lower()
    if utility not in UTILITY_MASTER_TARIFF_IDS:
        raise SystemExit(f"Unknown utility {args.utility!r}. Known: {sorted(UTILITY_MASTER_TARIFF_IDS)}")
    master_tariff_id = UTILITY_MASTER_TARIFF_IDS[utility]

    _ACTIVE_DECISIONS = {"add_to_drr", "add_to_srr", "already_in_drr"}

    with open(args.path_charge_list) as f:
        charge_list_raw = json.load(f)

    # Index ALL entries (active + excluded) for unrecognized-rate detection
    known_trids: set[int] = set()
    known_vrks: set[str] = set()
    known_names: set[str] = set()

    # Every charge must be classified before fetching rates. An unclassified
    # charge (missing/empty decision) is almost always an oversight after a
    # discovery run — catch it here rather than silently dropping the charge.
    missing_decision: list[str] = []
    for key, info in charge_list_raw.items():
        if not info.get("decision"):
            rn = (info.get("rate_name") or "").strip() or "<no rate_name>"
            missing_decision.append(f"{key} ({rn})")
    if missing_decision:
        joined = "\n  ".join(missing_decision)
        raise SystemExit(
            f"{len(missing_decision)} charge(s) in {args.path_charge_list.name} "
            "have no decision. Every charge must be classified as one of "
            "add_to_drr / add_to_srr / already_in_drr / exclude_* before "
            f"fetching rates:\n  {joined}"
        )

    classified_charges: dict[int, dict] = {}
    excluded_entries: dict[int, dict] = {}
    rider_ids_for_trid: dict[int, int] = {}
    for key, info in charge_list_raw.items():
        decision = info.get("decision")
        if not decision:
            continue
        try:
            trid = int(key)
        except ValueError:
            continue
        known_trids.add(trid)
        if info.get("variableRateKey"):
            known_vrks.add(info["variableRateKey"])
        if info.get("variable_rate_key"):
            known_vrks.add(info["variable_rate_key"])
        for field in ("rate_name", "master_charge"):
            val = info.get(field, "")
            if val:
                known_names.add(val.lower().strip())

        if decision in _ACTIVE_DECISIONS:
            classified_charges[trid] = {
                "master_charge": info.get("master_charge", ""),
                "variableRateKey": info.get("variableRateKey") or info.get("variable_rate_key"),
                "rate_name": info.get("rate_name"),
                "decision": decision,
                "charge_unit": info.get("charge_unit"),
                "is_tiered": info.get("is_tiered", False),
                "rate_bands": info.get("rate_bands", []),
                "season": info.get("season"),
                "time_of_use": info.get("time_of_use"),
                "exclude_from": info.get("exclude_from"),
            }
            rider_tid = info.get("rider_id") or info.get("rider_tariff_id")
            if rider_tid:
                rider_ids_for_trid[trid] = int(rider_tid)
        else:
            excluded_entries[trid] = {
                "rate_name": (info.get("rate_name") or "").strip(),
                "decision": decision,
            }

    if not classified_charges:
        raise SystemExit(f"No active charges in {args.path_charge_list}.")

    # Each active trid gets its own slug (allows seasonal variants to coexist)
    slug_to_charge: dict[str, tuple[int, str]] = {}
    for trid, info in classified_charges.items():
        mc = info["master_charge"]
        base_slug = _slug(mc) or f"charge_{trid}"
        slug = base_slug
        idx = 0
        while slug in slug_to_charge:
            idx += 1
            slug = f"{base_slug}_{idx}"
        slug_to_charge[slug] = (trid, mc)

    trid_to_slug: dict[int, str] = {}
    vrk_to_slug: dict[str, str] = {}
    name_candidates: dict[str, list[str]] = {}
    for slug, (trid, _) in slug_to_charge.items():
        trid_to_slug[trid] = slug
        vrk = classified_charges[trid].get("variableRateKey")
        if vrk:
            vrk_to_slug[vrk] = slug
        rn = classified_charges[trid].get("rate_name")
        if rn and not vrk:
            name_candidates.setdefault(rn.lower().strip(), []).append(slug)
    name_to_slug: dict[str, str] = {rn: slugs[0] for rn, slugs in name_candidates.items() if len(slugs) == 1}

    unrecognized_rates: dict[tuple[str], set[str]] = defaultdict(set)

    # Per-trid tracking: monthly_rates (bands[0]) plus per-band rates for tiered
    charges_data: dict[str, dict] = {}
    for slug, (trid, mc) in slug_to_charge.items():
        ci = classified_charges[trid]
        cu = ci.get("charge_unit") or "$/kWh"
        entry: dict = {
            "tariff_rate_id": trid,
            "master_charge": mc,
            "rate_name": ci.get("rate_name", ""),
            "decision": ci["decision"],
            "charge_unit": cu,
            "monthly_rates": {},
            "band_monthly_rates": None,
            "season_meta": ci.get("season"),
            "tou_meta": ci.get("time_of_use"),
            "exclude_from": ci.get("exclude_from"),
        }
        if ci.get("is_tiered") and ci.get("rate_bands"):
            entry["band_monthly_rates"] = [
                {"upper_limit": b.get("upper_limit"), "monthly_rates": {}} for b in ci["rate_bands"]
            ]
        charges_data[slug] = entry

    rider_id_to_slug: dict[int, str] = {}
    for trid, rid in rider_ids_for_trid.items():
        slug = trid_to_slug.get(trid)
        if slug and rid not in rider_id_to_slug:
            rider_id_to_slug[rid] = slug
    rider_ids_needed_set = set(rider_id_to_slug.keys())

    # -----------------------------------------------------------------------
    # Monthly fetch loop
    # -----------------------------------------------------------------------
    cur_year, cur_month = start_year, start_month
    first_month = True
    while (cur_year, cur_month) <= (end_year, end_month):
        from_dt, to_dt = _month_range(cur_year, cur_month)
        month_key = from_dt[:7]
        rate_map, unresolved_riders = _fetch_tariff_rates(base_url, auth, master_tariff_id, from_dt)

        # --- Match API entries to charge_decisions ---
        def _match_slug(api_trid: int, info: dict) -> str | None:
            return _match_charge_slug(api_trid, info, trid_to_slug, excluded_entries.keys(), vrk_to_slug, name_to_slug)

        for api_trid, info in rate_map.items():
            if info.get("chargeType") != "CONSUMPTION_BASED":
                continue
            slug = _match_slug(api_trid, info)
            if not slug:
                continue
            resolved = _resolve_effective_rate(info["entries"], from_dt, to_dt)
            if resolved is not None:
                charges_data[slug]["monthly_rates"][month_key] = round(resolved, 10)
            # For tiered entries, capture all band rates
            bmr = charges_data[slug]["band_monthly_rates"]
            if bmr is not None:
                api_bands = info.get("rateBands", [])
                for band_idx, band in enumerate(api_bands):
                    if band_idx < len(bmr):
                        rate = band.get("rateAmount")
                        if rate is not None:
                            bmr[band_idx]["monthly_rates"][month_key] = round(rate, 10)
            # On first API call, capture season/TOU metadata from the live
            # response (enriches whatever was in charge_decisions).
            if first_month:
                cd = charges_data[slug]
                if cd["season_meta"] is None and info.get("season"):
                    cd["season_meta"] = info["season"]
                if cd["tou_meta"] is None and info.get("timeOfUse"):
                    cd["tou_meta"] = info["timeOfUse"]

        # --- Fixed per-customer charges ($/day or $/month) ---
        for api_trid, info in rate_map.items():
            if info.get("chargeType") == "CONSUMPTION_BASED":
                continue
            slug = _match_slug(api_trid, info)
            if not slug:
                continue
            cu = charges_data.get(slug, {}).get("charge_unit")
            if cu not in ("$/day", "$/month"):
                continue
            resolved = _resolve_effective_rate(info["entries"], from_dt, to_dt)
            if resolved is not None:
                charges_data[slug]["monthly_rates"][month_key] = round(resolved, 10)

        # --- Check for CONSUMPTION_BASED rates the charge map doesn't know about ---
        for api_trid, info in rate_map.items():
            if info.get("chargeType") != "CONSUMPTION_BASED":
                continue
            if api_trid in known_trids:
                continue
            vrk = info.get("variableRateKey") or ""
            if vrk and vrk in known_vrks:
                continue
            rn = (info.get("rateName") or "").lower().strip()
            if rn and rn in known_names:
                continue
            unrecognized_rates[(info.get("rateName", "?"),)].add(month_key)

        # --- Rider fallback for slugs not populated by the base tariff ---
        riders_to_fetch = unresolved_riders & rider_ids_needed_set
        # A charge list built across tariff versions has one tariffRateId per
        # rider version, all under the same master_charge. When the base tariff
        # already resolved one version's rate this month, fetching an older
        # version's rider returns the current rate again, and the two are summed.
        resolved_by_base = {
            (cd["decision"], cd["master_charge"]) for cd in charges_data.values() if month_key in cd["monthly_rates"]
        }
        fetched_count = 0
        for rid in riders_to_fetch:
            slug = rider_id_to_slug[rid]
            if month_key in charges_data[slug]["monthly_rates"]:
                continue
            if (charges_data[slug]["decision"], charges_data[slug]["master_charge"]) in resolved_by_base:
                continue
            try:
                rider_rates, _ = _fetch_tariff_rates(base_url, auth, rid, from_dt)
            except requests.HTTPError as exc:
                if first_month:
                    status = exc.response.status_code if exc.response is not None else "?"
                    log.warning("Rider %d returned %s; skipping", rid, status)
                continue
            time.sleep(0.2)
            fetched_count += 1
            total = 0.0
            found = False
            for _trid, info in rider_rates.items():
                if info.get("chargeType") != "CONSUMPTION_BASED":
                    continue
                resolved = _resolve_effective_rate(info["entries"], from_dt, to_dt)
                if resolved is not None:
                    total += resolved
                    found = True
            if found:
                charges_data[slug]["monthly_rates"][month_key] = round(total, 10)

        if first_month and fetched_count:
            log.info(
                "Rider fallback: %d rider(s) fetched for unresolved rate(s)",
                fetched_count,
            )

        time.sleep(0.3)
        first_month = False
        cur_month += 1
        if cur_month > 12:
            cur_month = 1
            cur_year += 1

    if unrecognized_rates:
        log.warning(
            "Charge list may be stale: %d CONSUMPTION_BASED rate(s) in the API "
            "response are not in %s (under any decision). These could be charges "
            "added after the snapshot the charge list was built from:",
            len(unrecognized_rates),
            args.path_charge_list.name,
        )
        for (name,), months in sorted(unrecognized_rates.items()):
            log.warning(
                "  %s — seen in %d month(s): %s",
                name,
                len(months),
                ", ".join(sorted(months)),
            )

    # Fill missing months with 0.0 for active entries that the API returned
    # no rate data for.
    all_months: list[str] = []
    y, m = start_year, start_month
    while (y, m) <= (end_year, end_month):
        all_months.append(f"{y}-{m:02d}")
        m += 1
        if m > 12:
            m, y = 1, y + 1

    for info in charges_data.values():
        if not info["monthly_rates"]:
            info["monthly_rates"] = dict.fromkeys(all_months, 0.0)
        if info["band_monthly_rates"]:
            for band in info["band_monthly_rates"]:
                if not band["monthly_rates"]:
                    band["monthly_rates"] = dict.fromkeys(all_months, 0.0)

    # A charge list entry may carry "exclude_from": "YYYY-MM" (with
    # "exclude_from_reason"): its decision holds before that month only, and
    # later months are zeroed.
    for info in charges_data.values():
        exclude_from = info.get("exclude_from")
        if not exclude_from:
            continue
        if not re.fullmatch(r"\d{4}-\d{2}", str(exclude_from)):
            raise SystemExit(f"exclude_from must be YYYY-MM, got {exclude_from!r} for {info['master_charge']!r}")
        log.info("Zeroing %s from %s (exclude_from)", info["master_charge"], exclude_from)
        _zero_months_from(info["monthly_rates"], exclude_from)
        for band in info["band_monthly_rates"] or []:
            _zero_months_from(band["monthly_rates"], exclude_from)

    # Keep the rates as fetched, to check the tax removal against below.
    as_fetched = {key: [dict(series) for series in _rate_series(info)] for key, info in charges_data.items()}

    # Divide out a sales tax that is inside every rate, one tariff rate at a
    # time, before rates sharing a master charge are summed.
    tax_rate = UTILITY_EMBEDDED_SALES_TAX_RATES.get(utility, 0.0)
    if tax_rate:
        log.info("Removing embedded sales tax of %.3f%% from every rate", tax_rate * 100)
        for info in charges_data.values():
            unit = info["charge_unit"]
            series = [info["monthly_rates"]] + [b["monthly_rates"] for b in info["band_monthly_rates"] or []]
            for monthly_rates in series:
                for month_key, rate in monthly_rates.items():
                    monthly_rates[month_key] = _remove_embedded_tax(rate, tax_rate, unit)

    # Take a tax on the utility's revenue out of the charges that carry it.
    revenue_tax = UTILITY_EMBEDDED_REVENUE_TAXES.get(utility)
    if revenue_tax is not None:
        present = {_slug(info["master_charge"]) for info in charges_data.values()}
        missing = sorted(revenue_tax.charges - present)
        if missing:
            raise SystemExit(
                f"{utility}: charge(s) {missing} listed in UTILITY_EMBEDDED_REVENUE_TAXES are not in the "
                f"charge list (charges present: {sorted(present)})"
            )
        log.info("Removing embedded revenue tax of %.3f%% from %s", revenue_tax.rate * 100, sorted(revenue_tax.charges))
        for info in charges_data.values():
            if _slug(info["master_charge"]) not in revenue_tax.charges:
                continue
            series = [info["monthly_rates"]] + [b["monthly_rates"] for b in info["band_monthly_rates"] or []]
            for monthly_rates in series:
                for month_key, rate in monthly_rates.items():
                    monthly_rates[month_key] = _remove_embedded_revenue_tax(rate, revenue_tax.rate)

    # Put the taxes back into every before-tax rate; each must give the fetched figure.
    removals = monthly_rate_removals(as_fetched, charges_data, tax_rate, revenue_tax)
    try:
        require_all_match(removals, f"{utility}: tax removal")
    except TaxRemovalError as e:
        raise SystemExit(str(e)) from None
    if tax_rate or revenue_tax is not None:
        log.info("%d before-tax rate(s) give the fetched figure with the taxes put back", len(removals))

    # -----------------------------------------------------------------------
    # Build grouped YAML output
    # -----------------------------------------------------------------------
    out = _build_grouped_output(
        utility,
        master_tariff_id,
        args.start,
        args.end,
        charges_data,
        excluded_entries,
        embedded_sales_tax_removed=tax_rate,
        embedded_revenue_tax_removed=revenue_tax,
    )

    # Replace rates Arcadia has wrong with the tariff's figures, after tax
    # removal, and record what was replaced next to the window.
    if args.path_rate_corrections:
        applied = apply_rate_corrections(out, load_rate_corrections(args.path_rate_corrections, utility))
        if applied:
            items = list(out.items())
            at = next(i for i, (k, _v) in enumerate(items) if k in _CORRECTION_SECTIONS)
            out = dict([*items[:at], ("rate_corrections", applied), *items[at:]])

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with open(args.output, "w") as f:
        yaml.safe_dump(out, f, default_flow_style=False, sort_keys=False, allow_unicode=True)


if __name__ == "__main__":
    main()
