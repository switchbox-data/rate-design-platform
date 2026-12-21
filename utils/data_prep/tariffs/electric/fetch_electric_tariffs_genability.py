"""
Fetch electric tariffs from Genability/Arcadia using a state-specific YAML config.

Reads genability_tariffs.yaml (utility_shortcode -> tariff_key -> identifier). State is passed as an argument.
Resolves utility shortcodes to Arcadia LSE via EIA ID from utils/utility_codes.py.
Identifier can be:
  - "default" : residential default tariff (RESIDENTIAL + DEFAULT in Arcadia)
  - <integer> : masterTariffId (use that tariff)
  - "<name>"  : tariff name to match (first match in LSE's tariff list)

Takes an --effective-date (YYYY-MM-DD) that controls which tariff version you get —
all charges effective on that date will be included. Defaults to today (UTC).

Writes one <key>_<identifier>_<date>.json per entry (e.g. rie_default_2025-01-01.json)
to the output directory (Genability/Arcadia JSON).

With --urdb, also converts each tariff to URDB v7 JSON (delivery-only and delivery+supply
variants) using the tariff-fetch Arcadia-to-URDB converter. Taxes are left out of the URDB
JSON: every tariff holds before-tax rates (context/methods/data_prep/tariffs/charge_decisions.md,
"Taxes"). A rate is a tax if Arcadia classes it TAX or its name says so (see rate_is_a_tax).
A tax on the utility's revenue that is inside a rate, with no line of its own, is taken out of
the rates listed in EMBEDDED_REVENUE_TAXES.

A URDB value is a sum of Arcadia rates. With --urdb the rates behind each value are also
written, as <tariff_key>_components.yaml next to the Arcadia JSON (see tariff_components.py),
so each one can be compared with the tariff book. Where Arcadia has a rate wrong,
<tariff_key>_tariff_corrections.yaml in --path-corrections-dir replaces it with the rate the
tariff prints (see load_tariff_corrections).

Requires ARCADIA_APP_ID and ARCADIA_APP_KEY in the environment.
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# Compatibility patches for tariff_fetch.urdb.arcadia (must precede imports)
# ---------------------------------------------------------------------------
import sys
import types as _types

# Python 3.12+ removed xdrlib; tariff_fetch.urdb.arcadia.library imports
# xdrlib.ConversionError — stub it so the import chain works.
if "xdrlib" not in sys.modules:
    _xdrlib = _types.ModuleType("xdrlib")
    _xdrlib.ConversionError = type("ConversionError", (Exception,), {})  # ty: ignore[unresolved-attribute]
    sys.modules["xdrlib"] = _xdrlib

import argparse
import json
import logging
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

import yaml
from pydantic import TypeAdapter
from tariff_fetch.arcadia.api import ArcadiaSignalAPI
from tariff_fetch.arcadia.schema.common import RateChargeClass
from tariff_fetch.arcadia.schema.tariff import TariffExtended

# tariff-fetch 0.4.1 bug: fixedcharge.py has ``from t import Library, Scenario``
# which is a broken import. Patch the ``t`` module before importing build helpers.
from tariff_fetch.urdb.arcadia.library import Library as _Library
from tariff_fetch.urdb.arcadia.library import PropertyValue as _PropertyValue
from tariff_fetch.urdb.arcadia.scenario import Scenario as _Scenario

from utils.data_prep.tariffs.electric.tariff_components import (
    COMPONENTS_SUFFIX,
    ComponentLog,
    component_problems,
    tariff_components,
)
from utils.data_prep.tariffs.fetch_dates import check_date_not_after_today
from utils.utility_codes import get_utilities_for_state

if "t" not in sys.modules:
    _t_mod = _types.ModuleType("t")
    _t_mod.Library = _Library  # ty: ignore[unresolved-attribute]
    _t_mod.Scenario = _Scenario  # ty: ignore[unresolved-attribute]
    sys.modules["t"] = _t_mod

# ---------------------------------------------------------------------------
# Relax tariff-fetch Pydantic schemas
# ---------------------------------------------------------------------------
# The Arcadia API returns enum values and extra fields that tariff-fetch's
# strict schemas don't recognize (ONE_TIME charge period, SELL_EXPORT
# transaction type, NET_EXCESS charge class, SUPER_OFF_PEAK property period,
# edgePredominance, prorationRules).  Widen annotations and allow extras so
# rider-tariff fetches during URDB conversion don't fail validation.
#
# TypedDict inheritance copies parent annotations into child __annotations__,
# so patches must target the leaf classes Pydantic actually validates against.
from collections.abc import Mapping, Sequence
from typing import Annotated, Any, NotRequired

import tariff_fetch.urdb.arcadia.library as _lib_mod
from pydantic import BeforeValidator
from tariff_fetch.arcadia.schema import tariff as _tariff_schema
from tariff_fetch.arcadia.schema import tariffproperty as _prop_schema
from tariff_fetch.arcadia.schema import tariffrate as _rate_schema
from tariff_fetch.arcadia.schema import timeofuse as _tou_schema
from tariff_fetch.arcadia.schema.validators import comma_separated_str
from tariff_fetch.urdb.arcadia.energyschedule import build_energy_schedule
from tariff_fetch.urdb.arcadia.fixedcharge import build_fixed_charge
from tariff_fetch.urdb.arcadia.metadata import build_metadata

_relaxed_charge_class = NotRequired[Annotated[list[str], BeforeValidator(comma_separated_str)]]
for _cls in (_tariff_schema.TariffExtended, _tariff_schema.TariffStandard):
    _cls.__annotations__["charge_period"] = str

for _cls in (_rate_schema.TariffRateExtended, _rate_schema.TariffRateStandard):
    _cls.__annotations__["charge_period"] = str
    _cls.__annotations__["charge_class"] = _relaxed_charge_class

_rate_schema.TariffRateExtended.__annotations__["transaction_type"] = str
_prop_schema.TariffPropertyStandard.__annotations__["period"] = NotRequired[str]

for _cls in (_tou_schema.TimeOfUseExtended, _tou_schema.TimeOfUseStandard):
    _cls.__annotations__["tou_type"] = str

for _cls in (
    _tariff_schema.TariffExtended,
    _tariff_schema.TariffStandard,
    _tariff_schema.TariffMinimal,
    _rate_schema.TariffRateExtended,
    _rate_schema.TariffRateStandard,
    _rate_schema.TariffRateMinimal,
    _tou_schema.TimeOfUseExtended,
    _tou_schema.TimeOfUseStandard,
):
    _cls.__pydantic_config__ = {**_cls.__pydantic_config__, "extra": "allow"}  # ty: ignore[unresolved-attribute, invalid-assignment]

# ---------------------------------------------------------------------------
# Use direct GET /tariffs/{id} instead of paginated search for riders
# ---------------------------------------------------------------------------
# tariff-fetch's TariffLibrary._fetch_tariff uses iter_pages (search endpoint).
# For tariffs with many versions the search paginates past page 1, which our
# API key can't access (403).  The direct endpoint works and doesn't paginate.
import tariff_fetch.urdb.arcadia.energyschedule as _es_mod  # noqa: E402
import tariff_fetch.urdb.arcadia.fixedcharge as _fc_mod  # noqa: E402
import tariff_fetch.urdb.arcadia.rateutils as _ru_mod  # noqa: E402
from pydantic import TypeAdapter as _TypeAdapter  # noqa: E402
from tariff_fetch.arcadia.schema.tariffrate import (  # noqa: E402
    TariffRateExtended as _TariffRateExtended,
)
from tariff_fetch.urdb.arcadia.library import TariffLibrary as _TariffLibrary  # noqa: E402

_tariff_list_adapter = _TypeAdapter(list[_tariff_schema.TariffExtended])


_tariff_cache: dict[int, _tariff_schema.TariffExtended] = {}
_forbidden_tariff_ids: set[int] = set()


def _fetch_tariff_direct(self: _TariffLibrary, tariff_id: int) -> _tariff_schema.TariffExtended:
    if tariff_id in _forbidden_tariff_ids:
        raise PermissionError(f"403 cached for tariff {tariff_id}")
    if tariff_id in _tariff_cache:
        return _tariff_cache[tariff_id]
    try:
        raw = self.api._request(
            f"tariffs/{tariff_id}",
            fields="ext",
            populateProperties=True,
            populateRates=True,
        )
    except Exception as exc:
        if "403" in str(exc):
            _forbidden_tariff_ids.add(tariff_id)
            logging.getLogger(__name__).warning(
                "Rider tariff %d returned 403 — cached, will skip for remainder of run",
                tariff_id,
            )
        raise
    results = _tariff_list_adapter.validate_python(raw.get("results", []))
    if not results:
        from tariff_fetch.urdb.arcadia.exception import TariffNotFoundById

        raise TariffNotFoundById(tariff_id)
    _tariff_cache[tariff_id] = results[0]
    return results[0]


_TariffLibrary._fetch_tariff = _fetch_tariff_direct  # type: ignore[assignment]

# ---------------------------------------------------------------------------
# Taxes are left out of the URDB JSON
# ---------------------------------------------------------------------------
# The converter keeps a rate when one of its charge classes is wanted, and also
# when it has no charge class at all. Arcadia does not class every tax as TAX:
# Easton's and Hagerstown's franchise tax have no class, and Pepco's gross
# receipts tax components and Delivery Tax Surcharge are classed DISTRIBUTION
# or TRANSMISSION. So a tax is recognised by its name as well as its class.
_TAX_RATE_NAME = re.compile(r"\btax(es)?\b", re.IGNORECASE)
# A credit that returns tax savings (Delmarva's Excess Deferred Income Tax
# Credit, ConEd's Tax Sur-Credit) is a revenue offset, not a tax, and stays.
_TAX_CREDIT_RATE_NAME = re.compile(r"\bcredit\b", re.IGNORECASE)


def rate_is_a_tax(rate: Mapping[str, Any]) -> bool:
    """Whether an Arcadia rate is a tax passed through on the bill.

    True if Arcadia classes it TAX, or if its rate name contains the word
    "tax" and not the word "credit". Only the rate's own name is read, not its
    group's: BGE's Universal Service Charge sits in a group called
    "Miscellaneous Taxes and Surcharges" and is not a tax.
    """
    charge_class = rate.get("charge_class") or []
    if isinstance(charge_class, str):
        charge_class = charge_class.split(",")
    if "TAX" in charge_class:
        return True
    name = rate.get("rate_name") or ""
    return bool(_TAX_RATE_NAME.search(name)) and not _TAX_CREDIT_RATE_NAME.search(name)


# ---------------------------------------------------------------------------
# A revenue tax inside a rate is taken out
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class EmbeddedRevenueTax:
    """A tax on the utility's revenue that is inside some of a tariff's rates, with no line."""

    rate: float
    # Matches (fullmatch) the Arcadia rate names that carry the tax.
    rate_name: re.Pattern[str]


# By tariff key. The utility pays the tax on what it bills, so the before-tax
# rate is rate * (1 - tax rate). Same tax, rates and sources as
# UTILITY_EMBEDDED_REVENUE_TAXES in fetch_monthly_rates.py: BGE's base
# distribution and transmission rates include Maryland's franchise tax of 2% of
# gross receipts. See context/decisions/2026_md_hp_rates/rates/md_taxes_left_out.md.
_BGE_RATES_WITH_GROSS_RECEIPTS_TAX = re.compile(
    r"Delivery Service Customer Charge|Delivery Service Charge( - .+)?|Transmission Rate Adjustments?( - .+)?"
)
# Potomac Edison: base distribution rates (its rate case conversion factor lists
# "Maryland Gross Receipt Tax 2.0000%", Case 2026 application Exhibit CLS-4, and
# the bill has no gross receipts tax line); the EmPOWER MD surcharge and the
# Cogeneration PURPA Project Termination Agreement (AES Warrior Run) surcharge,
# whose tariff pages and annual filings gross them up for the tax and the PSC
# assessment. See context/decisions/2026_md_hp_rates/rates/md_taxes_left_out.md.
_POTED_RATES_WITH_GROSS_RECEIPTS_TAX = re.compile(
    r"Fixed Distribution Charge|Energy Charge|EmPower MD Charge|Cogeneration PURPA Surcharge"
)
# Delmarva (Maryland): the transmission rate (Case 8890 filing, revenue
# conversion factor 1 / (1 - 0.02 - PSC assessment)) and Rider DRS, whose
# formula multiplies costs by a "Gross Receipts and PSC Assessment Gross-up
# Factor". Its distribution rates are not listed: no source shows the tax in them.
_DPL_RATES_WITH_GROSS_RECEIPTS_TAX = re.compile(r"Transmission Rate|Demand Resource Surcharge")
EMBEDDED_REVENUE_TAXES: dict[str, EmbeddedRevenueTax] = {
    "bge": EmbeddedRevenueTax(rate=0.02, rate_name=_BGE_RATES_WITH_GROSS_RECEIPTS_TAX),
    "bge_rd": EmbeddedRevenueTax(rate=0.02, rate_name=_BGE_RATES_WITH_GROSS_RECEIPTS_TAX),
    "poted": EmbeddedRevenueTax(rate=0.02, rate_name=_POTED_RATES_WITH_GROSS_RECEIPTS_TAX),
    "dpl": EmbeddedRevenueTax(rate=0.02, rate_name=_DPL_RATES_WITH_GROSS_RECEIPTS_TAX),
}

# Tariff keys whose URDB files in the repo are not what this fetch writes, so no
# components file is written for them: the tax removal check would compare it
# with a file built another way. Maryland only: bge_default.json and its supply
# file are built by hand from the monthly-rate file
# (context/code/data/md_tariff_fetch.md, "Taxes are left out").
TARIFF_KEYS_WITHOUT_COMPONENTS = frozenset({"bge"})

# The tax of the tariff being converted (empty when it has none), and the rate
# names it was taken out of.
_active_revenue_tax: list[EmbeddedRevenueTax] = []
_revenue_tax_rate_names: set[str] = set()
_original_rate_band_get_amount_at_datetime = _ru_mod.rate_band_get_amount_at_datetime
# Every amount read since the list was last cleared: (as fetched, before tax, revenue tax rate,
# Arcadia's rate where a correction replaced it). The wrappers that record a tariff's components
# clear it before each rate and read it after.
_amount_lookups: list[tuple[float, float, float, float | None]] = []


# ---------------------------------------------------------------------------
# A rate Arcadia has wrong is replaced by the rate the tariff prints
# ---------------------------------------------------------------------------
TARIFF_CORRECTIONS_SUFFIX = "_tariff_corrections.yaml"
_TARIFF_CORRECTION_FIELDS = ("rate_name", "from", "arcadia_rate", "rate", "reason", "sources")
# The kinds of charge a correction can turn a rate into.
_TARIFF_CORRECTION_CHARGE_TYPES = frozenset({"FIXED_PRICE"})


@dataclass
class TariffRateCorrection:
    """The rate a tariff prints for one Arcadia rate, from ``start`` until ``end`` (the first day it stops)."""

    rate_name: str
    start: date
    end: date | None
    arcadia_rate: float
    rate: float
    # Arcadia's group for the rate, where two rates of the tariff share the name.
    rate_group: str | None = None
    # The kind of charge the tariff makes it, where Arcadia files it as another kind.
    charge_type: str | None = None
    used: bool = False

    def applies(self, name: str, group: str, day: date) -> bool:
        if name != self.rate_name or (self.rate_group is not None and group != self.rate_group):
            return False
        return self.start <= day and (self.end is None or day < self.end)


def load_tariff_corrections(path: Path, tariff_key: str) -> list[TariffRateCorrection]:
    """Read a tariff key's corrections file and check that every entry is complete.

    Each entry replaces Arcadia's amount for the rate named ``rate_name`` (its
    Arcadia rate name) from the date ``from`` until the date ``to`` (the first
    day it no longer applies; left out, the correction has no end). Where two
    rates of the tariff share the name, ``rate_group`` (Arcadia's rate group
    name) says which one. ``rate`` is
    the rate the utility's tariff prints, with the sign Arcadia gives the rate
    (a credit is negative) and with any tax the tariff's rate has inside it:
    the revenue tax in EMBEDDED_REVENUE_TAXES is still taken out afterwards.
    ``arcadia_rate`` is what Arcadia gave when the entry was written; the fetch
    stops if it now gives something else, so a fix on Arcadia's side is
    noticed. Every entry must give the reason and at least one source.

    ``charge_type: FIXED_PRICE`` (optional) is for a monthly charge every
    customer pays that Arcadia files as another kind of charge, such as a
    customer charge filed as a minimum bill, which the converter would drop.
    The rate then goes into the fixed charge. ``rate`` equals ``arcadia_rate``
    when only the kind is wrong.
    """
    data = yaml.safe_load(path.read_text()) or {}
    if data.get("tariff_key") != tariff_key:
        raise ValueError(f"{path.name} is for tariff key {data.get('tariff_key')!r}, not {tariff_key!r}")
    corrections: list[TariffRateCorrection] = []
    for i, c in enumerate(data.get("corrections") or []):
        missing = [k for k in _TARIFF_CORRECTION_FIELDS if not c.get(k) and c.get(k) != 0]
        if missing:
            raise ValueError(f"{path.name}: correction {i + 1} is missing {', '.join(missing)}")
        start = date.fromisoformat(str(c["from"]))
        end = date.fromisoformat(str(c["to"])) if c.get("to") else None
        if end is not None and end <= start:
            raise ValueError(f"{path.name}: correction {i + 1} ends ({end}) on or before it starts ({start})")
        corrections.append(
            TariffRateCorrection(
                rate_name=str(c["rate_name"]),
                start=start,
                end=end,
                arcadia_rate=float(c["arcadia_rate"]),
                rate=float(c["rate"]),
                rate_group=str(c["rate_group"]) if c.get("rate_group") else None,
                charge_type=_correction_charge_type(path, i, c.get("charge_type")),
            )
        )
    return corrections


def _correction_charge_type(path: Path, i: int, charge_type: object) -> str | None:
    if charge_type is None:
        return None
    if charge_type not in _TARIFF_CORRECTION_CHARGE_TYPES:
        raise ValueError(
            f"{path.name}: correction {i + 1} has charge_type {charge_type!r}; "
            f"only {', '.join(sorted(_TARIFF_CORRECTION_CHARGE_TYPES))} is supported"
        )
    return str(charge_type)


# The corrections of the tariff being converted (empty when it has none).
_active_corrections: list[TariffRateCorrection] = []


def _rate_band_amount_before_revenue_tax(band, library, dt):
    amount = _original_rate_band_get_amount_at_datetime(band, library, dt)
    before_tax, tax_rate, arcadia_rate = amount, 0.0, None
    if _active_revenue_tax or _active_corrections:
        rate = library.tariffs.get_rate(band["tariff_rate_id"])
        name = rate.get("rate_name") or ""
        for correction in _active_corrections:
            if not correction.applies(name, rate.get("rate_group_name") or "", dt.date()):
                continue
            if abs(amount - correction.arcadia_rate) > 1e-12:
                raise ValueError(
                    f"Tariff correction for {name!r} from {correction.start}: Arcadia gave "
                    f"{correction.arcadia_rate} when the correction was written and gives {amount} now. "
                    "Check the tariff again; drop the correction if Arcadia now has the right rate."
                )
            correction.used = True
            arcadia_rate, amount, before_tax = amount, correction.rate, correction.rate
        if _active_revenue_tax and _active_revenue_tax[0].rate_name.fullmatch(name):
            tax = _active_revenue_tax[0]
            _revenue_tax_rate_names.add(name)
            before_tax, tax_rate = amount * (1.0 - tax.rate), tax.rate
    _amount_lookups.append((amount, before_tax, tax_rate, arcadia_rate))
    return before_tax


_ru_mod.rate_band_get_amount_at_datetime = _rate_band_amount_before_revenue_tax  # ty: ignore[invalid-assignment]

# Patch rate iteration to:
# 1. Skip individual riders that return 403.
# 2. Deduplicate by tariff_rate_id — Arcadia inlines rider rates into the parent
#    tariff AND keeps the rider pointer, so without dedup the same rate is yielded
#    twice (e.g. BGE's Universal Service Charge: once inline, once via rider 669).
# 3. Leave out taxes (rate_is_a_tax). Only rates with bands are checked: a rate
#    without bands points to a rider, whose own rates are checked one by one.
# 4. Give a rate the kind of charge a tariff correction names for it
#    (charge_type), so a customer charge Arcadia files as a minimum bill is
#    converted as a fixed charge.
_original_iter_rates = _ru_mod.tariff_iter_rates_for_dt
_logged_tax_rate_ids: set[int] = set()


def _iter_rates_dedup(tariff, scenario, library, dt, _seen: set[int] | None = None):
    if _seen is None:
        _seen = set()
    rates = tariff.get("rates", [])
    for rate in rates:
        if not _ru_mod.rate_is_applied_to_scenario(rate, scenario, library):
            continue
        if not _ru_mod.rate_is_applied_to_datetime(rate, dt):
            continue
        if rate["rate_bands"]:
            rate_id = rate["tariff_rate_id"]
            if rate_id in _seen:
                continue
            _seen.add(rate_id)
            if rate_is_a_tax(rate):
                # The converter asks for the rates of every hour of the year: log each tax once.
                if rate_id not in _logged_tax_rate_ids:
                    _logged_tax_rate_ids.add(rate_id)
                    logging.getLogger(__name__).info(
                        "Leaving out a tax: %r (charge class %s)", rate.get("rate_name"), rate.get("charge_class")
                    )
                continue
            yield _rate_with_corrected_charge_type(rate, dt)
        elif rider_id := rate.get("rider_id"):
            try:
                rider_tariff = library.tariffs.get_tariff(rider_id)
            except Exception as exc:
                if "403" in str(exc) or isinstance(exc, PermissionError):
                    continue
                raise
            yield from _iter_rates_dedup(rider_tariff, scenario, library, dt, _seen)


def _rate_with_corrected_charge_type(rate, dt):
    name, group = rate.get("rate_name") or "", rate.get("rate_group_name") or ""
    for correction in _active_corrections:
        if correction.charge_type is not None and correction.applies(name, group, dt.date()):
            return {**rate, "charge_type": correction.charge_type}
    return rate


def _iter_rates_skip_forbidden(tariff, scenario, library, dt):
    return _iter_rates_dedup(tariff, scenario, library, dt)


_ru_mod.tariff_iter_rates_for_dt = _iter_rates_skip_forbidden  # ty: ignore[invalid-assignment]

# ---------------------------------------------------------------------------
# Patch rate_filter_bands to fold calculation_factor into rate_amount
# ---------------------------------------------------------------------------
# Arcadia models percentage-based charges (Gross Receipts Tax for Pepco/DC, and
# the Distribution System Improvement Charge rider for DPL/Delaware) using a
# calculation_factor field on rate bands.  The semantics: effective charge =
# rate_amount × calculation_factor.  The rateAmount field stores the *base*
# charge being taxed; calculation_factor is the percentage multiplier.
# tariff_fetch raises RateConversionError on any band with calculation_factor.
# We patch rate_filter_bands to fold the factor in before the rest of the
# function sees the band, producing a normal flat-rate band at the effective
# dollar/kWh amount.
_original_rate_filter_bands = _ru_mod.rate_filter_bands


def _rate_filter_bands_fold_calc_factor(rate, scenario, library):
    bands = rate.get("rate_bands") or []
    has_cf = any(b.get("calculation_factor") is not None for b in bands)
    if not has_cf:
        return _original_rate_filter_bands(rate, scenario, library)

    folded_bands = []
    for band in bands:
        cf = band.get("calculation_factor")
        if cf is not None:
            base = band.get("rate_amount") or 0.0
            effective = base * cf
            logging.getLogger(__name__).debug(
                "Folding calculation_factor into rate %r: %s × %s = %s",
                rate.get("rate_name"),
                base,
                cf,
                effective,
            )
            band = {**band, "rate_amount": effective, "calculation_factor": None}
        folded_bands.append(band)

    modified_rate: _TariffRateExtended = {**rate, "rate_bands": folded_bands}  # ty: ignore[invalid-argument-type]
    return _original_rate_filter_bands(modified_rate, scenario, library)


_ru_mod.rate_filter_bands = _rate_filter_bands_fold_calc_factor  # ty: ignore[invalid-assignment]

# ---------------------------------------------------------------------------
# Patch get_rate_fixed_charge_at_dt to handle empty band lists (BGE)
# ---------------------------------------------------------------------------
# Two BGE FIXED_PRICE rates ("Competitive Billing", "Smart Meter Opt-Out
# Charge") each have a single band with applicability_value=true for a BOOLEAN
# property.  When the scenario resolves that property to False (non-competitive
# billing, no opt-out), rate_filter_bands filters out all bands and returns [].
# The original function then checks "COST_PER_UNIT" not in set() → always True
# → raises a misleading "Fixed price rate bands units should be COST_PER_UNIT"
# error, aborting the entire BGE URDB conversion.
# An empty band list simply means the rate doesn't apply to this scenario/dt —
# its contribution to the fixed charge is 0.
_original_get_rate_fixed_charge_at_dt = _fc_mod.get_rate_fixed_charge_at_dt


def _get_rate_fixed_charge_at_dt_empty_bands_safe(scenario, library, rate, dt):
    bands = _ru_mod.rate_filter_bands(rate, scenario, library)
    if not bands:
        return 0.0
    _amount_lookups.clear()
    monthly = _original_get_rate_fixed_charge_at_dt(scenario, library, rate, dt)
    # No amount is read for a rate that is not a fixed charge.
    if _component_log and _amount_lookups:
        as_fetched, before_tax, tax_rate, arcadia_rate = _amount_lookups[-1]
        _component_log[0].add_fixed(
            dt,
            rate,
            as_fetched=as_fetched,
            before_tax=before_tax,
            revenue_tax=tax_rate,
            monthly=monthly,
            arcadia_rate=arcadia_rate,
        )
    return monthly


_fc_mod.get_rate_fixed_charge_at_dt = _get_rate_fixed_charge_at_dt_empty_bands_safe  # ty: ignore[invalid-assignment]

# ---------------------------------------------------------------------------
# Record each rate behind a URDB value
# ---------------------------------------------------------------------------
# A URDB energy rate or fixed charge is a sum of Arcadia rates. While a log is
# active, every rate the converter reads is recorded with the amount Arcadia
# holds and the amount with the revenue tax out (see tariff_components.py).
_component_log: list[ComponentLog] = []
_original_get_raw_bands_at_datetime = _es_mod.get_raw_bands_at_datetime
_original_get_rate_consumption_bands = _es_mod.get_rate_consumption_bands_at_datetime
_original_get_fixed_charge_at_dt = _fc_mod.get_fixed_charge_at_dt


def _get_raw_bands_at_datetime_logged(scenario, library, dt):
    if _component_log:
        _component_log[0].note_energy_sample(dt)
    return _original_get_raw_bands_at_datetime(scenario, library, dt)


def _get_rate_consumption_bands_logged(rate, scenario, library, dt):
    _amount_lookups.clear()
    bands = _original_get_rate_consumption_bands(rate, scenario, library, dt)
    if _component_log and bands:
        # One amount is read per band, in band order.
        _component_log[0].add_energy(
            dt,
            rate,
            [(limit, *lookup) for (limit, _amount), lookup in zip(bands, _amount_lookups, strict=True)],
        )
    return bands


def _get_fixed_charge_at_dt_logged(scenario, library, dt):
    if _component_log:
        _component_log[0].note_fixed_sample(dt)
    return _original_get_fixed_charge_at_dt(scenario, library, dt)


_es_mod.get_raw_bands_at_datetime = _get_raw_bands_at_datetime_logged  # ty: ignore[invalid-assignment]
_es_mod.get_rate_consumption_bands_at_datetime = _get_rate_consumption_bands_logged  # ty: ignore[invalid-assignment]
_fc_mod.get_fixed_charge_at_dt = _get_fixed_charge_at_dt_logged  # ty: ignore[invalid-assignment]

# ---------------------------------------------------------------------------
# CHOICE property opt-out heuristic
# ---------------------------------------------------------------------------
_OPT_OUT_VALUES = {"none", "not applicable", "n/a", "non-participant", "no"}


def _pick_choice_value(choices: Sequence[Mapping[str, Any]]) -> list[str]:
    """Pick the best default from a list of Arcadia CHOICE options.

    Prefers an opt-out / non-participant value over the first listed choice so
    that low-income credits, green-up programs, and similar opt-in riders are
    not accidentally activated.
    """
    for choice in choices:
        val = choice.get("value") or choice.get("displayValue")
        if val is not None and str(val).strip().lower() in _OPT_OUT_VALUES:
            return [str(val)]
    first_val = choices[0].get("value") or choices[0].get("displayValue")
    return [str(first_val)] if first_val is not None else []


# Replace the interactive prompt function used by Library.get_property with
# one that returns safe defaults (False for BOOLEAN, opt-out for CHOICE).
# This avoids hangs when converting tariffs with rider-level properties that
# aren't in the initial tariff's property list.
_original_prompt_property = _lib_mod._prompt_property


def _noninteractive_prompt_property(tariff_property):
    key = tariff_property.get("key_name") or tariff_property.get("keyName")
    data_type = tariff_property.get("data_type") or tariff_property.get("dataType")
    if data_type == "BOOLEAN":
        default = tariff_property.get("default_value") or tariff_property.get("defaultValue")
        result = default in ("true", True, "1") if default is not None else False
        logging.getLogger(__name__).info("Auto-resolved BOOLEAN property %s -> %s", key, result)
        return result
    if data_type == "CHOICE":
        choices = tariff_property.get("choices") or []
        default = tariff_property.get("default_value") or tariff_property.get("defaultValue")
        if default is not None:
            result: list[str] = [str(default)]
        else:
            result = _pick_choice_value(choices) if choices else []
        logging.getLogger(__name__).info("Auto-resolved CHOICE property %s -> %s", key, result)
        return result
    logging.getLogger(__name__).warning(
        "Unhandled property type %s for %s — falling back to interactive prompt",
        data_type,
        key,
    )
    return _original_prompt_property(tariff_property)


_lib_mod._prompt_property = _noninteractive_prompt_property  # ty: ignore[invalid-assignment]

# Load .env from project root (same as utils/__init__.py)
_env_path = Path(__file__).resolve().parents[4] / ".env"
if _env_path.exists():
    from dotenv import load_dotenv

    load_dotenv(_env_path)

log = logging.getLogger(__name__)


def _eia_id_for_utility(state: str, std_name: str) -> int:
    """Return first EIA utility ID for this state and std_name. Raises if missing."""
    from utils.utility_codes import UTILITIES

    state_upper = state.upper()
    for u in UTILITIES:
        if u.get("state") != state_upper or u["std_name"] != std_name:
            continue
        eia_ids = u.get("eia_utility_ids")
        if not eia_ids:
            raise ValueError(
                f"Utility {std_name!r} in {state} has no eia_utility_ids in utils/utility_codes.py; "
                "add EIA IDs for Genability LSE lookup"
            )
        return int(eia_ids[0])
    raise ValueError(
        f"Utility {std_name!r} not found for state {state}. "
        f"Valid electric std_names: {get_utilities_for_state(state_upper, 'electric')}"
    )


def _lse_id_for_eia(api: ArcadiaSignalAPI, eia_id: int) -> int:
    """Resolve EIA ID to Arcadia LSE id. Raises if not found or ambiguous."""
    result = api.lses.get_page(
        fields="min",
        search_on=["code"],
        search=str(eia_id),
        starts_with=True,
        ends_with=True,
    )
    results = result.get("results") or []
    if len(results) == 0:
        raise ValueError(f"EIA ID {eia_id} not found in Arcadia. Check that the utility exists in Genability/Arcadia.")
    if len(results) > 1:
        names = [r.get("name", r.get("lse_id")) for r in results]
        raise ValueError(
            f"EIA ID {eia_id} matches multiple LSEs in Arcadia: {names}. "
            "Use masterTariffId in genability_tariffs.yaml to pick one."
        )
    return int(results[0]["lse_id"])


def _resolve_identifier_to_master_tariff_id(
    api: ArcadiaSignalAPI,
    lse_id: int,
    identifier: str | int,
    effective_on: datetime,
) -> int:
    """Resolve YAML identifier to Arcadia masterTariffId."""
    if isinstance(identifier, int):
        return identifier
    if str(identifier).strip().lower() == "default":
        tariffs = list(
            api.tariffs.iter_pages(
                lse_id=lse_id,
                effective_on=effective_on.date(),
                customer_classes=["RESIDENTIAL"],
                tariff_types=["DEFAULT"],
            )
        )
        if not tariffs:
            raise ValueError(f"LSE {lse_id}: no RESIDENTIAL DEFAULT tariff found in Arcadia")
        chosen = tariffs[0]
        chosen_id = int(chosen["master_tariff_id"])
        chosen_name = chosen.get("tariff_name") or "(no name)"
        if len(tariffs) > 1:
            all_names = [t.get("tariff_name") or "(no name)" for t in tariffs]
            log.warning(
                "LSE %s: multiple RESIDENTIAL DEFAULT tariffs found: %s; picking first: %s (masterTariffId=%s)",
                lse_id,
                all_names,
                chosen_name,
                chosen_id,
            )
        else:
            log.info(
                "LSE %s: selected RESIDENTIAL DEFAULT tariff: %s (masterTariffId=%s)",
                lse_id,
                chosen_name,
                chosen_id,
            )
        return chosen_id
    name_substring = str(identifier).strip()
    all_tariffs = list(
        api.tariffs.iter_pages(
            lse_id=lse_id,
            effective_on=effective_on.date(),
        )
    )
    for t in all_tariffs:
        if name_substring.lower() in (t.get("tariff_name") or "").lower():
            tid = int(t["master_tariff_id"])
            log.info(
                "LSE %s: matched tariff by name: %s (masterTariffId=%s)",
                lse_id,
                t.get("tariff_name") or "(no name)",
                tid,
            )
            return tid
    available = [t.get("tariff_name") for t in all_tariffs[:20]]
    raise ValueError(
        f"No tariff name containing {name_substring!r} for LSE {lse_id}. Available (first 20): {available}"
    )


def load_config(yaml_path: Path) -> dict[str, dict[str, str | int]]:
    """Load genability_tariffs.yaml; return { std_name: { tariff_key: identifier } }.

    Supports flat form (utility: default) and nested form (utility: { tariff_key: identifier }).
    """
    data = yaml.safe_load(yaml_path.read_text())
    if not isinstance(data, dict):
        raise ValueError(f"{yaml_path}: expected a YAML mapping")
    utilities: dict[str, dict[str, str | int]] = {}
    for u, v in data.items():
        if not isinstance(u, str):
            raise ValueError(f"{yaml_path}: utility key must be string, got {u!r}")
        if isinstance(v, dict):
            # Nested: utility -> { tariff_key: identifier }
            for tk, ident in v.items():
                if not isinstance(tk, str):
                    raise ValueError(f"{yaml_path}: tariff_key must be string, got {tk!r}")
                if not (isinstance(ident, (str, int))):
                    raise ValueError(
                        f"{yaml_path}: identifier for {u}.{tk} must be 'default', an integer, "
                        f"or a tariff name string; got {type(ident).__name__}"
                    )
            utilities[u] = v
        else:
            # Flat: utility -> identifier (output file = <utility>.json)
            if not (isinstance(v, (str, int))):
                raise ValueError(
                    f"{yaml_path}: value for {u!r} must be 'default', an integer (masterTariffId), "
                    f"or a tariff name string; got {type(v).__name__}"
                )
            utilities[u] = {u: v}
    return utilities


def filter_config_by_tariff_keys(
    utilities: dict[str, dict[str, str | int]],
    tariff_keys: set[str] | None,
) -> dict[str, dict[str, str | int]]:
    """Return only requested tariff keys, preserving their utility grouping."""
    if not tariff_keys:
        return utilities

    available = {key for tariffs in utilities.values() for key in tariffs}
    missing = tariff_keys - available
    if missing:
        raise ValueError(
            f"Tariff key(s) not found in config: {sorted(missing)}. Available tariff keys: {sorted(available)}"
        )

    return {
        utility: {key: identifier for key, identifier in tariffs.items() if key in tariff_keys}
        for utility, tariffs in utilities.items()
        if tariff_keys.intersection(tariffs)
    }


def _filename_stem(tariff_key: str, identifier: str | int, effective_date: date) -> str:
    """Return the output filename stem, e.g. rie_default_2025-01-01."""
    date_str = effective_date.isoformat()
    if isinstance(identifier, int):
        return f"{tariff_key}_{identifier}_{date_str}"
    ident_str = str(identifier).strip().lower()
    if ident_str == "default":
        return f"{tariff_key}_default_{date_str}"
    slug = "".join(c if c.isalnum() or c in "._-" else "_" for c in identifier).strip("_").lower()
    if not slug:
        slug = "default"
    return f"{tariff_key}_{slug}_{date_str}"


# ---------------------------------------------------------------------------
# URDB conversion helpers
# ---------------------------------------------------------------------------

_DELIVERY_CHARGE_CLASSES: set[RateChargeClass] = {
    "DISTRIBUTION",
    "TRANSMISSION",
    "OTHER",
}
_DELIVERY_SUPPLY_CHARGE_CLASSES: set[RateChargeClass] = {
    *_DELIVERY_CHARGE_CLASSES,
    "SUPPLY",
    "CONTRACTED",
}


def _extract_default_properties(
    tariff_data: list[TariffExtended] | list[dict],
) -> dict[str, _PropertyValue]:
    """Extract default property values from fetched tariff data to avoid interactive prompts.

    For CHOICE properties, picks opt-out values (e.g. "None", "Not Applicable") when
    available so that low-income credits and similar opt-in riders are not activated.
    Falls back to the first choice when no opt-out option exists.
    """
    properties: dict[str, _PropertyValue] = {}
    for tariff in tariff_data:
        for prop in tariff.get("properties", []):
            key = prop.get("key_name") or prop.get("keyName")
            if key is None or key in properties:
                continue
            data_type = prop.get("data_type") or prop.get("dataType")
            if data_type == "CHOICE":
                choices = prop.get("choices") or []
                default = prop.get("default_value") or prop.get("defaultValue")
                if default is not None:
                    properties[key] = [str(default)]
                elif choices:
                    picked = _pick_choice_value(choices)
                    if picked:
                        properties[key] = picked
            elif data_type == "BOOLEAN":
                default = prop.get("default_value") or prop.get("defaultValue")
                if default is not None:
                    properties[key] = default in ("true", True, "1")
    return properties


def _build_urdb_noninteractive(
    api: ArcadiaSignalAPI,
    master_tariff_id: int,
    year: int,
    charge_classes: set[RateChargeClass],
    properties: dict[str, _PropertyValue] | None = None,
) -> dict:
    """Build URDB JSON from an Arcadia tariff without interactive prompts."""
    scenario = _Scenario(
        master_tariff_id=master_tariff_id,
        year=year,
        apply_percentages=False,
        charge_classes=charge_classes,
    )
    library = _Library(api, properties=properties)

    urdb: dict = {}
    urdb.update(build_energy_schedule(scenario, library))
    urdb.update(build_fixed_charge(scenario, library))
    urdb.update(build_metadata(scenario, library))
    return urdb


def _write_components(
    components: dict[str, tuple[dict, dict]],
    path: Path,
    *,
    tariff_key: str,
    master_tariff_id: int,
    effective_date: date,
) -> None:
    """Write the rates behind each URDB value of one tariff key, after checking they add up."""
    for urdb_filename, (urdb, parts) in components.items():
        _checked, problems = component_problems(parts, urdb, urdb_filename)
        if problems:
            raise ValueError("The rates recorded do not add up to the tariff:\n  - " + "\n  - ".join(problems))
    header = (
        "# The Arcadia rates behind each value of this tariff's URDB files.\n"
        "# Written by fetch_electric_tariffs_genability.py; do not edit by hand.\n"
        "# See utils/data_prep/tariffs/electric/tariff_components.py for the fields.\n"
    )
    body = {
        "tariff_key": tariff_key,
        "master_tariff_id": master_tariff_id,
        "effective_date": effective_date.isoformat(),
        "year": effective_date.year,
        "tariffs": {name: parts for name, (_urdb, parts) in components.items()},
    }
    path.write_text(header + yaml.safe_dump(body, sort_keys=False, width=120))
    log.info("Wrote components %s", path)


def _write_urdb_json(urdb: dict, path: Path) -> None:
    """Write URDB dict wrapped in the standard {"items": [...]} envelope."""
    wrapped = {"items": [urdb]}
    path.write_text(json.dumps(wrapped, indent=2) + "\n")
    log.info("Wrote URDB %s", path)


# ---------------------------------------------------------------------------
# Main fetch orchestrator
# ---------------------------------------------------------------------------


def fetch_genability_tariffs(
    yaml_path: Path,
    output_dir: Path,
    state: str,
    effective_date: date | None = None,
    *,
    urdb: bool = False,
    path_urdb_dir: Path | None = None,
    tariff_keys: set[str] | None = None,
    path_corrections_dir: Path | None = None,
) -> None:
    """Load YAML config and fetch all listed Genability tariffs.

    Writes <key>_<identifier>_<date>.json per entry to output_dir (Genability JSON).

    When urdb=True, also converts each tariff to URDB v7 JSON:
      - <tariff_key>_default.json         (delivery only)
      - <tariff_key>_default_supply.json   (delivery + supply)
    written to path_urdb_dir (defaults to output_dir), with the rates behind
    each value in <tariff_key>_components.yaml in output_dir. A
    <tariff_key>_tariff_corrections.yaml in path_corrections_dir replaces the
    rates it names (see load_tariff_corrections).
    """
    today_utc = datetime.now(UTC).date()
    if effective_date is None:
        effective_date = today_utc
    check_date_not_after_today(effective_date, what="Effective date", today=today_utc)
    effective_on = datetime(
        effective_date.year,
        effective_date.month,
        effective_date.day,
        tzinfo=UTC,
    )

    log.info("Loading config from %s", yaml_path)
    log.info("Effective date: %s", effective_date.isoformat())
    state_upper = state.upper()
    utilities_config = filter_config_by_tariff_keys(load_config(yaml_path), tariff_keys)
    total_tariffs = sum(len(m) for m in utilities_config.values())
    log.info(
        "Config: state=%s, %d utilit(ies), %d tariff(s) to fetch",
        state_upper,
        len(utilities_config),
        total_tariffs,
    )
    valid_std = set(get_utilities_for_state(state_upper, "electric"))
    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    urdb_dir = (path_urdb_dir or output_dir).resolve()
    urdb_failures: list[str] = []
    if urdb:
        urdb_dir.mkdir(parents=True, exist_ok=True)
        log.info("URDB output directory: %s", urdb_dir)

    api = ArcadiaSignalAPI()
    _tariff_ext_adapter = TypeAdapter(list[TariffExtended])

    for std_name, tariff_map in utilities_config.items():
        if std_name not in valid_std:
            raise ValueError(
                f"Utility {std_name!r} in YAML is not an electric utility for {state_upper}. "
                f"Valid std_names: {sorted(valid_std)}"
            )
        eia_id = _eia_id_for_utility(state_upper, std_name)
        log.info("Resolving %r (EIA %s) to Arcadia LSE...", std_name, eia_id)
        lse_id = _lse_id_for_eia(api, eia_id)
        log.info("LSE id %s for %r", lse_id, std_name)

        for tariff_key, identifier in tariff_map.items():
            if isinstance(identifier, str) and identifier.isdigit():
                identifier = int(identifier)
            log.info("Resolving tariff %r -> %s...", tariff_key, identifier)
            master_tariff_id = _resolve_identifier_to_master_tariff_id(api, lse_id, identifier, effective_on)
            log.info("Fetching full tariff masterTariffId=%s", master_tariff_id)
            results = list(
                api.tariffs.iter_pages(
                    fields="ext",
                    master_tariff_id=master_tariff_id,
                    effective_on=effective_date,
                    populate_properties=True,
                    populate_rates=True,
                )
            )
            if not results:
                raise ValueError(f"masterTariffId {master_tariff_id} returned no tariff data")

            # Genability JSON
            stem = _filename_stem(tariff_key, identifier, effective_date)
            out_path = output_dir / f"{stem}.json"
            out_path.write_bytes(_tariff_ext_adapter.dump_json(results, by_alias=True, indent=2))
            log.info("Wrote %s", out_path)

            # URDB conversion (delivery-only and delivery+supply)
            if urdb:
                props = _extract_default_properties(results)
                if props:
                    log.info("Pre-filled URDB properties: %s", list(props.keys()))

                _active_revenue_tax.clear()
                _revenue_tax_rate_names.clear()
                if tariff_key in EMBEDDED_REVENUE_TAXES:
                    _active_revenue_tax.append(EMBEDDED_REVENUE_TAXES[tariff_key])
                _active_corrections.clear()
                path_corrections = (
                    path_corrections_dir / f"{tariff_key}{TARIFF_CORRECTIONS_SUFFIX}" if path_corrections_dir else None
                )
                if path_corrections is not None and path_corrections.is_file():
                    _active_corrections.extend(load_tariff_corrections(path_corrections, tariff_key))
                    log.info(
                        "%s: %d tariff correction(s) from %s", tariff_key, len(_active_corrections), path_corrections
                    )
                components: dict[str, tuple[dict, dict]] = {}
                for label_suffix, cc in (
                    ("default", _DELIVERY_CHARGE_CLASSES),
                    ("default_supply", _DELIVERY_SUPPLY_CHARGE_CLASSES),
                ):
                    urdb_filename = f"{tariff_key}_{label_suffix}.json"
                    log.info(
                        "Converting to URDB (%s) masterTariffId=%s ...",
                        label_suffix,
                        master_tariff_id,
                    )
                    component_log = ComponentLog()
                    _component_log[:] = [component_log]
                    try:
                        urdb_data = _build_urdb_noninteractive(
                            api,
                            master_tariff_id,
                            effective_date.year,
                            cc,
                            properties=props,
                        )
                        if _active_revenue_tax and "fixedchargefirstmeter" in urdb_data:
                            # A sum of before-tax amounts: drop the float noise (9.8 + 0.32).
                            urdb_data["fixedchargefirstmeter"] = round(urdb_data["fixedchargefirstmeter"], 8)
                        # The same values the file holds: tuples become lists.
                        urdb_data = json.loads(json.dumps(urdb_data))
                        components[urdb_filename] = (urdb_data, tariff_components(urdb_data, component_log))
                        _write_urdb_json(urdb_data, urdb_dir / urdb_filename)
                    except Exception:
                        log.exception(
                            "URDB conversion FAILED for %s (%s) — skipping",
                            tariff_key,
                            label_suffix,
                        )
                        urdb_failures.append(f"{tariff_key} ({label_suffix})")
                        break  # skip the supply variant too if delivery failed
                    finally:
                        _component_log.clear()
                # A correction for another year is not expected to match.
                year_start, year_end = date(effective_date.year, 1, 1), date(effective_date.year + 1, 1, 1)
                unused = [
                    c
                    for c in _active_corrections
                    if not c.used and c.start < year_end and (c.end is None or c.end > year_start)
                ]
                _active_corrections.clear()
                if unused and not any(f.startswith(tariff_key) for f in urdb_failures):
                    raise ValueError(
                        f"{tariff_key}: tariff correction(s) matched no rate: "
                        + ", ".join(f"{c.rate_name!r} from {c.start}" for c in unused)
                    )
                if components and tariff_key not in TARIFF_KEYS_WITHOUT_COMPONENTS:
                    _write_components(
                        components,
                        output_dir / f"{tariff_key}{COMPONENTS_SUFFIX}",
                        tariff_key=tariff_key,
                        master_tariff_id=master_tariff_id,
                        effective_date=effective_date,
                    )
                if _active_revenue_tax:
                    if not _revenue_tax_rate_names:
                        raise ValueError(
                            f"{tariff_key}: no rate name matches its EMBEDDED_REVENUE_TAXES pattern, "
                            "so the tax was taken out of nothing"
                        )
                    log.info(
                        "%s: took a %.3f%% revenue tax out of %s",
                        tariff_key,
                        _active_revenue_tax[0].rate * 100,
                        sorted(_revenue_tax_rate_names),
                    )
                    _active_revenue_tax.clear()

    if urdb_failures:
        log.warning(
            "URDB conversion failed for %d tariff(s): %s",
            len(urdb_failures),
            ", ".join(urdb_failures),
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fetch electric tariffs from Genability/Arcadia using genability_tariffs.yaml"
    )
    parser.add_argument(
        "path_yaml",
        type=Path,
        help="Path to genability_tariffs.yaml",
    )
    parser.add_argument(
        "path_output_dir",
        type=Path,
        help="Output directory for <key>_<identifier>_<date>.json files (e.g. rie_default_2025-01-01.json)",
    )
    parser.add_argument(
        "--state",
        "-s",
        required=True,
        help="Two-letter state (e.g. NY, RI)",
    )
    parser.add_argument(
        "--effective-date",
        type=date.fromisoformat,
        default=None,
        help="Effective date (YYYY-MM-DD) for tariff version. Defaults to today (UTC).",
    )
    parser.add_argument(
        "--urdb",
        action="store_true",
        default=False,
        help="Also convert each tariff to URDB v7 JSON (delivery-only and delivery+supply).",
    )
    parser.add_argument(
        "--path-urdb-dir",
        type=Path,
        default=None,
        help="Output directory for URDB JSON files. Defaults to path_output_dir.",
    )
    parser.add_argument(
        "--path-corrections-dir",
        type=Path,
        default=None,
        help=(
            "Directory holding <tariff_key>_tariff_corrections.yaml files: rates that replace "
            "Arcadia's in the URDB JSON where Arcadia has a rate wrong. A key with no file is not corrected."
        ),
    )
    parser.add_argument(
        "--tariff-key",
        action="append",
        dest="tariff_keys",
        help="Fetch only this exact tariff key from the YAML. Repeat for multiple keys.",
    )
    parser.add_argument(
        "--list-utilities",
        action="store_true",
        help="Load YAML and list utilities (no fetch)",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Verbose logging",
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s: %(message)s",
    )
    if args.list_utilities:
        utilities = load_config(args.path_yaml)
        print(f"State: {args.state.upper()}")
        for u, m in utilities.items():
            print(f"  {u}: {list(m.keys())}")
        return
    fetch_genability_tariffs(
        args.path_yaml,
        args.path_output_dir,
        args.state,
        args.effective_date,
        urdb=args.urdb,
        path_urdb_dir=args.path_urdb_dir,
        tariff_keys=set(args.tariff_keys) if args.tariff_keys else None,
        path_corrections_dir=args.path_corrections_dir,
    )


if __name__ == "__main__":
    main()
