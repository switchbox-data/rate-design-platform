"""Keep each Arcadia rate behind a value in a URDB tariff built from a tariff book.

The URDB JSON holds sums. An energy period's rate is every consumption rate
that applies in those hours, added up; the fixed charge is every fixed-price
rate, added up. A tariff book prints one rate at a time, so a sum cannot be
compared with it. While the converter builds a tariff,
``fetch_electric_tariffs_genability.py`` records every rate it reads in a
:class:`ComponentLog`; :func:`tariff_components` then gives, for each value in
the URDB JSON, the rates that add up to it. The fetch writes that next to the
Arcadia snapshot as ``<tariff_key>_components.yaml``.

Each component carries four numbers:

- ``as_fetched``: the rate Arcadia holds, which is the rate the tariff book prints.
  Where Arcadia has a rate wrong and a tariff correction replaces it, this is
  the corrected rate and ``arcadia_rate`` is what Arcadia gave;
- ``revenue_tax``: the revenue tax taken out of it, when one is;
- ``before_tax``: ``as_fetched * (1 - revenue_tax)``, in the same unit;
- ``in_tariff``: what the component adds to the URDB value. For an energy rate
  this is ``before_tax * share``, where ``share`` is the part of the period's
  days the rate applies on (left out when it is every day). For a fixed charge
  it is the monthly amount averaged over the year.

The components of a value add up to it: :func:`component_problems` checks that
against a tariff file, and the tax removal check runs it on every state. See
context/methods/data_prep/tariffs/with_tax_values.md.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from math import inf
from typing import Any

COMPONENTS_SUFFIX = "_components.yaml"
# The converter rounds an energy rate to this many decimals after averaging.
ENERGY_RATE_DECIMALS = 6
_NOT_A_WORD = re.compile(r"[^a-z0-9]+")

# (month, hour, is a weekday)
Cell = tuple[int, int, bool]
# One band of a rate at one moment: (upper consumption limit, as fetched, before tax, revenue tax rate,
# Arcadia's rate where a correction replaced it)
BandAmount = tuple[float, float, float, float, float | None]


@dataclass(frozen=True)
class RateInfo:
    """The parts of an Arcadia rate that a component file repeats."""

    name: str
    # Arcadia's group for the rate. Two rates of one tariff can share a name and differ by group
    # (Pepco's "Customer Charge" under "Distribution Service Charge" and under "Revenue Deferral Mechanism").
    group: str
    charge_class: tuple[str, ...]
    charge_period: str


@dataclass
class ComponentLog:
    """Every rate the converter read while it built one URDB tariff.

    A rate is known by its name, group, charge class and charge period, not by its
    Arcadia id: a new version of the tariff gives every rate a new id, and a
    rate that did not change should stay one component.
    """

    # Moments the converter sampled, so a rate that applies on part of a period can be given its share.
    energy_samples: dict[Cell, set[datetime]] = field(default_factory=dict)
    fixed_samples: dict[int, set[datetime]] = field(default_factory=dict)
    # cell -> (rate, its bands) -> number of sampled moments it applied at
    energy: dict[Cell, dict[tuple[RateInfo, tuple[BandAmount, ...]], int]] = field(default_factory=dict)
    # (rate, as fetched, before tax, revenue tax rate, Arcadia's rate where corrected) -> month -> monthly
    # amounts added up over the samples
    fixed: dict[tuple[RateInfo, float, float, float, float | None], dict[int, float]] = field(default_factory=dict)

    @staticmethod
    def _info(rate: Mapping[str, Any]) -> RateInfo:
        charge_class = rate.get("charge_class") or []
        if isinstance(charge_class, str):
            charge_class = charge_class.split(",")
        return RateInfo(
            name=str(rate.get("rate_name") or ""),
            group=str(rate.get("rate_group_name") or ""),
            charge_class=tuple(str(c) for c in charge_class),
            charge_period=str(rate.get("charge_period") or ""),
        )

    def note_energy_sample(self, dt: datetime) -> None:
        self.energy_samples.setdefault(_cell(dt), set()).add(dt)

    def note_fixed_sample(self, dt: datetime) -> None:
        self.fixed_samples.setdefault(dt.month, set()).add(dt)

    def add_energy(self, dt: datetime, rate: Mapping[str, Any], bands: Sequence[BandAmount]) -> None:
        """Record the bands one consumption rate gave at ``dt``."""
        if not bands:
            return
        key = (self._info(rate), tuple(bands))
        counts = self.energy.setdefault(_cell(dt), {})
        counts[key] = counts.get(key, 0) + 1

    def add_fixed(
        self,
        dt: datetime,
        rate: Mapping[str, Any],
        *,
        as_fetched: float,
        before_tax: float,
        revenue_tax: float,
        monthly: float,
        arcadia_rate: float | None = None,
    ) -> None:
        """Record what one fixed-price rate gave at ``dt``; ``monthly`` is its amount for the month."""
        key = (self._info(rate), as_fetched, before_tax, revenue_tax, arcadia_rate)
        months = self.fixed.setdefault(key, {})
        months[dt.month] = months.get(dt.month, 0.0) + monthly


def _cell(dt: datetime) -> Cell:
    return (dt.month, dt.hour, dt.weekday() < 5)


def _slug(name: str, taken: Mapping[str, Any]) -> str:
    base = _NOT_A_WORD.sub("_", name.lower()).strip("_") or "rate"
    slug, n = base, 1
    while slug in taken:
        n += 1
        slug = f"{base}_{n}"
    return slug


def _clean(x: float) -> float:
    """Drop float noise (0.1 + 0.2) without losing a digit a tariff prints."""
    return round(x, 10)


def _component(
    info: RateInfo,
    as_fetched: float,
    before_tax: float,
    revenue_tax: float,
    in_tariff: float,
    arcadia_rate: float | None,
) -> dict[str, Any]:
    out: dict[str, Any] = {"rate_name": info.name}
    if info.group and info.group != info.name:
        out["rate_group"] = info.group
    out["charge_class"] = list(info.charge_class)
    if arcadia_rate is not None:
        out["arcadia_rate"] = _clean(arcadia_rate)
    out["as_fetched"] = _clean(as_fetched)
    if revenue_tax:
        out["revenue_tax"] = revenue_tax
    out["before_tax"] = _clean(before_tax)
    out["in_tariff"] = _clean(in_tariff)
    return out


def _energy_periods(urdb: Mapping[str, Any], log: ComponentLog) -> list[dict[str, Any]]:
    schedules = ((True, urdb["energyweekdayschedule"]), (False, urdb["energyweekendschedule"]))
    periods: list[dict[str, Any]] = []
    for index, tiers in enumerate(urdb["energyratestructure"]):
        cells = [
            (month + 1, hour, weekday)
            for weekday, schedule in schedules
            for month, hours in enumerate(schedule)
            for hour, period in enumerate(hours)
            if period == index
        ]
        if not cells:
            raise ValueError(f"Energy period {index} is in no schedule")
        period: dict[str, Any] = {"period": index, "months": sorted({c[0] for c in cells})}
        day_kinds = {c[2] for c in cells}
        if len(day_kinds) == 1:
            period["days"] = "weekdays" if day_kinds == {True} else "weekends"
        hours_covered = sorted({c[1] for c in cells})
        if len(hours_covered) < 24:
            period["hours"] = hours_covered
        # Every cell of a period has the same rate, so the first one stands for it.
        first = cells[0]
        samples = len(log.energy_samples.get(first, ()))
        period["tiers"] = []
        for tier in tiers:
            limit = tier.get("max", inf)
            components: dict[str, Any] = {}
            for (info, bands), count in log.energy.get(first, {}).items():
                band = next((b for b in sorted(bands) if limit <= b[0]), None)
                if band is None:
                    continue
                _limit, as_fetched, before_tax, revenue_tax, arcadia_rate = band
                share = count / samples
                component = _component(info, as_fetched, before_tax, revenue_tax, before_tax * share, arcadia_rate)
                if count != samples:
                    component["share"] = _clean(share)
                components[_slug(info.name, components)] = component
            entry: dict[str, Any] = {"rate": tier["rate"]}
            if "max" in tier:
                entry["max"] = tier["max"]
            entry["components"] = components
            period["tiers"].append(entry)
        periods.append(period)
    return periods


def _fixed_charge(urdb: Mapping[str, Any], log: ComponentLog) -> dict[str, Any]:
    components: dict[str, Any] = {}
    for (info, as_fetched, before_tax, revenue_tax, arcadia_rate), months in log.fixed.items():
        in_tariff = sum(total / len(log.fixed_samples[month]) for month, total in months.items()) / 12
        component = _component(info, as_fetched, before_tax, revenue_tax, in_tariff, arcadia_rate)
        if info.charge_period != "MONTHLY":
            component["charge_period"] = info.charge_period
        if len(months) < 12:
            component["months"] = sorted(months)
        components[_slug(info.name, components)] = component
    return {"value": urdb["fixedchargefirstmeter"], "components": components}


def tariff_components(urdb: Mapping[str, Any], log: ComponentLog) -> dict[str, Any]:
    """Return the rates behind each value of ``urdb``, from the log kept while it was built."""
    return {"fixedchargefirstmeter": _fixed_charge(urdb, log), "energyratestructure": _energy_periods(urdb, log)}


def component_problems(components: Mapping[str, Any], urdb: Mapping[str, Any], label: str) -> tuple[int, list[str]]:
    """Check one tariff's components against its URDB item.

    Returns how many tariff values were checked and a line for each thing that
    is wrong: a value that is not the sum of its components, or a component
    whose ``before_tax`` is not ``as_fetched`` with its revenue tax taken out.
    """
    problems: list[str] = []
    checked = 0

    def check_arithmetic(where: str, parts: Mapping[str, Mapping[str, Any]], *, energy: bool) -> None:
        for slug, c in parts.items():
            expected = c["as_fetched"] * (1.0 - c.get("revenue_tax", 0.0))
            if abs(expected - c["before_tax"]) > 1e-9:
                problems.append(
                    f"{where}, {slug}: before_tax {c['before_tax']} is not as_fetched {c['as_fetched']} "
                    f"with a revenue tax of {c.get('revenue_tax', 0.0)} taken out"
                )
            if energy and abs(c["before_tax"] * c.get("share", 1.0) - c["in_tariff"]) > 1e-9:
                problems.append(f"{where}, {slug}: in_tariff {c['in_tariff']} is not before_tax times its share")

    fixed = components["fixedchargefirstmeter"]
    checked += 1
    where = f"{label}: fixedchargefirstmeter"
    check_arithmetic(where, fixed["components"], energy=False)
    total = sum(c["in_tariff"] for c in fixed["components"].values())
    held = urdb.get("fixedchargefirstmeter")
    if not isinstance(held, (int, float)) or abs(total - held) > 5e-7:
        problems.append(f"{where}: the tariff holds {held}, its components add up to {_clean(total)}")

    structure = urdb.get("energyratestructure") or []
    periods = components["energyratestructure"]
    if len(periods) != len(structure):
        problems.append(f"{label}: the tariff has {len(structure)} energy period(s), the components {len(periods)}")
        return checked, problems
    for period, tiers in zip(periods, structure, strict=True):
        if len(period["tiers"]) != len(tiers):
            problems.append(
                f"{label}: energy period {period['period']} has {len(tiers)} tier(s), "
                f"the components {len(period['tiers'])}"
            )
            continue
        for n, (entry, tier) in enumerate(zip(period["tiers"], tiers, strict=True)):
            checked += 1
            where = f"{label}: energy period {period['period']}, tier {n}"
            check_arithmetic(where, entry["components"], energy=True)
            total = sum(c["in_tariff"] for c in entry["components"].values())
            # The converter rounds the average; float noise at the last place may move it one unit.
            if abs(total - tier["rate"]) > 1.5 * 10**-ENERGY_RATE_DECIMALS:
                problems.append(f"{where}: the tariff holds {tier['rate']}, its components add up to {_clean(total)}")
    return checked, problems
