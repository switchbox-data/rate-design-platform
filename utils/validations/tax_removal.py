"""Check that a before-tax value still gives its source figure once the taxes are put back.

The platform holds every rate and revenue requirement before tax. Where the
source figure has a tax inside it, the tax was taken out to get the value we
hold. This module does the reverse: it puts the taxes back
(:func:`utils.taxes.add_tax_back`) and compares the result with the source
figure at the precision the source prints.

Three kinds of source figure are checked:

- a Rate Acuity gas report as fetched (:func:`gas_report_removals`);
- an Arcadia monthly rate as fetched (the fetch builds the
  :class:`Removal` list itself);
- a figure read by hand from a filed document and recorded in a state's
  ``config/taxes/source_values.yaml`` (:func:`load_source_values`).

Nothing here imports a fetch script, so the fetch scripts can call it. The
arithmetic is separate from the removal code on purpose: the check does not
call the function that took the tax out. See
context/methods/data_prep/tariffs/with_tax_values.md.
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

import polars as pl
import yaml

from utils.taxes import TaxInside, add_tax_back, decimals_of, round_half_up, take_tax_out, to_decimal

SOURCE_VALUES_FILENAME = "source_values.yaml"
_DATE_COLUMN = re.compile(r"^\d{1,2}/\d{1,2}/\d{4}$")


class TaxRemovalError(ValueError):
    """A before-tax value does not give its source figure when the taxes are put back."""


@dataclass(frozen=True)
class Removal:
    """One source figure and the before-tax value held for it.

    ``decimals`` is the precision the two are compared at. ``units_off`` is how
    many units of that last place the rebuilt figure may differ by: 0 when the
    source prints no more digits than ``decimals``, so the match must be exact.

    ``tax_taken_out`` is set when the value held is a sum of figures taxed
    differently (a customer charge with a tax inside it plus a surcharge with
    none). No single rate puts the tax back into such a sum, so the tax is put
    back as an amount: the tax inside each figure, added up.
    """

    label: str
    as_filed: Decimal
    before_tax: Decimal
    taxes: tuple[TaxInside, ...]
    decimals: int
    units_off: int = 0
    tax_taken_out: Decimal | None = None

    @property
    def rebuilt(self) -> Decimal:
        if self.tax_taken_out is not None:
            return round_half_up(self.before_tax + self.tax_taken_out, self.decimals)
        return round_half_up(add_tax_back(self.before_tax, self.taxes), self.decimals)

    @property
    def matches(self) -> bool:
        gap = abs(self.rebuilt - round_half_up(self.as_filed, self.decimals))
        return gap <= self.units_off * Decimal(1).scaleb(-self.decimals)

    def describe(self) -> str:
        taxes = ", ".join(f"{t.tax} ({t.how}, {t.rate:.4%})" for t in self.taxes) or "no tax"
        if self.tax_taken_out is not None:
            taxes = f"{self.tax_taken_out} of tax ({taxes})"
        return (
            f"{self.label}: source figure {self.as_filed}, before tax {self.before_tax}, "
            f"with {taxes} put back {self.rebuilt} (compared at {self.decimals} decimals)"
        )


def comparison_precision(as_filed: float | str | Decimal, *, at_least: int, kept: int) -> tuple[int, int]:
    """Return ``(decimals, units_off)`` for a source figure whose before-tax value keeps ``kept`` decimals.

    The source figure is compared at the precision it is written with, but not
    below ``at_least`` (a report writes $12.00 as 12.0). A figure with more
    digits than the before-tax value keeps cannot be rebuilt digit for digit,
    so it is compared at ``kept`` decimals and may be one unit off.
    """
    written = max(decimals_of(as_filed), at_least)
    if written > kept:
        return kept, 1
    return written, 0


def failed(removals: Iterable[Removal]) -> list[Removal]:
    """Return the removals whose rebuilt figure is not the source figure."""
    return [r for r in removals if not r.matches]


def require_all_match(removals: Sequence[Removal], what: str) -> None:
    """Raise :class:`TaxRemovalError` naming each value in ``removals`` that does not rebuild its source figure."""
    bad = failed(removals)
    if bad:
        lines = "\n".join(f"  - {r.describe()}" for r in bad)
        raise TaxRemovalError(
            f"{what}: {len(bad)} of {len(removals)} before-tax value(s) do not give the source figure "
            f"when the taxes taken out are put back:\n{lines}"
        )


# ---------------------------------------------------------------------------
# Gas: a Rate Acuity report as fetched against the report with the taxes out
# ---------------------------------------------------------------------------


def gas_report_removals(
    as_fetched: pl.DataFrame,
    before_tax: pl.DataFrame,
    *,
    tariff_key: str,
    tax_rows: Collection[tuple[str, str]] = (),
    sales_tax: TaxInside | None = None,
    rates_without_sales_tax: Collection[str] = (),
    revenue_taxes: Collection[tuple[TaxInside, Collection[str]]] = (),
    sales_tax_decimals_per_month: int = 2,
    sales_tax_decimals_per_unit: int = 6,
    revenue_tax_decimals: int = 8,
) -> list[Removal]:
    """Pair every value of a gas report as fetched with its before-tax value.

    ``tax_rows`` are the ``(rate, rate_determinant)`` pairs dropped as taxes.
    ``sales_tax`` is inside every row except ``rates_without_sales_tax``.
    ``revenue_taxes`` pairs each revenue tax with the ``rate`` names it is
    inside. The three ``*_decimals`` arguments are the places the fetch keeps
    after taking each tax out.

    Raises :class:`TaxRemovalError` if ``before_tax`` is not the report's rows
    without the tax rows, in the same order.
    """
    month_columns = [c for c in as_fetched.columns if _DATE_COLUMN.match(c)]
    is_tax_row = pl.lit(False)
    for rate, determinant in tax_rows:
        is_tax_row = is_tax_row | ((pl.col("rate") == rate) & (pl.col("rate_determinant") == determinant)).fill_null(
            False
        )
    kept = as_fetched.filter(~is_tax_row)
    if kept["rate"].to_list() != before_tax["rate"].to_list():
        raise TaxRemovalError(
            f"{tariff_key}: the before-tax report's rows are not the fetched rows without the tax rows "
            f"(fetched: {kept['rate'].to_list()}; before tax: {before_tax['rate'].to_list()})"
        )
    fetched_values = kept.select(pl.col(c).cast(pl.Float64) for c in month_columns)
    held_values = before_tax.select(pl.col(c).cast(pl.Float64) for c in month_columns)
    removals: list[Removal] = []
    for i, (rate, determinant) in enumerate(kept.select("rate", "rate_determinant").iter_rows()):
        is_monthly = "per month" in (determinant or "")
        taxes: list[TaxInside] = [tax for tax, rates in revenue_taxes if rate in rates]
        kept_decimals = revenue_tax_decimals if taxes else 12
        if sales_tax is not None and rate not in rates_without_sales_tax:
            taxes.append(sales_tax)
            kept_decimals = sales_tax_decimals_per_month if is_monthly else sales_tax_decimals_per_unit
        row = [v for v in fetched_values.row(i) if v is not None]
        if not row:
            continue
        # A report drops trailing zeros, so the row's precision is that of its longest figure.
        written = max(max(decimals_of(v) for v in row), 2 if is_monthly else 4)
        for column, fetched, held in zip(month_columns, fetched_values.row(i), held_values.row(i), strict=True):
            if fetched is None and held is None:
                continue
            label = f"{tariff_key}, {rate} ({determinant}), {column}"
            if fetched is None or held is None:
                raise TaxRemovalError(f"{label}: fetched {fetched!r} but before tax {held!r}")
            decimals, units_off = comparison_precision(fetched, at_least=written, kept=kept_decimals)
            removals.append(
                Removal(
                    label=label,
                    as_filed=to_decimal(fetched),
                    before_tax=to_decimal(held),
                    taxes=tuple(taxes),
                    decimals=decimals,
                    units_off=units_off,
                )
            )
    return removals


# ---------------------------------------------------------------------------
# Figures read from filed documents: config/taxes/source_values.yaml
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PlatformValue:
    """Where the platform holds a value: a YAML or JSON file under the state's config directory, and the keys to it."""

    file: str
    key: tuple[str | int, ...]

    def label(self) -> str:
        return f"{self.file}: {'.'.join(str(k) for k in self.key)}"


@dataclass(frozen=True)
class SourceValue:
    """One entry of source_values.yaml: a figure a filed document prints, and the taxes inside it.

    ``as_filed`` holds the figures as printed; a figure the document prints in
    parts (one per rate schedule) is their sum. ``platform_values`` are the
    places the before-tax value is held.

    ``part_taxes`` is set when the parts are taxed differently: one tuple of
    taxes per part, in the order of ``as_filed``. ``taxes_inside`` then lists
    every tax that is inside any part.

    ``citekeys`` are the keys in the Switchbox source library of the documents
    the figure comes from, when they are in it (usually one; two when the value
    is worked out from two documents). ``short_urls`` are their public short
    links, which exist only once the library has published a copy.
    """

    name: str
    as_filed: tuple[str, ...]
    document: str
    taxes_inside: tuple[TaxInside, ...]
    platform_values: tuple[PlatformValue, ...]
    part_taxes: tuple[tuple[TaxInside, ...], ...] | None = None
    citekeys: tuple[str, ...] = ()
    short_urls: tuple[str, ...] = ()

    @property
    def as_filed_total(self) -> Decimal:
        return sum((to_decimal(part) for part in self.as_filed), Decimal(0))

    @property
    def tax_taken_out(self) -> Decimal | None:
        """The tax inside all the parts together, when they are taxed differently; otherwise None."""
        if self.part_taxes is None:
            return None
        return sum(
            (
                to_decimal(part) - take_tax_out(part, taxes)
                for part, taxes in zip(self.as_filed, self.part_taxes, strict=True)
            ),
            Decimal(0),
        )

    @property
    def decimals(self) -> int:
        return max(decimals_of(part) for part in self.as_filed)


_SOURCE_VALUE_FIELDS = {"name", "as_filed", "document", "taxes_inside", "platform_value"}
_SOURCE_VALUE_OPTIONAL_FIELDS = {"citekey", "short_url"}
SHORT_URL_PREFIX = "https://pub.switch.box/"


def _library_reference(where: str, entry: dict) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """An entry's source-library keys and short links: a key or a list of keys, each link its key's own."""

    def as_list(field: str) -> list:
        value = entry.get(field)
        return [] if value is None else value if isinstance(value, list) else [value]

    citekeys, short_urls = as_list("citekey"), as_list("short_url")
    if not all(isinstance(k, str) and k.strip() and " " not in k.strip() for k in citekeys):
        raise ValueError(f"{where}: citekey must be a source-library key, or a list of them, without spaces")
    if short_urls:
        if not citekeys:
            raise ValueError(f"{where}: short_url needs the citekey it belongs to")
        expected = [f"{SHORT_URL_PREFIX}{k}" for k in citekeys]
        if short_urls != expected:
            raise ValueError(f"{where}: short_url must be {expected if len(expected) > 1 else expected[0]}")
    return tuple(citekeys), tuple(short_urls)


def load_source_values(path_yaml: Path) -> list[SourceValue]:
    """Load a state's source_values.yaml; a missing file means the state has none."""
    if not path_yaml.is_file():
        return []
    data = yaml.safe_load(path_yaml.read_text()) or {}
    entries = data.get("source_values") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        raise ValueError(f"{path_yaml}: expected a top-level 'source_values' list")
    values: list[SourceValue] = []
    for n, entry in enumerate(entries, 1):
        where = f"{path_yaml} entry {n}"
        if not isinstance(entry, dict) or set(entry) - _SOURCE_VALUE_OPTIONAL_FIELDS != _SOURCE_VALUE_FIELDS:
            raise ValueError(
                f"{where}: expected the fields {sorted(_SOURCE_VALUE_FIELDS)}, "
                f"and optionally {sorted(_SOURCE_VALUE_OPTIONAL_FIELDS)}"
            )
        citekeys, short_urls = _library_reference(where, entry)
        parts = entry["as_filed"] if isinstance(entry["as_filed"], list) else [entry["as_filed"]]
        taxes = _taxes(entry["taxes_inside"])
        part_taxes: tuple[tuple[TaxInside, ...], ...] | None = None
        if parts and all(isinstance(p, dict) for p in parts):
            # Parts taxed differently: each gives its figure and its own taxes.
            if taxes or not all(set(p) == {"figure", "taxes_inside"} for p in parts):
                raise ValueError(
                    f"{where}: when as_filed parts carry their own taxes, each needs exactly figure and "
                    "taxes_inside, and the entry's own taxes_inside must be []"
                )
            part_taxes = tuple(_taxes(p["taxes_inside"]) for p in parts)
            taxes = tuple(dict.fromkeys(tax for group in part_taxes for tax in group))
            parts = [p["figure"] for p in parts]
        if not parts or not all(isinstance(p, str) for p in parts):
            raise ValueError(f"{where}: as_filed must be a quoted figure or a list of them, so its decimals are kept")
        held = entry["platform_value"] if isinstance(entry["platform_value"], list) else [entry["platform_value"]]
        if not held:
            raise ValueError(f"{where}: platform_value names no place")
        platform_values = tuple(PlatformValue(file=str(p["file"]), key=tuple(p["key"])) for p in held)
        values.append(
            SourceValue(
                name=str(entry["name"]),
                as_filed=tuple(parts),
                document=" ".join(str(entry["document"]).split()),
                taxes_inside=taxes,
                platform_values=platform_values,
                part_taxes=part_taxes,
                citekeys=citekeys,
                short_urls=short_urls,
            )
        )
    return values


def _taxes(entries: list[dict]) -> tuple[TaxInside, ...]:
    return tuple(TaxInside(tax=str(t["tax"]), how=str(t["how"]), rate=float(t["rate"])) for t in entries)


def read_platform_value(path_config_dir: Path, place: PlatformValue) -> Decimal:
    """Return the number the platform holds at ``place``."""
    path = path_config_dir / place.file
    if not path.is_file():
        raise TaxRemovalError(f"{place.label()}: no such file under {path_config_dir}")
    node = json.loads(path.read_text()) if path.suffix == ".json" else yaml.safe_load(path.read_text())
    for key in place.key:
        try:
            node = node[key]
        except (KeyError, IndexError, TypeError):
            raise TaxRemovalError(f"{place.label()}: key {key!r} not found") from None
    if isinstance(node, bool) or not isinstance(node, (int, float)):
        raise TaxRemovalError(f"{place.label()}: expected a number, found {node!r}")
    return to_decimal(node)


def source_value_removals(path_config_dir: Path, values: Iterable[SourceValue]) -> list[Removal]:
    """Pair each source figure with every before-tax value the platform holds for it."""
    return [
        Removal(
            label=f"{value.name} [{place.label()}]",
            as_filed=value.as_filed_total,
            before_tax=read_platform_value(path_config_dir, place),
            taxes=value.taxes_inside,
            decimals=value.decimals,
            tax_taken_out=value.tax_taken_out,
        )
        for value in values
        for place in value.platform_values
    ]
