"""Taxes inside a filed value: how one is taken out and how it is put back.

A value read from a source document (a tariff rate, a revenue requirement) can
hold a tax in one of two ways:

- ``sales``: the tax is a share of the before-tax value, so
  filed = before tax x (1 + rate). New Jersey's Sales and Use Tax.
- ``revenue``: the tax is a share of what the utility bills, tax included, so
  filed = before tax / (1 - rate). Maryland's franchise tax and Connecticut's
  gross earnings tax.

The platform holds every value before tax. These functions go between the two
forms. They use ``Decimal`` so that a rebuilt figure can be compared with a
printed one digit for digit. See
context/methods/data_prep/tariffs/with_tax_values.md.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

SALES = "sales"
REVENUE = "revenue"
WAYS_A_TAX_IS_INSIDE = (SALES, REVENUE)

Number = float | int | str | Decimal


@dataclass(frozen=True)
class TaxInside:
    """A tax that is part of a filed value.

    ``how`` is ``"sales"`` or ``"revenue"`` (see the module docstring) and
    ``rate`` the tax rate as a share (0.02 for 2%).
    """

    tax: str
    how: str
    rate: float

    def __post_init__(self) -> None:
        if self.how not in WAYS_A_TAX_IS_INSIDE:
            raise ValueError(f"{self.tax}: how must be one of {WAYS_A_TAX_IS_INSIDE}, got {self.how!r}")
        if not 0 < self.rate < 1:
            raise ValueError(f"{self.tax}: rate must be a share between 0 and 1, got {self.rate!r}")


def to_decimal(value: Number) -> Decimal:
    """Return ``value`` as a Decimal with the digits it is written with.

    A float goes through its shortest text form, so 0.06625 is 0.06625 and not
    the binary fraction nearest to it.
    """
    if isinstance(value, Decimal):
        return value
    if isinstance(value, bool):
        raise TypeError("a tax value cannot be a bool")
    return Decimal(str(value).replace(",", "").strip())


def decimals_of(value: Number) -> int:
    """Return how many decimal places ``value`` is written with ("10.00" has 2, 9.8 has 1)."""
    exponent = to_decimal(value).as_tuple().exponent
    if not isinstance(exponent, int):
        raise ValueError(f"not a finite number: {value!r}")
    return max(0, -exponent)


def round_half_up(value: Number, decimals: int) -> Decimal:
    """Round ``value`` to ``decimals`` places the way a tariff book does (0.5 rounds up)."""
    return to_decimal(value).quantize(Decimal(1).scaleb(-decimals), rounding=ROUND_HALF_UP)


def add_tax_back(before_tax: Number, taxes: Sequence[TaxInside]) -> Decimal:
    """Return the filed value: ``before_tax`` with every tax in ``taxes`` put back, unrounded.

    Revenue taxes go back first and sales taxes last, because a sales tax is
    charged on a price that already holds the utility's revenue tax.
    """
    value = to_decimal(before_tax)
    for t in taxes:
        if t.how == REVENUE:
            value = value / (1 - to_decimal(t.rate))
    for t in taxes:
        if t.how == SALES:
            value = value * (1 + to_decimal(t.rate))
    return value


def take_tax_out(as_filed: Number, taxes: Sequence[TaxInside]) -> Decimal:
    """Return the before-tax value: ``as_filed`` with every tax in ``taxes`` taken out, unrounded.

    The reverse of :func:`add_tax_back`: sales taxes come out first.
    """
    value = to_decimal(as_filed)
    for t in taxes:
        if t.how == SALES:
            value = value / (1 + to_decimal(t.rate))
    for t in taxes:
        if t.how == REVENUE:
            value = value * (1 - to_decimal(t.rate))
    return value
