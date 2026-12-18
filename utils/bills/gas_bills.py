"""Gas bill calculations shared by the CAIRO run and the master bills.

For now this module holds one calculation: the **customer baseline excess
charge**, a charge on each customer's use above a threshold that is computed
from that customer's own use.

Some gas utilities bill this way. PSE&G's Rate Schedule RSG calls it the
Balancing Charge: in each billing month from October through May, it is
charged on the therms used above the customer's average daily use in the
preceding June through September times the days in the billing month. The
threshold differs for every customer, so a URDB tariff cannot express it as
a tier.

A tariff that has such a charge says so in its JSON, under
:data:`BASELINE_EXCESS_CHARGE_KEY`::

    "customer_baseline_excess_charge": {
        "name": "Balancing Charge",
        "baseline_months": [6, 7, 8, 9],
        "rate_unit": "$/kWh",
        "rate_by_month": {"1": 0.003225, "2": 0.003225, ..., "10": 0.003225}
    }

``name`` is what the utility's own tariff calls the charge, so the entry can
be traced back to the charge it stands for. ``baseline_months`` are the months
whose average daily use is the customer's baseline.
``rate_by_month`` gives the rate for each month the charge is billed in; a
month it leaves out has no charge. Rates are $/kWh, like every other rate in
the tariff JSONs (ResStock gas consumption is in kWh too).

A tariff without the key has no such charge and is billed exactly as before:
:func:`compute_baseline_excess_charges` returns zero for its buildings. CAIRO
reads only the URDB keys it knows, so the key does not affect it.

The baseline comes from the same year of consumption as the charge months.
PSE&G's tariff compares each winter month with the *preceding* summer; with
one simulated weather year, January through May are compared with that
year's summer instead.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass

import polars as pl

BLDG_ID = "bldg_id"

BASELINE_EXCESS_CHARGE_KEY = "customer_baseline_excess_charge"
BASELINE_EXCESS_RATE_UNIT = "$/kWh"
_ENTRY_FIELDS = ("name", "baseline_months", "rate_unit", "rate_by_month")

BASELINE_EXCESS_KWH_COL = "baseline_excess_kwh"
BASELINE_EXCESS_CHARGE_COL = "gas_baseline_excess_charge"

# ResStock simulates an 8,760-hour year, so February has 28 days.
DAYS_IN_MONTH: dict[int, int] = {1: 31, 2: 28, 3: 31, 4: 30, 5: 31, 6: 30, 7: 31, 8: 31, 9: 30, 10: 31, 11: 30, 12: 31}


@dataclass(frozen=True)
class BaselineExcessCharge:
    """One tariff's charge on use above each customer's own baseline.

    Attributes
    ----------
    name:
        What the utility's tariff calls the charge, e.g. "Balancing Charge".
    baseline_months:
        Months (1-12) whose average daily use is the customer's baseline.
    rate_per_kwh_by_month:
        $/kWh for each month (1-12) the charge is billed in.
    """

    name: str
    baseline_months: tuple[int, ...]
    rate_per_kwh_by_month: Mapping[int, float]

    @property
    def charge_months(self) -> tuple[int, ...]:
        return tuple(sorted(self.rate_per_kwh_by_month))

    def to_tariff_entry(self) -> dict:
        """Return the value to store under :data:`BASELINE_EXCESS_CHARGE_KEY` in a tariff JSON."""
        return {
            "name": self.name,
            "baseline_months": list(self.baseline_months),
            "rate_unit": BASELINE_EXCESS_RATE_UNIT,
            "rate_by_month": {str(m): self.rate_per_kwh_by_month[m] for m in self.charge_months},
        }


def _as_month(value: object, what: str) -> int:
    """Return *value* (an int, or a string of digits as in a JSON key) as a month number."""
    month = 0
    if isinstance(value, int) and not isinstance(value, bool):
        month = value
    elif isinstance(value, str) and value.strip().isdecimal():
        month = int(value)
    if not 1 <= month <= 12:
        raise ValueError(f"{what}: {value!r} is not a month number from 1 to 12")
    return month


def _unwrap_tariff(tariff: Mapping) -> Mapping:
    """Return the tariff dict itself, out of the ``{"items": [...]}`` envelope if it has one."""
    if isinstance(tariff.get("items"), list) and tariff["items"]:
        return tariff["items"][0]
    return tariff


def has_baseline_excess_charge(tariff: Mapping) -> bool:
    """Say whether a tariff JSON has a customer baseline excess charge entry, valid or not.

    For a caller that must not bill the tariff without the charge: use this
    to decide that first, then :func:`parse_baseline_excess_charge` to read it.
    """
    return BASELINE_EXCESS_CHARGE_KEY in _unwrap_tariff(tariff)


def parse_baseline_excess_charge(tariff: Mapping, tariff_key: str = "") -> BaselineExcessCharge | None:
    """Read a tariff's customer baseline excess charge, or return None if it has none.

    *tariff* is a gas tariff JSON as a dict, with or without the
    ``{"items": [...]}`` envelope. *tariff_key* is only used in error messages.

    Raises
    ------
    ValueError
        If the entry is present but malformed. A wrong entry would bill a
        wrong charge without any other sign, so nothing is guessed.
    """
    tariff = _unwrap_tariff(tariff)
    if BASELINE_EXCESS_CHARGE_KEY not in tariff:
        return None

    where = f"{tariff_key or 'tariff'} {BASELINE_EXCESS_CHARGE_KEY}"
    entry = tariff[BASELINE_EXCESS_CHARGE_KEY]
    if not isinstance(entry, Mapping):
        raise ValueError(f"{where}: expected an object, got {type(entry).__name__}")
    missing = [k for k in _ENTRY_FIELDS if k not in entry]
    if missing:
        raise ValueError(f"{where}: missing {', '.join(missing)}")
    unknown = sorted(str(k) for k in entry if k not in _ENTRY_FIELDS)
    if unknown:
        raise ValueError(f"{where}: unknown field(s) {', '.join(unknown)}")
    if entry["rate_unit"] != BASELINE_EXCESS_RATE_UNIT:
        raise ValueError(f"{where}: rate_unit must be {BASELINE_EXCESS_RATE_UNIT!r}, got {entry['rate_unit']!r}")
    name = entry["name"]
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"{where}: name must be the utility's name for the charge, got {name!r}")

    raw_baseline = entry["baseline_months"]
    if not isinstance(raw_baseline, list) or not raw_baseline:
        raise ValueError(f"{where}: baseline_months must be a non-empty list of months")
    baseline_months = tuple(_as_month(m, f"{where} baseline_months") for m in raw_baseline)
    if len(set(baseline_months)) != len(baseline_months):
        raise ValueError(f"{where}: baseline_months repeats a month")

    raw_rates = entry["rate_by_month"]
    if not isinstance(raw_rates, Mapping) or not raw_rates:
        raise ValueError(f"{where}: rate_by_month must be a non-empty object of month -> $/kWh")
    rates: dict[int, float] = {}
    for raw_month, raw_rate in raw_rates.items():
        month = _as_month(raw_month, f"{where} rate_by_month")
        if isinstance(raw_rate, bool) or not isinstance(raw_rate, int | float) or not math.isfinite(raw_rate):
            raise ValueError(f"{where}: rate for month {month} must be a number, got {raw_rate!r}")
        if month in rates:
            raise ValueError(f"{where}: rate_by_month repeats month {month}")
        rates[month] = float(raw_rate)

    overlap = sorted(set(baseline_months) & set(rates))
    if overlap:
        raise ValueError(f"{where}: months {overlap} are both baseline months and charge months")

    return BaselineExcessCharge(name=name.strip(), baseline_months=baseline_months, rate_per_kwh_by_month=rates)


def baseline_excess_charges_by_tariff(tariffs: Mapping[str, Mapping]) -> dict[str, BaselineExcessCharge]:
    """Return ``{tariff_key: BaselineExcessCharge}`` for the tariffs that have one.

    An empty result means no tariff bills such a charge.
    """
    found: dict[str, BaselineExcessCharge] = {}
    for tariff_key, tariff in tariffs.items():
        charge = parse_baseline_excess_charge(tariff, tariff_key)
        if charge is not None:
            found[tariff_key] = charge
    return found


def _check_days_in_month(days_in_month: Mapping[int, int]) -> None:
    bad = [m for m in range(1, 13) if not isinstance(days_in_month.get(m), int) or days_in_month[m] <= 0]
    if bad or len(days_in_month) != 12:
        raise ValueError(f"days_in_month must give a positive whole number of days for each month 1-12; bad: {bad}")


def compute_baseline_excess_charges(
    monthly_gas: pl.LazyFrame,
    gas_tariff_map: pl.DataFrame | pl.LazyFrame,
    tariffs: Mapping[str, Mapping],
    *,
    consumption_col: str = "gas_kwh",
    days_in_month: Mapping[int, int] = DAYS_IN_MONTH,
) -> pl.LazyFrame:
    """Compute each building's monthly charge on use above its own baseline.

    For a building on a tariff with a customer baseline excess charge:

    - baseline = its use over the tariff's baseline months / the days in
      them, never below zero;
    - in each charge month, excess = use above baseline x days in the
      month, never below zero;
    - charge = excess x that month's rate.

    Buildings on any other tariff, and months outside the charge months, get
    zero. If no tariff in *tariffs* has the charge, every row is zero and
    *gas_tariff_map* is not read at all.

    Parameters
    ----------
    monthly_gas:
        One row per building and month: ``(bldg_id, month [1-12],
        <consumption_col> [kWh])``. Null consumption counts as zero.
    gas_tariff_map:
        ``(bldg_id, tariff_key)``, one row per building. A building not in
        the map, or with a null key, gets zero.
    tariffs:
        ``{tariff_key: tariff JSON dict}`` for every key in the map.
    consumption_col:
        Name of the kWh column in *monthly_gas*.
    days_in_month:
        Days in each month (1-12). Defaults to a 365-day year.

    Returns
    -------
    LazyFrame with one row per row of *monthly_gas*::

        bldg_id, month [Int8], baseline_excess_kwh, gas_baseline_excess_charge

    Input the rule cannot be applied to gives null, so the gap shows up
    instead of being billed as if it were zero use:

    - a building without exactly one row for each baseline month gets null
      in its charge months;
    - a building-month that appears more than once gets null in a charge
      month.

    NaN consumption is not treated as zero: it gives NaN for that month, and
    for all the building's charge months if it is in a baseline month.

    Raises
    ------
    ValueError
        If a tariff's entry is malformed, *days_in_month* is incomplete, the
        map lists a building twice, or the map names a tariff that is not in
        *tariffs* (it might have the charge).
    """
    use = monthly_gas.select(
        pl.col(BLDG_ID),
        pl.col("month").cast(pl.Int8),
        pl.col(consumption_col).cast(pl.Float64).fill_null(0.0).alias("_kwh"),
    )

    charges = baseline_excess_charges_by_tariff(tariffs)
    if not charges:
        return use.select(
            BLDG_ID,
            "month",
            pl.lit(0.0).alias(BASELINE_EXCESS_KWH_COL),
            pl.lit(0.0).alias(BASELINE_EXCESS_CHARGE_COL),
        )

    _check_days_in_month(days_in_month)
    bldg_dtype = monthly_gas.collect_schema()[BLDG_ID]
    tariff_map = gas_tariff_map.lazy().select(pl.col(BLDG_ID).cast(bldg_dtype), pl.col("tariff_key")).collect()
    if tariff_map[BLDG_ID].is_duplicated().any():
        dupes = tariff_map.filter(pl.col(BLDG_ID).is_duplicated())[BLDG_ID].unique().sort().head(5).to_list()
        raise ValueError(f"gas_tariff_map lists a building more than once, e.g. {dupes}")
    unknown = sorted(set(tariff_map["tariff_key"].drop_nulls().unique().to_list()) - set(tariffs))
    if unknown:
        raise ValueError(f"gas_tariff_map names tariffs that are not in tariffs: {unknown}")

    key_schema = {"tariff_key": pl.String, "month": pl.Int8}
    rate_table = pl.DataFrame(
        [
            {"tariff_key": key, "month": month, "_rate": rate}
            for key, charge in charges.items()
            for month, rate in charge.rate_per_kwh_by_month.items()
        ],
        schema={**key_schema, "_rate": pl.Float64},
    )
    baseline_table = pl.DataFrame(
        [
            {
                "tariff_key": key,
                "month": month,
                "_n_baseline_months": len(charge.baseline_months),
                "_baseline_days": sum(days_in_month[m] for m in charge.baseline_months),
            }
            for key, charge in charges.items()
            for month in charge.baseline_months
        ],
        schema={**key_schema, "_n_baseline_months": pl.Int64, "_baseline_days": pl.Int64},
    )
    days_table = pl.DataFrame(
        {"month": list(days_in_month), "_days": list(days_in_month.values())},
        schema={"month": pl.Int8, "_days": pl.Int64},
    )

    with_tariff = use.join(tariff_map.lazy(), on=BLDG_ID, how="left")

    # Average daily use over the baseline months; null unless each baseline month has exactly one row.
    n_months = pl.col("_n_baseline_months").first()
    baseline = (
        with_tariff.join(baseline_table.lazy(), on=["tariff_key", "month"], how="inner")
        .group_by(BLDG_ID)
        .agg(
            pl.when((pl.len() == n_months) & (pl.col("month").n_unique() == n_months))
            .then((pl.col("_kwh").sum() / pl.col("_baseline_days").first()).clip(lower_bound=0.0))
            .alias("_baseline_kwh_per_day")
        )
    )

    excess = (pl.col("_kwh") - pl.col("_baseline_kwh_per_day") * pl.col("_days")).clip(lower_bound=0.0)
    return (
        with_tariff.with_columns((pl.len().over(BLDG_ID, "month") > 1).alias("_duplicated"))
        .join(rate_table.lazy(), on=["tariff_key", "month"], how="left")
        .join(baseline, on=BLDG_ID, how="left")
        .join(days_table.lazy(), on="month", how="left")
        .with_columns(
            pl.when(pl.col("_rate").is_null())
            .then(0.0)
            .when(pl.col("_duplicated"))
            .then(None)
            .otherwise(excess)
            .alias(BASELINE_EXCESS_KWH_COL)
        )
        .with_columns(
            (pl.col(BASELINE_EXCESS_KWH_COL) * pl.col("_rate").fill_null(0.0)).alias(BASELINE_EXCESS_CHARGE_COL)
        )
        .select(BLDG_ID, "month", BASELINE_EXCESS_KWH_COL, BASELINE_EXCESS_CHARGE_COL)
    )
