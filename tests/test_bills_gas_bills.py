"""Unit tests for the shared gas bill calculations (the customer baseline excess charge).

Uses synthetic data: no S3, no ResStock mount.

Sections: reading the entry from a tariff JSON; the rule; which buildings and
months are charged; irregular input; invariants on random data.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from utils.bills.gas_bills import (
    BASELINE_EXCESS_CHARGE_COL,
    BASELINE_EXCESS_CHARGE_KEY,
    BASELINE_EXCESS_KWH_COL,
    BLDG_ID,
    DAYS_IN_MONTH,
    BaselineExcessCharge,
    baseline_excess_charges_by_tariff,
    compute_baseline_excess_charges,
    parse_baseline_excess_charge,
)

SUMMER = [6, 7, 8, 9]
WINTER = [10, 11, 12, 1, 2, 3, 4, 5]
ZERO = (0.0, 0.0)
NULL = (None, None)

# 122 kWh over the 122 summer days: a baseline of exactly 1 kWh a day.
FLAT_SUMMER: dict[int, float | None] = {6: 30.0, 7: 31.0, 8: 31.0, 9: 30.0}

Use = Mapping[int, Mapping[int, float | None]]
Result = dict[tuple[object, object], tuple[float | None, float | None]]


def _entry(rates: Mapping[int, float] | None = None, baseline: list[int] | None = None, **fields: object) -> dict:
    """A customer baseline excess charge entry as it appears in a tariff JSON.

    *fields* replace or add whole fields, for malformed entries.
    """
    rates = dict.fromkeys(WINTER, 0.01) if rates is None else rates
    return {
        "name": "Balancing Charge",
        "baseline_months": SUMMER if baseline is None else baseline,
        "rate_unit": "$/kWh",
        "rate_by_month": {str(m): r for m, r in rates.items()},
        **fields,
    }


def _entry_without(field: str) -> dict:
    return {k: v for k, v in _entry().items() if k != field}


def _tariff(entry: object = None) -> dict:
    """A minimal gas tariff dict, with the charge if *entry* is given."""
    tariff: dict = {"energyratestructure": [[{"rate": 0.03, "unit": "kWh"}]], "fixedchargefirstmeter": 9.38}
    if entry is not None:
        tariff[BASELINE_EXCESS_CHARGE_KEY] = entry
    return tariff


def _monthly(use_by_bldg: Use) -> pl.LazyFrame:
    """Monthly gas use: ``{bldg_id: {month: kWh}}`` -> LazyFrame."""
    rows = [{BLDG_ID: b, "month": m, "gas_kwh": kwh} for b, months in use_by_bldg.items() for m, kwh in months.items()]
    return pl.LazyFrame(rows, schema={BLDG_ID: pl.Int64, "month": pl.Int8, "gas_kwh": pl.Float64})


def _rows(rows: Sequence[tuple[int, int | None, float | None]]) -> pl.LazyFrame:
    """Monthly gas use from explicit ``(bldg_id, month, kWh)`` rows, for duplicated or odd rows."""
    return pl.LazyFrame(rows, schema={BLDG_ID: pl.Int64, "month": pl.Int8, "gas_kwh": pl.Float64}, orient="row")


def _tariff_map(keys: Mapping[int, str | None]) -> pl.DataFrame:
    return pl.DataFrame(
        {BLDG_ID: list(keys), "tariff_key": list(keys.values())}, schema={BLDG_ID: pl.Int64, "tariff_key": pl.String}
    )


def _collect(lf: pl.LazyFrame) -> pl.DataFrame:
    df = lf.collect()
    assert df.columns == [BLDG_ID, "month", BASELINE_EXCESS_KWH_COL, BASELINE_EXCESS_CHARGE_COL]
    assert df.schema["month"] == pl.Int8
    assert df.schema[BASELINE_EXCESS_KWH_COL] == pl.Float64
    assert df.schema[BASELINE_EXCESS_CHARGE_COL] == pl.Float64
    return df


def _result(lf: pl.LazyFrame) -> Result:
    """Collect to ``{(bldg_id, month): (baseline_excess_kwh, gas_baseline_excess_charge)}``."""
    df = _collect(lf)
    out = {(r[0], r[1]): (r[2], r[3]) for r in df.iter_rows()}
    assert len(out) == df.height, "a building-month appears more than once"
    return out


def _run(
    use: Use, keys: Mapping[int, str | None] | None = None, tariffs: Mapping[str, Mapping] | None = None
) -> Result:
    """Run on *use*, by default with every building on one tariff ``t`` charging $0.01/kWh in winter."""
    keys = dict.fromkeys(use, "t") if keys is None else keys
    tariffs = {"t": _tariff(_entry())} if tariffs is None else tariffs
    return _result(compute_baseline_excess_charges(_monthly(use), _tariff_map(keys), tariffs))


def _is_nan(pair: tuple[float | None, float | None]) -> bool:
    return all(v is not None and math.isnan(v) for v in pair)


# ---------------------------------------------------------------------------
# Reading the entry from a tariff JSON
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("tariff", [{}, _tariff(), {"items": []}, {"items": [_tariff()]}])
def test_tariff_without_the_key_has_no_charge(tariff: dict) -> None:
    assert parse_baseline_excess_charge(tariff) is None


def test_parse_reads_name_months_and_rates() -> None:
    charge = parse_baseline_excess_charge(_tariff(_entry({10: 0.02, 1: 0.03})))

    assert charge == BaselineExcessCharge(
        name="Balancing Charge", baseline_months=(6, 7, 8, 9), rate_per_kwh_by_month={10: 0.02, 1: 0.03}
    )
    assert charge is not None and charge.charge_months == (1, 10)


def test_parse_reads_inside_the_items_envelope() -> None:
    charge = parse_baseline_excess_charge({"items": [_tariff(_entry({10: 0.02}))]})

    assert charge is not None and charge.rate_per_kwh_by_month == {10: 0.02}


def test_month_keys_may_be_text_or_numbers() -> None:
    """JSON object keys are text; a dict built in Python may use ints."""
    entry = _entry(baseline=[6], rate_by_month={"1": 0.01, 2: 0.02, " 3 ": 0.03})

    charge = parse_baseline_excess_charge({BASELINE_EXCESS_CHARGE_KEY: entry})

    assert charge is not None and charge.rate_per_kwh_by_month == {1: 0.01, 2: 0.02, 3: 0.03}


def test_zero_negative_and_whole_number_rates_are_allowed() -> None:
    charge = parse_baseline_excess_charge(_tariff(_entry({1: 0, 2: -0.005, 3: 1})))

    assert charge is not None and charge.rate_per_kwh_by_month == {1: 0.0, 2: -0.005, 3: 1.0}
    assert all(isinstance(r, float) for r in charge.rate_per_kwh_by_month.values())


def test_baseline_can_be_one_month_or_scattered_months() -> None:
    one = parse_baseline_excess_charge(_tariff(_entry({1: 0.01}, baseline=[7])))
    scattered = parse_baseline_excess_charge(_tariff(_entry({1: 0.01}, baseline=[12, 3, 8])))

    assert one is not None and one.baseline_months == (7,)
    assert scattered is not None and scattered.baseline_months == (12, 3, 8)


def test_all_other_months_can_be_charge_months() -> None:
    charge = parse_baseline_excess_charge(_tariff(_entry(dict.fromkeys(range(2, 13), 0.01), baseline=[1])))

    assert charge is not None and charge.charge_months == tuple(range(2, 13))


def test_entry_round_trips_through_json() -> None:
    charge = BaselineExcessCharge("Balancing Charge", (6, 7, 8, 9), dict.fromkeys(WINTER, 0.003225))

    tariff = json.loads(json.dumps({BASELINE_EXCESS_CHARGE_KEY: charge.to_tariff_entry()}))

    assert parse_baseline_excess_charge(tariff) == charge


def test_to_tariff_entry_layout() -> None:
    charge = BaselineExcessCharge("Balancing Charge", (6, 7), {10: 0.2, 1: 0.1})

    assert charge.to_tariff_entry() == {
        "name": "Balancing Charge",
        "baseline_months": [6, 7],
        "rate_unit": "$/kWh",
        "rate_by_month": {"1": 0.1, "10": 0.2},
    }


def test_only_tariffs_with_the_key_are_returned() -> None:
    found = baseline_excess_charges_by_tariff({"with": _tariff(_entry()), "without": _tariff(), "null": {}})

    assert list(found) == ["with"]
    assert baseline_excess_charges_by_tariff({"a": _tariff(), "b": _tariff()}) == {}
    assert baseline_excess_charges_by_tariff({}) == {}


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        # not an object
        ("0.094491", "expected an object, got str"),
        ([6, 7, 8, 9], "expected an object, got list"),
        (0.01, "expected an object, got float"),
        # fields
        (_entry_without("name"), "missing name$"),
        (_entry_without("baseline_months"), "missing baseline_months$"),
        (_entry_without("rate_unit"), "missing rate_unit$"),
        (_entry_without("rate_by_month"), "missing rate_by_month$"),
        ({}, "missing name, baseline_months, rate_unit, rate_by_month$"),
        (_entry(baseline_month=[6]), r"unknown field\(s\) baseline_month$"),
        (_entry(charge_months=WINTER, rate=0.01), r"unknown field\(s\) charge_months, rate$"),
        # unit
        (_entry(rate_unit="$/therm"), r"rate_unit must be '\$/kWh', got '\$/therm'"),
        (_entry(rate_unit=None), r"rate_unit must be '\$/kWh', got None"),
        # name: every entry says which of the utility's charges it is
        (_entry(name=""), "name must be the utility's name for the charge, got ''"),
        (_entry(name="   "), "name must be the utility's name for the charge"),
        (_entry(name=None), "name must be the utility's name for the charge, got None"),
        (_entry(name=17), "name must be the utility's name for the charge, got 17"),
        (_entry(name=["Balancing Charge"]), "name must be the utility's name for the charge"),
        # baseline months
        (_entry(baseline=[]), "baseline_months must be a non-empty list"),
        (_entry(baseline_months="6789"), "baseline_months must be a non-empty list"),
        (_entry(baseline_months={"6": 1}), "baseline_months must be a non-empty list"),
        (_entry(baseline_months=None), "baseline_months must be a non-empty list"),
        (_entry(baseline_months=6), "baseline_months must be a non-empty list"),
        (_entry(baseline=[6, 6]), "baseline_months repeats a month"),
        (_entry(baseline_months=[6, "6"]), "baseline_months repeats a month"),
        (_entry(baseline=[6, 13]), "13 is not a month number"),
        (_entry(baseline=[0]), "0 is not a month number"),
        (_entry(baseline=[-6]), "-6 is not a month number"),
        (_entry(baseline_months=[6.5]), "6.5 is not a month number"),
        (_entry(baseline_months=[6.0]), "6.0 is not a month number"),
        (_entry(baseline_months=[True]), "True is not a month number"),
        (_entry(baseline_months=["June"]), "'June' is not a month number"),
        (_entry(baseline_months=[None]), "None is not a month number"),
        (_entry(baseline_months=[[6]]), r"\[6\] is not a month number"),
        # rates
        (_entry(rate_by_month={}), "rate_by_month must be a non-empty object"),
        (_entry(rate_by_month=[0.01] * 12), "rate_by_month must be a non-empty object"),
        (_entry(rate_by_month=0.01), "rate_by_month must be a non-empty object"),
        (_entry(rate_by_month=None), "rate_by_month must be a non-empty object"),
        (_entry(rate_by_month={"Oct": 0.01}), "'Oct' is not a month number"),
        (_entry(rate_by_month={"0": 0.01}), "'0' is not a month number"),
        (_entry(rate_by_month={"13": 0.01}), "'13' is not a month number"),
        (_entry(rate_by_month={"1.0": 0.01}), "'1.0' is not a month number"),
        (_entry(rate_by_month={"-1": 0.01}), "'-1' is not a month number"),
        (_entry(rate_by_month={"": 0.01}), "'' is not a month number"),
        (_entry(rate_by_month={"10": "0.01"}), "rate for month 10 must be a number, got '0.01'"),
        (_entry(rate_by_month={"10": None}), "rate for month 10 must be a number"),
        (_entry(rate_by_month={"10": True}), "rate for month 10 must be a number"),
        (_entry(rate_by_month={"10": [0.01]}), "rate for month 10 must be a number"),
        (_entry(rate_by_month={"10": float("nan")}), "rate for month 10 must be a number"),
        (_entry(rate_by_month={"10": float("inf")}), "rate for month 10 must be a number"),
        (_entry(rate_by_month={"10": 0.01, "010": 0.02}), "rate_by_month repeats month 10"),
        (_entry(rate_by_month={"10": 0.01, 10: 0.02}), "rate_by_month repeats month 10"),
        # a month cannot be both
        (_entry({6: 0.01, 10: 0.01}), r"months \[6\] are both baseline months and charge months"),
        (_entry(dict.fromkeys(range(1, 13), 0.01)), r"months \[6, 7, 8, 9\] are both"),
    ],
)
def test_parse_rejects_a_malformed_entry(entry: object, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        parse_baseline_excess_charge({BASELINE_EXCESS_CHARGE_KEY: entry}, "pseg_residential")


def test_a_null_entry_is_malformed_not_absent() -> None:
    with pytest.raises(ValueError, match="expected an object, got NoneType"):
        parse_baseline_excess_charge({BASELINE_EXCESS_CHARGE_KEY: None})


def test_name_is_stripped() -> None:
    charge = parse_baseline_excess_charge(_tariff(_entry(name=" Balancing Charge ")))

    assert charge is not None and charge.name == "Balancing Charge"


def test_parse_error_names_the_tariff() -> None:
    with pytest.raises(ValueError, match=r"^pseg_residential customer_baseline_excess_charge: "):
        parse_baseline_excess_charge({BASELINE_EXCESS_CHARGE_KEY: {}}, "pseg_residential")
    with pytest.raises(ValueError, match=r"^tariff customer_baseline_excess_charge: "):
        parse_baseline_excess_charge({BASELINE_EXCESS_CHARGE_KEY: {}})
    with pytest.raises(ValueError, match=r"^bad customer_baseline_excess_charge: "):
        baseline_excess_charges_by_tariff({"good": _tariff(_entry()), "bad": _tariff({})})


def test_committed_gas_tariffs_all_parse() -> None:
    """Every gas tariff JSON in the repo has either no entry or a valid one."""
    root = Path(__file__).resolve().parents[1] / "rate_design" / "hp_rates"
    paths = sorted(root.glob("*/config/tariffs/gas/*.json"))
    assert paths
    for path in paths:
        parse_baseline_excess_charge(json.loads(path.read_text()), path.stem)


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------


def test_charge_is_on_use_above_the_summer_baseline() -> None:
    use = {**FLAT_SUMMER, 1: 100.0, 2: 20.0, 10: 31.0, 11: 40.0}
    rates = {1: 0.10, 2: 0.10, 10: 0.20, 11: 0.20}

    out = _run({1: use}, tariffs={"t": _tariff(_entry(rates))})

    # Baseline is 1 kWh a day.
    assert out[(1, 1)] == pytest.approx((100.0 - 31.0, 69.0 * 0.10))  # above baseline
    assert out[(1, 2)] == ZERO  # 20 kWh is below 28 days of baseline
    assert out[(1, 10)] == ZERO  # exactly at baseline
    assert out[(1, 11)] == pytest.approx((40.0 - 30.0, 10.0 * 0.20))  # each month has its own rate
    assert len(out) == len(use)


def test_baseline_is_total_summer_use_over_total_summer_days() -> None:
    """Not the mean of the months' daily averages, which would be (122/30)/4 = 1.0167 here."""
    out = _run({1: {6: 0.0, 7: 0.0, 8: 0.0, 9: 122.0, 1: 100.0}})

    assert out[(1, 1)][0] == pytest.approx(100.0 - 31.0)


def test_each_month_is_compared_with_its_own_number_of_days() -> None:
    out = _run({1: {**FLAT_SUMMER, 1: 100.0, 2: 100.0, 4: 100.0}})

    assert out[(1, 1)][0] == pytest.approx(100.0 - 31)
    assert out[(1, 2)][0] == pytest.approx(100.0 - 28)
    assert out[(1, 4)][0] == pytest.approx(100.0 - 30)


def test_january_and_december_use_the_same_years_summer() -> None:
    """One simulated year: months before the summer are compared with that same summer."""
    out = _run({1: {**FLAT_SUMMER, 1: 200.0, 12: 200.0}})

    assert out[(1, 1)] == out[(1, 12)] == pytest.approx((169.0, 1.69))


def test_baseline_months_are_never_charged() -> None:
    out = _run({1: {6: 30.0, 7: 31.0, 8: 5000.0, 9: 30.0, 1: 0.0}})

    assert all(out[(1, m)] == ZERO for m in SUMMER)


def test_month_without_a_rate_is_not_charged() -> None:
    out = _run({1: {**FLAT_SUMMER, 4: 300.0, 5: 300.0}}, tariffs={"t": _tariff(_entry({4: 0.01}))})

    assert out[(1, 4)] == pytest.approx((270.0, 2.70))
    assert out[(1, 5)] == ZERO


def test_no_summer_use_charges_all_winter_use() -> None:
    out = _run({1: {6: 0.0, 7: 0.0, 8: 0.0, 9: 0.0, 12: 250.0}})

    assert out[(1, 12)] == pytest.approx((250.0, 2.50))


def test_building_with_no_gas_use_gets_zero_not_null() -> None:
    out = _run({1: dict.fromkeys(range(1, 13), 0.0)})

    assert set(out.values()) == {ZERO}


def test_flat_use_all_year_is_never_charged() -> None:
    """The same use every day sits exactly on the baseline in every month."""
    out = _run({1: {m: 2.5 * DAYS_IN_MONTH[m] for m in range(1, 13)}})

    assert all(excess == pytest.approx(0.0, abs=1e-9) for excess, _ in out.values())


def test_use_just_above_the_baseline_is_charged_only_the_sliver() -> None:
    out = _run({1: {**FLAT_SUMMER, 1: 31.000001, 3: 30.999999}})

    assert out[(1, 1)][0] == pytest.approx(1e-6, rel=1e-3)
    assert out[(1, 3)] == ZERO


def test_zero_rate_reports_the_excess_and_charges_nothing() -> None:
    out = _run({1: {**FLAT_SUMMER, 1: 100.0}}, tariffs={"t": _tariff(_entry({1: 0.0}))})

    assert out[(1, 1)] == pytest.approx((69.0, 0.0))


def test_negative_rate_gives_a_credit() -> None:
    out = _run({1: {**FLAT_SUMMER, 1: 100.0}}, tariffs={"t": _tariff(_entry({1: -0.01}))})

    assert out[(1, 1)] == pytest.approx((69.0, -0.69))


def test_baseline_from_a_single_month() -> None:
    out = _run({1: {7: 62.0, 1: 100.0}}, tariffs={"t": _tariff(_entry({1: 0.01}, baseline=[7]))})

    assert out[(1, 1)][0] == pytest.approx(100.0 - 2.0 * 31)


def test_baseline_from_scattered_months() -> None:
    use = {2: 28.0, 11: 90.0, 5: 500.0}  # (28 + 90) kWh over (28 + 30) days

    out = _run({1: use}, tariffs={"t": _tariff(_entry({5: 0.01}, baseline=[11, 2]))})

    assert out[(1, 5)][0] == pytest.approx(500.0 - 118.0 / 58 * 31)


def test_pseg_balancing_charge_worked_example_in_therms() -> None:
    """PSE&G RSG: $0.094491 per Balancing Use Therm, October through May, against June through September.

    A home using 20 therms in each summer month and 150 therms in January has
    150 - (80 / 122) x 31 = 129.67 Balancing Use Therms, and pays $12.25.
    """
    kwh_per_therm = 29.3001
    charge = BaselineExcessCharge("Balancing Charge", (6, 7, 8, 9), dict.fromkeys(WINTER, 0.094491 / kwh_per_therm))
    use = dict.fromkeys(SUMMER, 20.0 * kwh_per_therm) | {1: 150.0 * kwh_per_therm, 5: 15.0 * kwh_per_therm}

    out = _run({1: use}, tariffs={"pseg": {BASELINE_EXCESS_CHARGE_KEY: charge.to_tariff_entry()}}, keys={1: "pseg"})

    balancing_therms = 150.0 - 80.0 / 122 * 31
    assert balancing_therms == pytest.approx(129.672, abs=1e-3)
    january_kwh, january_charge = out[(1, 1)]
    assert january_kwh is not None and january_charge is not None
    assert january_kwh / kwh_per_therm == pytest.approx(balancing_therms)
    assert january_charge == pytest.approx(balancing_therms * 0.094491)
    assert january_charge == pytest.approx(12.25, abs=0.005)
    assert out[(1, 5)] == ZERO  # 15 therms in May is under 31 days of the 0.656 therm/day baseline


# ---------------------------------------------------------------------------
# Which buildings and months are charged
# ---------------------------------------------------------------------------


def test_each_building_has_its_own_baseline() -> None:
    low = {**FLAT_SUMMER, 1: 310.0}  # 1 kWh a day
    high = {6: 300.0, 7: 310.0, 8: 310.0, 9: 300.0, 1: 310.0}  # 10 kWh a day

    out = _run({1: low, 2: high})

    assert out[(1, 1)] == pytest.approx((279.0, 2.79))
    assert out[(2, 1)] == ZERO


def test_other_tariffs_and_unmapped_buildings_get_zero() -> None:
    use = {**FLAT_SUMMER, 1: 500.0}
    tariffs = {"charged": _tariff(_entry()), "plain": _tariff(), "null_gas_tariff": {}}
    keys = {1: "charged", 2: "plain", 3: "null_gas_tariff", 4: None}  # building 5 is in no map

    out = _run(dict.fromkeys(range(1, 6), use), keys, tariffs)

    assert out[(1, 1)][1] == pytest.approx(4.69)
    for bldg in (2, 3, 4, 5):
        assert all(out[(bldg, m)] == ZERO for m in use)
    assert len(out) == 5 * len(use)


def test_uncharged_building_with_missing_months_still_gets_zero() -> None:
    """Gaps only matter for a building the charge applies to."""
    tariffs = {"plain": _tariff(), "charged": _tariff(_entry())}

    out = _run({1: {1: 500.0}, 2: {1: 500.0}}, {1: "plain", 2: "charged"}, tariffs)

    assert out[(1, 1)] == ZERO
    assert out[(2, 1)] == NULL


def test_no_tariff_with_the_charge_returns_zero_for_every_row() -> None:
    use = {**FLAT_SUMMER, 1: 500.0}

    out = _run({1: use, 2: use}, {1: "a", 2: "b"}, {"a": _tariff(), "b": _tariff()})

    assert len(out) == 2 * len(use)
    assert set(out.values()) == {ZERO}


def test_no_tariff_with_the_charge_never_reads_the_tariff_map() -> None:
    """States without the charge cannot be broken by anything in the map."""
    use = {**FLAT_SUMMER, 1: 500.0}
    unusable_map = pl.DataFrame({"not_bldg_id": [1, 1], "not_tariff_key": ["x", "y"]})

    out = _result(compute_baseline_excess_charges(_monthly({1: use}), unusable_map, {"a": _tariff()}))

    assert set(out.values()) == {ZERO}
    assert _result(compute_baseline_excess_charges(_monthly({1: use}), unusable_map, {})) == out


def test_two_tariffs_can_have_different_months_and_rates() -> None:
    use = dict.fromkeys(range(1, 13), 310.0) | {1: 0.0, 2: 0.0, 12: 400.0}
    tariffs = {
        "summer_base": _tariff(_entry({12: 0.01})),
        "winter_base": _tariff(_entry({7: 0.05}, baseline=[1, 2])),
    }

    out = _run({1: use, 2: use}, {1: "summer_base", 2: "winter_base"}, tariffs)

    # Building 1: baseline 1240 kWh / 122 days; building 2: baseline 0.
    december_excess = 400.0 - 1240.0 / 122 * 31
    assert out[(1, 12)] == pytest.approx((december_excess, december_excess * 0.01))
    assert out[(1, 7)] == ZERO
    assert out[(2, 7)] == pytest.approx((310.0, 15.5))
    assert out[(2, 12)] == ZERO


def test_row_order_does_not_matter() -> None:
    use = {b: {m: float((b * 37 + m * 91) % 400) for m in range(1, 13)} for b in range(1, 9)}
    ordered = _monthly(use)
    shuffled = ordered.collect().sample(fraction=1.0, shuffle=True, seed=3).lazy()
    tariff_map, tariffs = _tariff_map(dict.fromkeys(use, "t")), {"t": _tariff(_entry())}

    a = _result(compute_baseline_excess_charges(ordered, tariff_map, tariffs))
    b = _result(compute_baseline_excess_charges(shuffled, tariff_map.reverse(), tariffs))

    assert a.keys() == b.keys()
    assert all(b[k] == pytest.approx(a[k]) for k in a)
    assert any(excess for excess, _ in a.values())


def test_buildings_do_not_affect_each_other() -> None:
    """One call for everyone equals one call per building."""
    use = {b: {m: float((b * 53 + m * 29) % 300) for m in range(1, 13)} for b in range(1, 7)}

    together = _run(use)
    apart: Result = {}
    for b, months in use.items():
        apart |= _run({b: months})

    assert together.keys() == apart.keys()
    assert all(together[k] == pytest.approx(apart[k]) for k in together)


def test_extra_columns_are_ignored() -> None:
    monthly = _monthly({1: {**FLAT_SUMMER, 1: 100.0}}).with_columns(
        pl.lit("x").alias("weather_file"), (pl.col("gas_kwh") * 99).alias("out.electricity.total")
    )
    tariff_map = _tariff_map({1: "t"}).with_columns(pl.lit(252.3).alias("weight"))

    out = _result(compute_baseline_excess_charges(monthly, tariff_map, {"t": _tariff(_entry())}))

    assert out[(1, 1)] == pytest.approx((69.0, 0.69))


def test_consumption_column_tariff_map_and_dtypes_are_flexible() -> None:
    """ResStock's column name, an integer kWh column, Int64 months, a lazy map with Int32 ids."""
    col = "out.natural_gas.total.energy_consumption"
    monthly = pl.LazyFrame({BLDG_ID: [1] * 5, "month": [6, 7, 8, 9, 1], col: [30, 31, 31, 30, 100]})
    assert monthly.collect_schema()[col] == pl.Int64
    tariff_map = pl.LazyFrame({BLDG_ID: [1], "tariff_key": ["t"]}, schema={BLDG_ID: pl.Int32, "tariff_key": pl.String})

    out = _result(compute_baseline_excess_charges(monthly, tariff_map, {"t": _tariff(_entry())}, consumption_col=col))

    assert out[(1, 1)] == pytest.approx((69.0, 0.69))


def test_building_ids_can_be_text() -> None:
    monthly = pl.LazyFrame(
        {BLDG_ID: ["a"] * 5 + ["b"] * 5, "month": [6, 7, 8, 9, 1] * 2, "gas_kwh": [30.0, 31.0, 31.0, 30.0, 100.0] * 2}
    )
    tariff_map = pl.DataFrame({BLDG_ID: ["a", "b"], "tariff_key": ["t", "plain"]})

    out = _result(compute_baseline_excess_charges(monthly, tariff_map, {"t": _tariff(_entry()), "plain": _tariff()}))

    assert out[("a", 1)] == pytest.approx((69.0, 0.69))
    assert out[("b", 1)] == ZERO


def test_empty_input_gives_an_empty_result() -> None:
    empty = _monthly({})

    with_charge = _collect(compute_baseline_excess_charges(empty, _tariff_map({}), {"t": _tariff(_entry())}))
    without = _collect(compute_baseline_excess_charges(empty, _tariff_map({}), {"t": _tariff()}))

    assert with_charge.height == without.height == 0


def test_result_is_lazy() -> None:
    lf = compute_baseline_excess_charges(_monthly({1: FLAT_SUMMER}), _tariff_map({1: "t"}), {"t": _tariff(_entry())})

    assert isinstance(lf, pl.LazyFrame)


# ---------------------------------------------------------------------------
# Irregular input
# ---------------------------------------------------------------------------


def test_null_consumption_counts_as_zero() -> None:
    out = _run({1: {6: None, 7: 31.0, 8: 31.0, 9: 30.0, 1: None, 3: 100.0}})

    assert out[(1, 1)] == ZERO
    assert out[(1, 3)][0] == pytest.approx(100.0 - 92.0 / 122 * 31)


def test_nan_in_a_charge_month_stays_nan_for_that_month_only() -> None:
    out = _run({1: {**FLAT_SUMMER, 1: float("nan"), 2: 100.0}})

    assert _is_nan(out[(1, 1)])
    assert out[(1, 2)] == pytest.approx((72.0, 0.72))


def test_nan_in_a_baseline_month_makes_every_charge_month_nan() -> None:
    out = _run({1: {6: float("nan"), 7: 31.0, 8: 31.0, 9: 30.0, 1: 100.0, 2: 100.0}, 2: {**FLAT_SUMMER, 1: 100.0}})

    assert _is_nan(out[(1, 1)]) and _is_nan(out[(1, 2)])
    assert out[(1, 6)] == ZERO  # baseline months are still not charged
    assert out[(2, 1)] == pytest.approx((69.0, 0.69))  # the other building is unaffected


def test_negative_use_in_a_charge_month_is_not_a_credit() -> None:
    out = _run({1: {**FLAT_SUMMER, 1: -50.0}})

    assert out[(1, 1)] == ZERO


def test_negative_summer_use_floors_the_baseline_at_zero() -> None:
    """A negative baseline would charge more kWh than the month used."""
    all_negative = {6: -10.0, 7: -10.0, 8: -10.0, 9: -10.0, 1: 100.0}
    net_negative = {6: -200.0, 7: 31.0, 8: 31.0, 9: 30.0, 1: 100.0}

    out = _run({1: all_negative, 2: net_negative})

    assert out[(1, 1)] == pytest.approx((100.0, 1.00))
    assert out[(2, 1)] == pytest.approx((100.0, 1.00))


def test_negative_month_within_a_positive_summer_still_lowers_the_baseline() -> None:
    out = _run({1: {6: -30.0, 7: 31.0, 8: 31.0, 9: 30.0, 1: 100.0}})  # 62 kWh over 122 days

    assert out[(1, 1)][0] == pytest.approx(100.0 - 62.0 / 122 * 31)


def test_missing_baseline_month_gives_null_not_a_lower_baseline() -> None:
    out = _run({1: {6: 30.0, 7: 31.0, 8: 31.0, 1: 100.0, 2: 5.0}})  # no September row

    assert out[(1, 1)] == NULL
    assert out[(1, 2)] == NULL  # even a month that would be under any baseline
    assert out[(1, 6)] == ZERO


def test_no_baseline_rows_at_all_gives_null() -> None:
    out = _run({1: {1: 100.0, 4: 10.0}, 2: {**FLAT_SUMMER, 1: 100.0}})

    assert out[(1, 1)] == NULL and out[(1, 4)] == NULL
    assert out[(2, 1)] == pytest.approx((69.0, 0.69))


def test_only_baseline_rows_is_fine() -> None:
    out = _run({1: FLAT_SUMMER})

    assert out == dict.fromkeys(((1, m) for m in SUMMER), ZERO)


def _one_building(
    rows: Sequence[tuple[int, int | None, float | None]], rates: Mapping[int, float] | None = None
) -> pl.DataFrame:
    return _collect(
        compute_baseline_excess_charges(_rows(rows), _tariff_map({1: "t"}), {"t": _tariff(_entry(rates))})
    ).sort("month", BASELINE_EXCESS_KWH_COL, nulls_last=True)


def _charges(df: pl.DataFrame, month: int) -> list[float | None]:
    return df.filter(pl.col("month") == month)[BASELINE_EXCESS_CHARGE_COL].to_list()


def test_duplicated_baseline_month_gives_null() -> None:
    """Five summer rows: the baseline cannot be trusted, so nothing is billed from it."""
    rows = [(1, 6, 30.0), (1, 6, 30.0), (1, 7, 31.0), (1, 8, 31.0), (1, 9, 30.0), (1, 1, 100.0)]

    out = _one_building(rows)

    assert out.height == len(rows)
    assert _charges(out, 1) == [None]
    assert _charges(out, 6) == [0.0, 0.0]


def test_duplicate_that_hides_a_missing_baseline_month_gives_null() -> None:
    """Four summer rows, but June twice and no September."""
    rows = [(1, 6, 30.0), (1, 6, 30.0), (1, 7, 31.0), (1, 8, 31.0), (1, 1, 100.0)]

    out = _one_building(rows)

    assert _charges(out, 1) == [None]


def test_duplicated_charge_month_gives_null_for_that_month_only() -> None:
    rows = [(1, m, kwh) for m, kwh in FLAT_SUMMER.items()] + [(1, 1, 100.0), (1, 1, 100.0), (1, 2, 100.0)]

    out = _one_building(rows)

    assert _charges(out, 1) == [None, None]
    assert _charges(out, 2) == pytest.approx([0.72])


def test_duplicated_month_that_is_not_charged_stays_zero() -> None:
    rows = [(1, m, kwh) for m, kwh in FLAT_SUMMER.items()] + [(1, 3, 100.0), (1, 3, 100.0), (1, 1, 100.0)]

    out = _one_building(rows, rates={1: 0.01})  # March has no rate

    assert _charges(out, 3) == [0.0, 0.0]
    assert _charges(out, 1) == pytest.approx([0.69])


def test_rows_with_impossible_or_null_months_get_zero_and_change_nothing() -> None:
    odd_rows = [(1, 13, 900.0), (1, 0, 900.0), (1, -1, 900.0), (1, None, 900.0)]
    rows = [(1, m, kwh) for m, kwh in FLAT_SUMMER.items()] + [(1, 1, 100.0), *odd_rows]

    out = _one_building(rows)

    assert out.height == len(rows)
    assert out.filter(pl.col("month") == 1)[BASELINE_EXCESS_KWH_COL].to_list() == pytest.approx([69.0])
    odd = out.filter(pl.col("month").is_null() | ~pl.col("month").is_between(1, 12))
    assert odd.height == len(odd_rows)
    assert odd[BASELINE_EXCESS_CHARGE_COL].to_list() == [0.0] * len(odd_rows)


def test_tariff_map_listing_a_building_twice_is_an_error() -> None:
    use = {1: {**FLAT_SUMMER, 1: 100.0}}
    tariffs = {"t": _tariff(_entry()), "plain": _tariff()}
    same = pl.DataFrame({BLDG_ID: [1, 1], "tariff_key": ["t", "t"]})
    conflicting = pl.DataFrame({BLDG_ID: [1, 1, 2], "tariff_key": ["t", "plain", "t"]})

    for tariff_map in (same, conflicting, conflicting.lazy()):
        with pytest.raises(ValueError, match=r"lists a building more than once, e\.g\. \[1\]"):
            compute_baseline_excess_charges(_monthly(use), tariff_map, tariffs)


def test_tariff_map_naming_an_unknown_tariff_is_an_error() -> None:
    """An unknown tariff might have the charge, so it cannot be billed zero."""
    use = {1: {**FLAT_SUMMER, 1: 100.0}, 2: {**FLAT_SUMMER, 1: 100.0}}

    with pytest.raises(ValueError, match=r"not in tariffs: \['pseg_residentail'\]"):
        compute_baseline_excess_charges(
            _monthly(use), _tariff_map({1: "t", 2: "pseg_residentail"}), {"t": _tariff(_entry())}
        )


def test_tariff_map_without_its_columns_is_an_error() -> None:
    with pytest.raises(pl.exceptions.ColumnNotFoundError):
        compute_baseline_excess_charges(
            _monthly({1: FLAT_SUMMER}), pl.DataFrame({BLDG_ID: [1], "tariff": ["t"]}), {"t": _tariff(_entry())}
        )


def test_missing_consumption_column_is_an_error() -> None:
    lf = compute_baseline_excess_charges(
        _monthly({1: FLAT_SUMMER}), _tariff_map({1: "t"}), {"t": _tariff(_entry())}, consumption_col="gas_therms"
    )

    with pytest.raises(pl.exceptions.ColumnNotFoundError):
        lf.collect()


def test_malformed_entry_is_an_error_even_if_no_building_uses_that_tariff() -> None:
    with pytest.raises(ValueError, match=r"^unused customer_baseline_excess_charge: missing"):
        compute_baseline_excess_charges(
            _monthly({1: FLAT_SUMMER}), _tariff_map({1: "plain"}), {"plain": _tariff(), "unused": _tariff({})}
        )


def test_days_in_month_can_be_overridden() -> None:
    use = {**FLAT_SUMMER, 2: 100.0}
    leap = DAYS_IN_MONTH | {2: 29}

    out = _result(
        compute_baseline_excess_charges(
            _monthly({1: use}), _tariff_map({1: "t"}), {"t": _tariff(_entry())}, days_in_month=leap
        )
    )

    assert out[(1, 2)][0] == pytest.approx(100.0 - 29.0)


def test_days_in_month_override_also_changes_the_baseline() -> None:
    """February as the baseline month: 58 kWh over 29 days is 2 kWh a day, over 28 it is 2.07."""
    monthly = _monthly({1: {2: 58.0, 7: 100.0}})
    tariffs = {"t": _tariff(_entry({7: 0.01}, baseline=[2]))}
    tariff_map = _tariff_map({1: "t"})

    normal = _result(compute_baseline_excess_charges(monthly, tariff_map, tariffs))
    leap = _result(compute_baseline_excess_charges(monthly, tariff_map, tariffs, days_in_month=DAYS_IN_MONTH | {2: 29}))

    assert normal[(1, 7)][0] == pytest.approx(100.0 - 58.0 / 28 * 31)
    assert leap[(1, 7)][0] == pytest.approx(100.0 - 2.0 * 31)


@pytest.mark.parametrize(
    "days",
    [
        {m: d for m, d in DAYS_IN_MONTH.items() if m != 2},  # a month missing
        DAYS_IN_MONTH | {2: 0},
        DAYS_IN_MONTH | {2: -28},
        DAYS_IN_MONTH | {2: 28.25},
        DAYS_IN_MONTH | {13: 30},
        {},
    ],
)
def test_incomplete_or_impossible_days_in_month_is_an_error(days: dict) -> None:
    with pytest.raises(ValueError, match="days_in_month must give a positive whole number of days"):
        compute_baseline_excess_charges(
            _monthly({1: FLAT_SUMMER}), _tariff_map({1: "t"}), {"t": _tariff(_entry())}, days_in_month=days
        )


# ---------------------------------------------------------------------------
# Invariants on random data
# ---------------------------------------------------------------------------

DAYS = np.array([DAYS_IN_MONTH[m] for m in range(1, 13)], dtype=float)


def _reference(
    kwh: np.ndarray, baseline_months: list[int], rates: Mapping[int, float]
) -> tuple[np.ndarray, np.ndarray]:
    """The rule written directly in numpy for an ``(n, 12)`` array: returns (excess kWh, charge)."""
    idx = [m - 1 for m in baseline_months]
    baseline = np.clip(kwh[:, idx].sum(axis=1) / DAYS[idx].sum(), 0.0, None)
    rate_row = np.array([rates.get(m, 0.0) for m in range(1, 13)])
    is_charge_month = np.array([m in rates for m in range(1, 13)])
    excess = np.clip(kwh - baseline[:, None] * DAYS, 0.0, None) * is_charge_month
    return excess, excess * rate_row


def _frame(kwh: np.ndarray) -> pl.LazyFrame:
    n = kwh.shape[0]
    return pl.LazyFrame(
        {BLDG_ID: np.repeat(np.arange(n), 12), "month": np.tile(np.arange(1, 13), n), "gas_kwh": kwh.ravel()}
    )


def _arrays(lf: pl.LazyFrame, n: int) -> tuple[np.ndarray, np.ndarray]:
    df = _collect(lf).sort(BLDG_ID, "month")
    assert df.height == n * 12
    assert df.null_count().sum_horizontal().item() == 0
    return (
        df[BASELINE_EXCESS_KWH_COL].to_numpy().reshape(n, 12),
        df[BASELINE_EXCESS_CHARGE_COL].to_numpy().reshape(n, 12),
    )


def _random_use(seed: int, n: int = 150) -> np.ndarray:
    """Winter-heavy, same-every-day, irregular and zero-use buildings, with some zero months."""
    rng = np.random.default_rng(seed)
    kwh = rng.gamma(2.0, 400.0, size=(n, 12)) * (rng.random((n, 12)) > 0.15)
    kwh[: n // 5, 5:9] *= 0.05  # winter-heavy
    kwh[n // 5 : 2 * n // 5, :] = rng.uniform(0, 30, size=(n // 5, 1)) * DAYS  # the same use every day
    kwh[-3:, :] = 0.0  # no gas at all
    return kwh


@pytest.mark.parametrize("seed", [631, 7, 2026])
def test_matches_an_independent_numpy_calculation(seed: int) -> None:
    """Three tariffs (two with different rules, one without), unmapped buildings, shuffled rows."""
    rng = np.random.default_rng(seed)
    kwh = _random_use(seed)
    n = kwh.shape[0]
    rules: dict[str, tuple[list[int], dict[int, float]]] = {
        "pseg_like": (SUMMER, {m: float(rng.uniform(0.002, 0.004)) for m in WINTER}),
        "odd": ([1, 12], {4: 0.0, 7: float(rng.uniform(0.01, 0.02)), 8: -0.01}),
    }
    tariffs = {key: _tariff(_entry(rates, baseline=base)) for key, (base, rates) in rules.items()}
    tariffs["plain"] = _tariff()
    assigned = rng.choice(["pseg_like", "odd", "plain", "unmapped"], size=n)
    tariff_map = pl.DataFrame({BLDG_ID: np.arange(n), "tariff_key": assigned.tolist()}).filter(
        pl.col("tariff_key") != "unmapped"
    )

    expected_excess, expected_charge = np.zeros((n, 12)), np.zeros((n, 12))
    for key, (base, rates) in rules.items():
        on_tariff = assigned == key
        expected_excess[on_tariff], expected_charge[on_tariff] = _reference(kwh[on_tariff], base, rates)

    shuffled = _frame(kwh).collect().sample(fraction=1.0, shuffle=True, seed=seed).lazy()
    excess, charge = _arrays(compute_baseline_excess_charges(shuffled, tariff_map, tariffs), n)

    np.testing.assert_allclose(excess, expected_excess, rtol=1e-12, atol=1e-9)
    np.testing.assert_allclose(charge, expected_charge, rtol=1e-12, atol=1e-9)
    assert (expected_charge > 0).any() and (expected_charge < 0).any()


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_invariants(seed: int) -> None:
    kwh = _random_use(seed)
    n = kwh.shape[0]
    tariffs = {"t": _tariff(_entry(dict.fromkeys(WINTER, 0.003)))}
    tariff_map = _tariff_map(dict.fromkeys(range(n), "t"))

    def run(use: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        return _arrays(compute_baseline_excess_charges(_frame(use), tariff_map, tariffs), n)

    excess, charge = run(kwh)
    is_winter = np.array([m in WINTER for m in range(1, 13)])

    assert np.isfinite(excess).all() and np.isfinite(charge).all()
    assert (excess >= 0).all(), "the excess is never negative"
    assert (excess <= kwh + 1e-9).all(), "no more kWh are charged than the month used"
    assert (excess[:, ~is_winter] == 0).all(), "baseline months are never charged"
    np.testing.assert_allclose(charge, excess * 0.003, rtol=1e-12, atol=1e-12)
    assert (excess[-3:] == 0).all(), "buildings with no gas pay nothing"
    same_every_day = slice(n // 5, 2 * n // 5)
    np.testing.assert_allclose(excess[same_every_day], 0.0, atol=1e-6, err_msg="flat use is never charged")
    assert (excess > 0).any()

    # Doubling all use doubles the excess: the rule has no fixed threshold.
    np.testing.assert_allclose(run(kwh * 2)[0], excess * 2, rtol=1e-9, atol=1e-9)

    # Adding the same use to every day (a new stove) leaves the excess unchanged.
    np.testing.assert_allclose(run(kwh + 7.5 * DAYS)[0], excess, rtol=1e-9, atol=1e-6)

    # More summer use raises the baseline, so it never raises the charge.
    more_summer = kwh.copy()
    more_summer[:, 5:9] += 100.0
    assert (run(more_summer)[0] <= excess + 1e-9).all()

    # More use in one winter month changes only that month, by exactly the extra use if it was already above.
    more_january = kwh.copy()
    more_january[:, 0] += 50.0
    january_excess = run(more_january)[0]
    np.testing.assert_allclose(january_excess[:, 1:], excess[:, 1:], rtol=1e-12, atol=1e-9)
    already_above = excess[:, 0] > 0
    assert already_above.any()
    np.testing.assert_allclose(january_excess[already_above, 0], excess[already_above, 0] + 50.0, rtol=1e-9)


def test_units_do_not_change_the_dollars() -> None:
    """Therms with a $/therm rate give the same charge as kWh with the $/kWh rate."""
    kwh_per_therm = 29.3001
    kwh = _random_use(11, n=40)
    n = kwh.shape[0]
    tariff_map = _tariff_map(dict.fromkeys(range(n), "t"))
    per_kwh = {"t": _tariff(_entry(dict.fromkeys(WINTER, 0.094491 / kwh_per_therm)))}
    per_therm = {"t": _tariff(_entry(dict.fromkeys(WINTER, 0.094491)))}

    _, in_kwh = _arrays(compute_baseline_excess_charges(_frame(kwh), tariff_map, per_kwh), n)
    _, in_therms = _arrays(compute_baseline_excess_charges(_frame(kwh / kwh_per_therm), tariff_map, per_therm), n)

    np.testing.assert_allclose(in_kwh, in_therms, rtol=1e-9, atol=1e-9)
    assert in_kwh.sum() > 0
