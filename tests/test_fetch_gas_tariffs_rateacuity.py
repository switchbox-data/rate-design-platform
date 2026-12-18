"""Tests for gas Rate Acuity fetch script (shortcode resolution and YAML config; no live browser)."""

import dataclasses
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from utils.bills.gas_bills import BASELINE_EXCESS_CHARGE_KEY, parse_baseline_excess_charge
from utils.data_prep.tariffs.gas.fetch_gas_tariffs_rateacuity import (
    BASELINE_EXCESS_CONFIG_FILENAME,
    RATE_CORRECTIONS_CONFIG_FILENAME,
    UTILITY_EMBEDDED_SALES_TAX_RATES,
    UTILITY_PRE_TAX_RATE_NAMES,
    BaselineExcessChargeSource,
    _resolve_utility,
    _season_months,
    apply_rate_corrections,
    load_baseline_excess_config,
    load_config,
    load_rate_corrections,
    parse_start_month,
    relabel_month_columns,
    remove_embedded_sales_tax,
    split_baseline_excess_charge,
    window_months,
)
from utils.utility_codes import get_rate_acuity_utility_names, get_utilities_for_state

# Example dropdown names that might appear in Rate Acuity (or exact candidates we use).
FAKE_UTILITIES_NY = [
    "Consolidated Edison Company of New York",
    "The Brooklyn Union Gas Company",
    "Keyspan Gas East",
    "New York State Electric & Gas",
    "Niagara Mohawk Power Corporation",
    "Rochester Gas and Electric",
    "Central Hudson Gas & Electric",
    "Orange and Rockland Utilities",
    "National Fuel Gas",
]

FAKE_UTILITIES_RI = [
    "Rhode Island Energy (formally National Grid)",
    "The Narragansett Electric Company",
]


@pytest.mark.parametrize(
    "shortcode,expected_match",
    [
        ("coned", "Consolidated Edison Company of New York"),
        ("kedny", "The Brooklyn Union Gas Company"),
        ("kedli", "Keyspan Gas East"),
        ("nyseg", "New York State Electric & Gas"),
        ("nimo", "Niagara Mohawk Power Corporation"),
        ("rge", "Rochester Gas and Electric"),
        ("cenhud", "Central Hudson Gas & Electric"),
        ("or", "Orange and Rockland Utilities"),
        ("nfg", "National Fuel Gas"),
    ],
)
def test_resolve_utility_shortcode_ny(shortcode: str, expected_match: str) -> None:
    """Shortcode resolves to the expected utility when that name is in the dropdown."""
    assert _resolve_utility("NY", FAKE_UTILITIES_NY, shortcode) == expected_match


def test_resolve_utility_shortcode_ri() -> None:
    """RI rie shortcode resolves to RI Energy, ahead of the Narragansett alias, when both are listed."""
    assert _resolve_utility("RI", FAKE_UTILITIES_RI, "rie") == "Rhode Island Energy (formally National Grid)"


def test_resolve_utility_exact_name_passthrough() -> None:
    """Exact utility name in dropdown is returned as-is."""
    name = "Consolidated Edison Company of New York"
    assert _resolve_utility("NY", FAKE_UTILITIES_NY, name) == name


def test_resolve_utility_unknown_shortcode_raises() -> None:
    """Unknown shortcode raises ValueError with available options."""
    with pytest.raises(ValueError, match="not found"):
        _resolve_utility("NY", FAKE_UTILITIES_NY, "unknown_code")


def test_resolve_utility_candidates_from_utility_codes_exist_in_fake_list() -> None:
    """Every NY gas utility with rate_acuity_utility_names resolves to a name in our fake list."""
    for std_name in get_utilities_for_state("NY", "gas"):
        try:
            get_rate_acuity_utility_names("NY", std_name)
        except ValueError:
            continue  # no rate_acuity_utility_names for this utility
        resolved = _resolve_utility("NY", FAKE_UTILITIES_NY, std_name)
        assert resolved in FAKE_UTILITIES_NY, f"{std_name} resolved to {resolved!r}"


def test_load_config_ny() -> None:
    """load_config returns NY and utility keys from the NY rateacuity_tariffs.yaml."""
    project_root = Path(__file__).resolve().parents[1]
    yaml_path = project_root / "rate_design/hp_rates/ny/config/tariffs/gas/rateacuity_tariffs.yaml"
    state, utilities = load_config(yaml_path)
    assert state == "NY"
    assert "coned" in utilities
    assert utilities["coned"]["coned_nonheating"] == ("-ON HOLD-1-RESIDENTIAL AND RELIGIOUS FIRM SALES SERVICE---")
    assert "rie" not in utilities


def test_load_config_ny_coned_kedli_kedny_structure() -> None:
    """NY YAML has correct tariff keys and schedule names for ConEd, KEDLI, KEDNY."""
    project_root = Path(__file__).resolve().parents[1]
    yaml_path = project_root / "rate_design/hp_rates/ny/config/tariffs/gas/rateacuity_tariffs.yaml"
    _state, utilities = load_config(yaml_path)

    # ConEd: single non-heating rate; separate heating rates for SF vs MF
    assert set(utilities["coned"].keys()) == {
        "coned_nonheating",
        "coned_sf_heating",
        "coned_mf_heating",
    }
    assert "1-RESIDENTIAL AND RELIGIOUS FIRM SALES SERVICE" in utilities["coned"]["coned_nonheating"]
    assert "HEATING FIRM SALES SERVICE" in utilities["coned"]["coned_sf_heating"]
    assert "Dwelling Units <=4" in utilities["coned"]["coned_sf_heating"]
    assert "Dwelling Units > 4" in utilities["coned"]["coned_mf_heating"]

    # KEDLI: SF heating/non-heating; single MF rate
    assert set(utilities["kedli"].keys()) == {
        "kedli_sf_nonheating",
        "kedli_sf_heating",
        "kedli_mf",
    }
    assert "1A - Non-Heating" in utilities["kedli"]["kedli_sf_nonheating"]
    assert "1B - Heating" in utilities["kedli"]["kedli_sf_heating"]
    assert "MULTIPLE-DWELLING" in utilities["kedli"]["kedli_mf"]

    # KEDNY: same pattern as KEDLI
    assert set(utilities["kedny"].keys()) == {
        "kedny_sf_nonheating",
        "kedny_sf_heating",
        "kedny_mf",
    }
    assert "NON-HEATING" in utilities["kedny"]["kedny_sf_nonheating"]
    assert "HEATING" in utilities["kedny"]["kedny_sf_heating"]
    assert "MULTI-FAMILY" in utilities["kedny"]["kedny_mf"]


def test_load_config_ri() -> None:
    """load_config returns RI and rie with heating/nonheating from the RI rateacuity_tariffs.yaml."""
    project_root = Path(__file__).resolve().parents[1]
    yaml_path = project_root / "rate_design/hp_rates/ri/config/tariffs/gas/rateacuity_tariffs.yaml"
    state, utilities = load_config(yaml_path)
    assert state == "RI"
    assert "rie" in utilities and len(utilities) == 1
    assert utilities["rie"]["rie_nonheating"] == "10-RESIDENTIAL NON-HEATING---"
    assert utilities["rie"]["rie_heating"] == "12-RESIDENTIAL HEATING---"


FAKE_UTILITIES_NJ = [
    "Elizabethtown Gas",
    "New Jersey Natural Gas",
    "Public Service Electric and Gas",
    "South Jersey Gas",
]


@pytest.mark.parametrize(
    "shortcode,expected_match",
    [
        ("pseg", "Public Service Electric and Gas"),
        ("njng", "New Jersey Natural Gas"),
        ("sjg", "South Jersey Gas"),
        ("etg", "Elizabethtown Gas"),
    ],
)
def test_resolve_utility_shortcode_nj(shortcode: str, expected_match: str) -> None:
    """Each NJ gas shortcode resolves to its Rate Acuity dropdown name."""
    assert _resolve_utility("NJ", FAKE_UTILITIES_NJ, shortcode) == expected_match


def test_load_config_nj() -> None:
    """NJ YAML covers all four gas utilities; PSE&G RSG is one key, Elizabethtown RDS two on one schedule."""
    project_root = Path(__file__).resolve().parents[1]
    yaml_path = project_root / "rate_design/hp_rates/nj/config/tariffs/gas/rateacuity_tariffs.yaml"
    state, utilities = load_config(yaml_path)
    assert state == "NJ"
    assert set(utilities) == set(get_utilities_for_state("NJ", "gas"))
    assert set(utilities["pseg"]) == {"pseg_residential"}
    assert set(utilities["etg"]) == {"etg_nonheating", "etg_heating"}
    # The tax removal is keyed by utility names in this YAML.
    assert {"njng", "sjg", "etg"} <= set(UTILITY_EMBEDDED_SALES_TAX_RATES)
    assert "pseg" not in UTILITY_EMBEDDED_SALES_TAX_RATES
    assert set(UTILITY_PRE_TAX_RATE_NAMES) <= set(UTILITY_EMBEDDED_SALES_TAX_RATES)


def _history_frame() -> pl.DataFrame:
    """Two months of a Rate Acuity gas history report, in the shape the fetch receives."""
    return pl.DataFrame(
        {
            "rate": ["delivery charge", "basic gas supply", "balancing charge", "customer charge", "a note"],
            "season": [None, None, "10/01 - 05/31", None, None],
            "rate_determinant": ["per therm", "per therm", "per balancing use therm", "per month", None],
            "1/1/2025": [1.341678, 0.372009, 0.094491, 10.50256, None],
            "2/1/2025": [1.371518, 0.459794, 0.094491, 10.50256, None],
        }
    )


def test_remove_embedded_sales_tax_divides_every_row_but_the_pre_tax_ones() -> None:
    """Tax comes out of delivery and customer charges; a row already before tax is left as fetched."""
    out = remove_embedded_sales_tax(_history_frame(), 0.06625, {"basic gas supply"})
    by_rate = {row["rate"]: row for row in out.iter_rows(named=True)}
    assert by_rate["delivery charge"]["1/1/2025"] == pytest.approx(round(1.341678 / 1.06625, 6))
    assert by_rate["delivery charge"]["2/1/2025"] == pytest.approx(round(1.371518 / 1.06625, 6))
    assert by_rate["basic gas supply"]["1/1/2025"] == 0.372009
    assert by_rate["basic gas supply"]["2/1/2025"] == 0.459794
    # $10.50256 with tax is the tariff's $9.85 before tax.
    assert by_rate["customer charge"]["1/1/2025"] == 9.85
    assert by_rate["a note"]["1/1/2025"] is None
    assert out.columns == _history_frame().columns


def test_remove_embedded_sales_tax_unknown_pre_tax_row_raises() -> None:
    """A pre-tax row name that matches nothing is an error, not a silent no-op."""
    with pytest.raises(ValueError, match="match no row"):
        remove_embedded_sales_tax(_history_frame(), 0.06625, {"bgss"})


@pytest.mark.parametrize(
    ("value", "expected"),
    [("2025-01", date(2025, 1, 1)), ("2025-07", date(2025, 7, 1)), (" 2026-12 ", date(2026, 12, 1))],
)
def test_parse_start_month(value: str, expected: date) -> None:
    assert parse_start_month(value) == expected


@pytest.mark.parametrize("value", ["2025", "2025-13", "2025-00", "07-2025", "2025/07"])
def test_parse_start_month_rejects_bad_input(value: str) -> None:
    with pytest.raises(ValueError, match="YYYY-MM"):
        parse_start_month(value)


def test_window_months_crosses_the_year() -> None:
    months = window_months(date(2025, 7, 1))
    assert len(months) == 12
    assert months[0] == date(2025, 7, 1)
    assert months[5] == date(2025, 12, 1)
    assert months[6] == date(2026, 1, 1)
    assert months[-1] == date(2026, 6, 1)


def _window_frame(start: date) -> pl.DataFrame:
    """A one-row report whose value in each month column is that month's yyyymm, columns in window order."""
    columns = {f"{d.month}/{d.day}/{d.year}": [float(d.year * 100 + d.month)] for d in window_months(start)}
    return pl.DataFrame({"rate": ["delivery charge"], "rate_determinant": ["per therm"], **columns})


def test_relabel_month_columns_keeps_each_month_in_its_calendar_period() -> None:
    """July 2025 to June 2026: January's column holds January 2026, July's holds July 2025, all one year."""
    out = relabel_month_columns(_window_frame(date(2025, 7, 1)), date(2025, 7, 1))
    month_columns = [c for c in out.columns if "/" in c]
    assert {c.split("/")[2] for c in month_columns} == {"2026"}
    assert out["1/1/2026"][0] == 202601.0
    assert out["6/1/2026"][0] == 202606.0
    assert out["7/1/2026"][0] == 202507.0
    assert out["12/1/2026"][0] == 202512.0


def test_relabel_month_columns_calendar_year_is_unchanged() -> None:
    frame = _window_frame(date(2025, 1, 1))
    out = relabel_month_columns(frame, date(2025, 1, 1))
    assert out.columns == frame.columns


def test_relabel_month_columns_rejects_a_report_for_another_window() -> None:
    with pytest.raises(ValueError, match="expected 2025-07 through 2026-06"):
        relabel_month_columns(_window_frame(date(2025, 1, 1)), date(2025, 7, 1))


# ── Customer baseline excess charges (customer_baseline_excess_charges.yaml) ──

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_NJ_GAS_DIR = _PROJECT_ROOT / "rate_design/hp_rates/nj/config/tariffs/gas"
_OCT_TO_MAY = [10, 11, 12, 1, 2, 3, 4, 5]

_PSEG_SOURCE = BaselineExcessChargeSource(
    name="Balancing Charge",
    rateacuity_rate="balancing charge",
    rateacuity_rate_determinant="per balancing use therm",
    billed_per="therm",
    baseline_months=(6, 7, 8, 9),
    source="Rate Schedule RSG, Sheet No. 65 and 67",
)

_VALID_ENTRY = {
    "name": "Balancing Charge",
    "rateacuity_rate": "balancing charge",
    "rateacuity_rate_determinant": "per balancing use therm",
    "billed_per": "therm",
    "baseline_months": [6, 7, 8, 9],
    "source": "Rate Schedule RSG, Sheet No. 65 and 67",
}


def _write_excess_config(tmp_path: Path, content: object) -> Path:
    import yaml

    path = tmp_path / BASELINE_EXCESS_CONFIG_FILENAME
    path.write_text(yaml.safe_dump(content))
    return path


def test_load_baseline_excess_config_missing_file_means_no_such_charges(tmp_path: Path) -> None:
    assert load_baseline_excess_config(tmp_path / BASELINE_EXCESS_CONFIG_FILENAME, {"rie_heating"}) == {}


def test_load_baseline_excess_config_reads_an_entry(tmp_path: Path) -> None:
    path = _write_excess_config(tmp_path, {"pseg_residential": _VALID_ENTRY})
    assert load_baseline_excess_config(path, {"pseg_residential", "etg_heating"}) == {"pseg_residential": _PSEG_SOURCE}


def test_load_baseline_excess_config_rejects_a_tariff_key_that_is_not_fetched(tmp_path: Path) -> None:
    """A renamed tariff key must not leave its charge out of every tariff unnoticed."""
    path = _write_excess_config(tmp_path, {"pseg_heating": _VALID_ENTRY})
    with pytest.raises(ValueError, match=r"\['pseg_heating'\] are not in the Rate Acuity config"):
        load_baseline_excess_config(path, {"pseg_residential"})


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ([], "expected a mapping of tariff_key"),
        ({}, "expected a mapping of tariff_key"),
        ("pseg_residential", "expected a mapping of tariff_key"),
        ({"pseg_residential": "balancing charge"}, "expected a mapping"),
        ({"pseg_residential": {k: v for k, v in _VALID_ENTRY.items() if k != "source"}}, "missing source"),
        (
            {"pseg_residential": {k: v for k, v in _VALID_ENTRY.items() if k not in ("name", "billed_per")}},
            "missing name, billed_per",
        ),
        ({"pseg_residential": {**_VALID_ENTRY, "charge_months": [1, 2]}}, r"unknown field\(s\) charge_months"),
        ({"pseg_residential": {**_VALID_ENTRY, "name": "  "}}, "name must be a non-empty string"),
        ({"pseg_residential": {**_VALID_ENTRY, "rateacuity_rate": None}}, "rateacuity_rate must be a non-empty string"),
        (
            {"pseg_residential": {**_VALID_ENTRY, "rateacuity_rate_determinant": 3}},
            "rateacuity_rate_determinant must be a non-empty string",
        ),
        ({"pseg_residential": {**_VALID_ENTRY, "source": ""}}, "source must be a non-empty string"),
        ({"pseg_residential": {**_VALID_ENTRY, "billed_per": "kWh"}}, "billed_per must be 'therm' or 'ccf'"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": []}}, "baseline_months must be"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": [6, 7, 13]}}, "baseline_months must be"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": [0, 6]}}, "baseline_months must be"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": [6, 6, 7]}}, "baseline_months must be"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": ["6", "7"]}}, "baseline_months must be"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": [True, 7]}}, "baseline_months must be"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": "6-9"}}, "baseline_months must be"),
        ({"pseg_residential": {**_VALID_ENTRY, "baseline_months": 6}}, "baseline_months must be"),
    ],
)
def test_load_baseline_excess_config_rejects_a_malformed_file(tmp_path: Path, content: object, message: str) -> None:
    path = _write_excess_config(tmp_path, content)
    with pytest.raises(ValueError, match=message):
        load_baseline_excess_config(path, {"pseg_residential"})


@pytest.mark.parametrize(
    ("season", "expected"),
    [
        ("10/01 - 05/31", _OCT_TO_MAY),
        ("06/01 - 09/30", [6, 7, 8, 9]),
        ("11/01-03/31", [11, 12, 1, 2, 3]),
        ("1/1 - 12/31", list(range(1, 13))),
        ("02/01 - 02/28", [2]),
        ("02/01 - 02/29", [2]),
        (" 12/01 - 12/31 ", [12]),
        ("12/01 - 01/31", [12, 1]),
    ],
)
def test_season_months(season: str, expected: list[int]) -> None:
    assert _season_months(season, "x") == expected


@pytest.mark.parametrize(
    "season",
    [None, "", "winter", 5, "10/15 - 05/31", "10/01 - 05/15", "10/01 - 02/30", "13/01 - 05/31", "10/01 - 00/31"],
)
def test_season_months_rejects_a_season_that_is_not_whole_months(season: object) -> None:
    with pytest.raises(ValueError, match="season"):
        _season_months(season, "x")


def _excess_report(start: date = date(2025, 1, 1), **overrides: list) -> pl.DataFrame:
    """A Rate Acuity report with a balancing row whose rate changes every month (0.10 + month / 1000)."""
    months = window_months(start)
    columns: dict[str, list] = {
        "rate": ["distribution", "balancing charge", "weather normalization charge", "service charge", "a note"],
        "season": [None, "10/01 - 05/31", "10/01 - 05/31", None, None],
        "rate_determinant": ["per therm", "per balancing use therm", "per balancing therm", "per month", None],
    }
    for d in months:
        columns[f"{d.month}/{d.day}/{d.year}"] = [0.5, 0.10 + d.month / 1000 + (d.year - 2025) / 100, 0.0, 9.38, None]
    columns.update(overrides)
    return pl.DataFrame(columns, strict=False)


def test_split_baseline_excess_charge_takes_the_row_out_and_converts_its_rates() -> None:
    report = _excess_report()
    rest, charge = split_baseline_excess_charge(report, _PSEG_SOURCE, "pseg_residential")
    assert rest["rate"].to_list() == ["distribution", "weather normalization charge", "service charge", "a note"]
    assert rest.columns == report.columns
    assert rest.equals(report.filter(pl.col("rate") != "balancing charge"))
    assert charge.name == "Balancing Charge"
    assert charge.baseline_months == (6, 7, 8, 9)
    assert charge.charge_months == tuple(sorted(_OCT_TO_MAY))
    for month in _OCT_TO_MAY:
        # tariff_fetch converts $/therm to $/kWh with 29.3 kWh per therm and keeps six decimals.
        assert charge.rate_per_kwh_by_month[month] == round((0.10 + month / 1000) / 29.3, 6)


def test_split_baseline_excess_charge_entry_reads_back_as_the_bill_calculation_expects() -> None:
    _rest, charge = split_baseline_excess_charge(_excess_report(), _PSEG_SOURCE, "pseg_residential")
    parsed = parse_baseline_excess_charge({BASELINE_EXCESS_CHARGE_KEY: charge.to_tariff_entry()}, "pseg_residential")
    assert parsed == charge


def test_split_baseline_excess_charge_in_a_window_that_crosses_the_year() -> None:
    """July 2025 to June 2026: January-May take 2026's rates, October-December take 2025's."""
    _rest, charge = split_baseline_excess_charge(_excess_report(date(2025, 7, 1)), _PSEG_SOURCE, "pseg_residential")
    for month in (1, 2, 3, 4, 5):
        assert charge.rate_per_kwh_by_month[month] == round((0.10 + month / 1000 + 0.01) / 29.3, 6)
    for month in (10, 11, 12):
        assert charge.rate_per_kwh_by_month[month] == round((0.10 + month / 1000) / 29.3, 6)
    assert set(charge.rate_per_kwh_by_month) == set(_OCT_TO_MAY)


def test_split_baseline_excess_charge_reads_string_month_columns() -> None:
    """Rate Acuity's month columns can arrive as strings."""
    report = _excess_report().with_columns(pl.col(c).cast(pl.String) for c in _excess_report().columns if "/" in c)
    _rest, charge = split_baseline_excess_charge(report, _PSEG_SOURCE, "pseg_residential")
    assert charge.rate_per_kwh_by_month[1] == round(0.101 / 29.3, 6)


def test_split_baseline_excess_charge_billed_per_ccf() -> None:
    source = dataclasses.replace(_PSEG_SOURCE, billed_per="ccf")
    _rest, charge = split_baseline_excess_charge(_excess_report(), source, "x")
    assert charge.rate_per_kwh_by_month[1] == round(0.101 / 29.31, 6)


def test_split_baseline_excess_charge_matches_on_rate_and_determinant_together() -> None:
    """A row with the same name billed another way, or the same determinant under another name, is not the charge."""
    report = _excess_report(
        rate=["balancing charge", "balancing charge", "other charge", "service charge", "a note"],
        season=[None, "10/01 - 05/31", "10/01 - 05/31", None, None],
        rate_determinant=["per therm", "per balancing use therm", "per balancing use therm", "per month", None],
    )
    rest, charge = split_baseline_excess_charge(report, _PSEG_SOURCE, "x")
    assert rest["rate"].to_list() == ["balancing charge", "other charge", "service charge", "a note"]
    assert rest["rate_determinant"].to_list() == ["per therm", "per balancing use therm", "per month", None]
    assert charge.rate_per_kwh_by_month[10] == round(0.110 / 29.3, 6)


def test_split_baseline_excess_charge_missing_row_raises() -> None:
    """A row Rate Acuity renamed must not be dropped from the tariff unnoticed."""
    report = _excess_report().with_columns(pl.col("rate_determinant").str.replace("balancing use therm", "bal therm"))
    with pytest.raises(ValueError, match=r"expected one row .* found 0\. .*'per bal therm'"):
        split_baseline_excess_charge(report, _PSEG_SOURCE, "pseg_residential")


def test_split_baseline_excess_charge_two_matching_rows_raises() -> None:
    report = pl.concat([_excess_report(), _excess_report().filter(pl.col("rate") == "balancing charge")])
    with pytest.raises(
        ValueError, match=r"^pseg_residential customer_baseline_excess_charge: expected one row .* found 2"
    ):
        split_baseline_excess_charge(report, _PSEG_SOURCE, "pseg_residential")


@pytest.mark.parametrize("season", [None, "10/15 - 05/31", "all year"])
def test_split_baseline_excess_charge_needs_a_whole_month_season(season: str | None) -> None:
    report = _excess_report(season=[None, season, "10/01 - 05/31", None, None])
    with pytest.raises(ValueError, match="season"):
        split_baseline_excess_charge(report, _PSEG_SOURCE, "x")


def test_split_baseline_excess_charge_season_overlapping_the_baseline_raises() -> None:
    report = _excess_report(season=[None, "09/01 - 05/31", "10/01 - 05/31", None, None])
    with pytest.raises(ValueError, match=r"months \[9\] are both baseline months and charge months"):
        split_baseline_excess_charge(report, _PSEG_SOURCE, "x")


@pytest.mark.parametrize("missing", [None, "", "  "])
def test_split_baseline_excess_charge_missing_rate_in_a_charge_month_raises(missing: str | None) -> None:
    report = _excess_report().with_columns(pl.col(c).cast(pl.String) for c in _excess_report().columns if "/" in c)
    report = report.with_columns(
        pl.when(pl.col("rate") == "balancing charge")
        .then(pl.lit(missing))
        .otherwise(pl.col("11/1/2025"))
        .alias("11/1/2025")
    )
    with pytest.raises(ValueError, match=r"no rate for month 11 \(11/1/2025\)"):
        split_baseline_excess_charge(report, _PSEG_SOURCE, "x")


def test_split_baseline_excess_charge_missing_rate_outside_the_season_is_fine() -> None:
    report = _excess_report().with_columns(
        pl.when(pl.col("rate") == "balancing charge").then(None).otherwise(pl.col("7/1/2025")).alias("7/1/2025")
    )
    _rest, charge = split_baseline_excess_charge(report, _PSEG_SOURCE, "x")
    assert 7 not in charge.rate_per_kwh_by_month


def test_split_baseline_excess_charge_needs_twelve_month_columns() -> None:
    with pytest.raises(ValueError, match="expected one column for each of 12 months"):
        split_baseline_excess_charge(_excess_report().drop("3/1/2025"), _PSEG_SOURCE, "x")


def _gas_config_dirs() -> list[Path]:
    return sorted(
        p.parent for p in (_PROJECT_ROOT / "rate_design/hp_rates").glob("*/config/tariffs/gas/rateacuity_tariffs.yaml")
    )


def test_committed_baseline_excess_configs_agree_with_the_tariff_jsons() -> None:
    """In every state, the tariffs listed in the config are exactly the JSONs that carry the charge."""
    import json

    checked = 0
    for gas_dir in _gas_config_dirs():
        _state, utilities = load_config(gas_dir / "rateacuity_tariffs.yaml")
        tariff_keys = {key for tariffs in utilities.values() for key in tariffs}
        sources = load_baseline_excess_config(gas_dir / BASELINE_EXCESS_CONFIG_FILENAME, tariff_keys)
        with_entry = {
            path.stem
            for path in gas_dir.glob("*.json")
            if BASELINE_EXCESS_CHARGE_KEY in json.loads(path.read_text())["items"][0]
        }
        assert with_entry == set(sources), gas_dir
        for tariff_key, source in sources.items():
            charge = parse_baseline_excess_charge(json.loads((gas_dir / f"{tariff_key}.json").read_text()), tariff_key)
            assert charge is not None
            assert charge.name == source.name
            assert charge.baseline_months == source.baseline_months
            checked += 1
    assert checked >= 1  # NJ: pseg_residential


def test_committed_nj_config_names_the_pseg_balancing_charge() -> None:
    _state, utilities = load_config(_NJ_GAS_DIR / "rateacuity_tariffs.yaml")
    tariff_keys = {key for tariffs in utilities.values() for key in tariffs}
    sources = load_baseline_excess_config(_NJ_GAS_DIR / BASELINE_EXCESS_CONFIG_FILENAME, tariff_keys)
    assert set(sources) == {"pseg_residential"}
    source = sources["pseg_residential"]
    assert (source.name, source.rateacuity_rate, source.rateacuity_rate_determinant, source.billed_per) == (
        "Balancing Charge",
        "balancing charge",
        "per balancing use therm",
        "therm",
    )
    assert source.baseline_months == (6, 7, 8, 9)
    assert "Sheet No. 65" in source.source and "Sheet No. 67" in source.source


def test_committed_nj_pseg_entry_is_what_the_raw_csv_and_the_config_give() -> None:
    """The JSON's entry is the balancing row of the raw Rate Acuity CSV next to it, in $/kWh, October to May."""
    import json

    _state, utilities = load_config(_NJ_GAS_DIR / "rateacuity_tariffs.yaml")
    tariff_keys = {key for tariffs in utilities.values() for key in tariffs}
    source = load_baseline_excess_config(_NJ_GAS_DIR / BASELINE_EXCESS_CONFIG_FILENAME, tariff_keys)["pseg_residential"]
    raw = pl.read_csv(_NJ_GAS_DIR / "pseg_residential.csv", infer_schema_length=None)
    rest, charge = split_baseline_excess_charge(raw, source, "pseg_residential")
    assert rest.height == raw.height - 1
    tariff = json.loads((_NJ_GAS_DIR / "pseg_residential.json").read_text())["items"][0]
    assert tariff[BASELINE_EXCESS_CHARGE_KEY] == charge.to_tariff_entry()
    # 2025: $0.094491 per balancing use therm before tax in every month (Tariff No. 17 Gas, Sheet No. 65).
    assert charge.rate_per_kwh_by_month == {month: round(0.094491 / 29.3, 6) for month in _OCT_TO_MAY}


# --- Rate corrections ---------------------------------------------------------

_CORRECTION_YAML = """
- tariff_keys: [sjg_heating, sjg_nonheating]
  rateacuity_rate: delivery charge
  rateacuity_rate_determinant: per therm
  first_month: "2026-10"
  last_month: "2026-12"
  rateacuity_value: 0.993712
  corrected_value: 1.308408
  rateacuity_correct_after: false
  reason: Rate Acuity leaves out the Consolidated Adjustment Charge.
  sources: Appendix A effective October 1, 2026.
"""
_SJG_KEYS = {"sjg_heating", "sjg_nonheating"}


def _sjg_window(start: date, delivery: float) -> pl.DataFrame:
    """A before-tax SJG report for the window starting at start, delivery the same in every month."""
    months = window_months(start)
    columns = {f"{d.month}/{d.day}/{d.year}": [delivery, 0.503602] for d in months}
    return pl.DataFrame(
        {"rate": ["delivery charge", "basic gas supply"], "rate_determinant": ["per therm", "per therm"], **columns}
    )


def _corrections(tmp_path: Path, text: str = _CORRECTION_YAML) -> list:
    path = tmp_path / RATE_CORRECTIONS_CONFIG_FILENAME
    path.write_text(text)
    return load_rate_corrections(path, _SJG_KEYS)


def test_load_rate_corrections_missing_file_means_none(tmp_path: Path) -> None:
    assert load_rate_corrections(tmp_path / RATE_CORRECTIONS_CONFIG_FILENAME, _SJG_KEYS) == []


def test_load_rate_corrections_reads_an_entry(tmp_path: Path) -> None:
    (c,) = _corrections(tmp_path)
    assert c.tariff_keys == ("sjg_heating", "sjg_nonheating")
    assert (c.first_month, c.last_month) == (date(2026, 10, 1), date(2026, 12, 1))
    assert (c.rateacuity_value, c.corrected_value) == (0.993712, 1.308408)
    assert c.rateacuity_correct_after is False


@pytest.mark.parametrize("value", ['"true"', "1", "null"])
def test_load_rate_corrections_refuses_correct_after_that_is_not_true_or_false(tmp_path: Path, value: str) -> None:
    with pytest.raises(ValueError, match="rateacuity_correct_after must be true or false"):
        _corrections(
            tmp_path,
            _CORRECTION_YAML.replace("rateacuity_correct_after: false", f"rateacuity_correct_after: {value}"),
        )


def test_load_rate_corrections_refuses_unknown_tariff_key(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not in the Rate Acuity config"):
        _corrections(tmp_path, _CORRECTION_YAML.replace("sjg_nonheating", "sjg_other"))


def test_load_rate_corrections_refuses_missing_field(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="missing sources"):
        _corrections(tmp_path, _CORRECTION_YAML.replace("  sources: Appendix A effective October 1, 2026.\n", ""))


def test_load_rate_corrections_refuses_reversed_months(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="first_month is after last_month"):
        _corrections(tmp_path, _CORRECTION_YAML.replace('last_month: "2026-12"', 'last_month: "2026-09"'))


def test_load_rate_corrections_refuses_two_corrections_of_one_row(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="more than one correction"):
        _corrections(tmp_path, _CORRECTION_YAML + _CORRECTION_YAML)


def test_apply_rate_corrections_replaces_only_corrected_months(tmp_path: Path) -> None:
    """Window Jan-Dec 2026: Oct-Dec delivery becomes the filed rate; other months and rows are untouched."""
    df = _sjg_window(date(2026, 1, 1), 0.993712)
    out, notes = apply_rate_corrections(df, _corrections(tmp_path), "sjg_heating")
    delivery = out.filter(pl.col("rate") == "delivery charge").row(0, named=True)
    assert [delivery[f"{m}/1/2026"] for m in range(1, 13)] == [0.993712] * 9 + [1.308408] * 3
    assert (
        out.filter(pl.col("rate") == "basic gas supply").row(0)[2:]
        == df.filter(pl.col("rate") == "basic gas supply").row(0)[2:]
    )
    assert len(notes) == 1
    assert "2026-10 to 2026-12" in notes[0]


def test_apply_rate_corrections_ignores_other_tariffs_and_earlier_windows(tmp_path: Path) -> None:
    corrections = _corrections(tmp_path)
    df = _sjg_window(date(2026, 1, 1), 0.993712)
    assert apply_rate_corrections(df, corrections, "njng_heating") == (df, [])
    earlier = _sjg_window(date(2025, 1, 1), 1.258315)
    assert apply_rate_corrections(earlier, corrections, "sjg_heating") == (earlier, [])


def test_apply_rate_corrections_stops_when_rate_acuity_changed(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"not the 0\.993712 the correction was written for"):
        apply_rate_corrections(_sjg_window(date(2026, 1, 1), 1.308408), _corrections(tmp_path), "sjg_heating")


def test_apply_rate_corrections_stops_after_last_corrected_month(tmp_path: Path) -> None:
    """Feb 2026 to Jan 2027: January 2027 is past the last month anyone checked."""
    with pytest.raises(ValueError, match="window includes 2027-01"):
        apply_rate_corrections(_sjg_window(date(2026, 2, 1), 0.993712), _corrections(tmp_path), "sjg_nonheating")


def test_apply_rate_corrections_goes_past_last_month_when_rate_acuity_is_right_after(tmp_path: Path) -> None:
    """Feb 2026 to Jan 2027, with Rate Acuity checked after the correction: corrects Oct-Dec, keeps January."""
    text = _CORRECTION_YAML.replace("rateacuity_correct_after: false", "rateacuity_correct_after: true")
    out, notes = apply_rate_corrections(
        _sjg_window(date(2026, 2, 1), 0.993712), _corrections(tmp_path, text), "sjg_heating"
    )
    delivery = out.filter(pl.col("rate") == "delivery charge").row(0, named=True)
    months = window_months(date(2026, 2, 1))
    assert [delivery[f"{d.month}/{d.day}/{d.year}"] for d in months] == [0.993712] * 8 + [1.308408] * 3 + [0.993712]
    assert len(notes) == 1


def test_nj_rate_corrections_file_loads() -> None:
    """The committed NJ file is valid against the NJ Rate Acuity config."""
    config_dir = Path(__file__).resolve().parents[1] / "rate_design/hp_rates/nj/config/tariffs/gas"
    _, utilities = load_config(config_dir / "rateacuity_tariffs.yaml")
    keys = {key for tariff_map in utilities.values() for key in tariff_map}
    corrections = load_rate_corrections(config_dir / RATE_CORRECTIONS_CONFIG_FILENAME, keys)
    assert [(c.tariff_keys, c.rateacuity_correct_after) for c in corrections] == [
        (("sjg_heating", "sjg_nonheating"), False),
        (("etg_heating",), True),
    ]
