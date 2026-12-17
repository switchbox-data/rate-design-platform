"""Tests for gas Rate Acuity fetch script (shortcode resolution and YAML config; no live browser)."""

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from utils.data_prep.tariffs.gas.fetch_gas_tariffs_rateacuity import (
    RATE_DETERMINANT_OVERRIDES,
    UTILITY_EMBEDDED_SALES_TAX_RATES,
    UTILITY_PRE_TAX_RATE_NAMES,
    _resolve_utility,
    apply_rate_determinant_overrides,
    load_config,
    parse_start_month,
    relabel_month_columns,
    remove_embedded_sales_tax,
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
    """NJ YAML covers all four gas utilities; PSE&G RSG is fetched as a heating and a non-heating key."""
    project_root = Path(__file__).resolve().parents[1]
    yaml_path = project_root / "rate_design/hp_rates/nj/config/tariffs/gas/rateacuity_tariffs.yaml"
    state, utilities = load_config(yaml_path)
    assert state == "NJ"
    assert set(utilities) == set(get_utilities_for_state("NJ", "gas"))
    assert utilities["pseg"]["pseg_heating"] == utilities["pseg"]["pseg_nonheating"]
    assert set(utilities["etg"]) == {"etg_residential"}
    # The determinant override and the tax removal are keyed by names in this YAML.
    all_keys = {key for tariffs in utilities.values() for key in tariffs}
    assert set(RATE_DETERMINANT_OVERRIDES) <= all_keys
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


def test_apply_rate_determinant_overrides_replaces_only_the_named_determinant() -> None:
    """The overridden determinant becomes one the converter bills; other rows are unchanged."""
    out = apply_rate_determinant_overrides(_history_frame(), {"per balancing use therm": "per therm"})
    assert out["rate_determinant"].to_list() == ["per therm", "per therm", "per therm", "per month", None]
    assert out.drop("rate_determinant").equals(_history_frame().drop("rate_determinant"))


def test_apply_rate_determinant_overrides_unmatched_raises() -> None:
    """An override that matches no row is an error: the charge would be dropped unnoticed."""
    with pytest.raises(ValueError, match="match no row"):
        apply_rate_determinant_overrides(_history_frame(), {"per balancing therm used": "per therm"})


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
