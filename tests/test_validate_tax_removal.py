"""Tests for utils.taxes and the tax removal validation (utils/validations)."""

from __future__ import annotations

import json
import sys
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest
import yaml

from utils.data_prep.tariffs.electric import fetch_monthly_rates as fmr
from utils.data_prep.tariffs.gas import fetch_gas_tariffs_rateacuity as gas
from utils.taxes import REVENUE, SALES, TaxInside, add_tax_back, decimals_of, round_half_up, take_tax_out
from utils.validations import validate_tax_removal as vtr
from utils.validations.tax_removal import (
    Removal,
    TaxRemovalError,
    comparison_precision,
    failed,
    gas_report_removals,
    load_source_values,
    require_all_match,
    source_value_removals,
)

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_NJ_SALES_TAX = TaxInside(tax="New Jersey Sales and Use Tax", how=SALES, rate=0.06625)
_MD_FRANCHISE_TAX = TaxInside(tax="Maryland franchise tax", how=REVENUE, rate=0.02)
_CT_GROSS_EARNINGS_TAX = TaxInside(tax="Connecticut gross earnings tax", how=REVENUE, rate=0.068)


# --- utils.taxes -----------------------------------------------------------


@pytest.mark.parametrize(
    ("before_tax", "tax", "decimals", "as_filed"),
    [
        # Eversource Exh 2.4 R1: Proposed 11.52, "Proposed + GET" 12.36; 0.11367 and 0.12196.
        ("11.52", _CT_GROSS_EARNINGS_TAX, 2, "12.36"),
        ("0.11367", _CT_GROSS_EARNINGS_TAX, 5, "0.12196"),
        # BGE: filed $10.00 a month and 780,357,582 of revenue hold the 2% franchise tax.
        ("9.8", _MD_FRANCHISE_TAX, 2, "10.00"),
        ("764750430.36", _MD_FRANCHISE_TAX, 0, "780357582"),
        # New Jersey tariff books: $5.63 before Sales and Use Tax, $6.00 with it.
        ("5.63", _NJ_SALES_TAX, 2, "6.00"),
        ("11.25", _NJ_SALES_TAX, 2, "12.00"),
    ],
)
def test_add_tax_back_gives_the_filed_figure(before_tax: str, tax: TaxInside, decimals: int, as_filed: str) -> None:
    assert round_half_up(add_tax_back(before_tax, [tax]), decimals) == Decimal(as_filed)


def test_take_tax_out_is_the_reverse_of_add_tax_back() -> None:
    taxes = [_NJ_SALES_TAX, _MD_FRANCHISE_TAX]
    assert round_half_up(add_tax_back(take_tax_out("12.34", taxes), taxes), 10) == Decimal("12.34")


def test_sales_tax_goes_back_on_top_of_the_revenue_tax() -> None:
    # 98 / (1 - 0.02) = 100, then x 1.06625, whatever order the taxes are listed in.
    assert add_tax_back(98, [_NJ_SALES_TAX, _MD_FRANCHISE_TAX]) == Decimal("106.625")
    assert add_tax_back(98, [_MD_FRANCHISE_TAX, _NJ_SALES_TAX]) == Decimal("106.625")


def test_no_tax_leaves_the_value_as_it_is() -> None:
    assert add_tax_back("324582979", []) == Decimal("324582979")


def test_decimals_of_keeps_the_zeros_a_quoted_figure_is_written_with() -> None:
    assert decimals_of("10.00") == 2
    assert decimals_of(9.8) == 1
    assert decimals_of(5.7e-05) == 6
    assert decimals_of("780357582") == 0
    assert decimals_of("780,357,582") == 0


def test_a_tax_must_say_how_it_is_inside_and_be_a_share() -> None:
    with pytest.raises(ValueError, match="how"):
        TaxInside(tax="x", how="percent", rate=0.02)
    with pytest.raises(ValueError, match="share"):
        TaxInside(tax="x", how=SALES, rate=6.625)


# --- Removal -----------------------------------------------------------------


def _removal(as_filed: str, before_tax: str, tax: TaxInside | None, decimals: int, units_off: int = 0) -> Removal:
    return Removal("x", Decimal(as_filed), Decimal(before_tax), (tax,) if tax else (), decimals, units_off)


def test_a_before_tax_value_that_is_off_does_not_match() -> None:
    assert _removal("780357582", "764750430.36", _MD_FRANCHISE_TAX, 0).matches
    # The $1,000,000 slip RG&E's revenue requirement had (RDP-329): no tax inside, so it must be the figure itself.
    assert _removal("324582979", "324582979.0", None, 0).matches
    slipped = _removal("324582979", "325582979.0", None, 0)
    assert not slipped.matches
    assert failed([slipped]) == [slipped]
    with pytest.raises(TaxRemovalError, match="1 of 1"):
        require_all_match([slipped], "rge")


def test_a_figure_with_more_digits_than_are_kept_may_be_one_unit_off() -> None:
    # 0.08385912 / 1.06625 = 0.0786486...; kept at six places, it cannot give back eight digits.
    assert comparison_precision(0.08385912, at_least=4, kept=6) == (6, 1)
    assert comparison_precision(0.083859, at_least=4, kept=6) == (6, 0)
    assert comparison_precision(12.0, at_least=2, kept=2) == (2, 0)
    assert _removal("0.08385912", "0.078649", _NJ_SALES_TAX, 6, 1).matches
    assert not _removal("0.08385912", "0.078647", _NJ_SALES_TAX, 6, 1).matches


# --- Gas reports ---------------------------------------------------------------


def _report() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "rate": ["customer charge", "delivery charge", "basic gas supply", "county energy tax"],
            "rate_determinant": ["per meter per month", "per therm", "per therm", "per therm"],
            "1/1/2025": [12.0, 1.2984, 0.372009, 0.0865],
            "2/1/2025": [12.0, 1.3041, 0.372009, 0.0865],
        }
    )


def _gas_removals(before_tax: pl.DataFrame) -> list[Removal]:
    return gas_report_removals(
        _report(),
        before_tax,
        tariff_key="x_res",
        tax_rows=[("county energy tax", "per therm")],
        sales_tax=_NJ_SALES_TAX,
        rates_without_sales_tax={"basic gas supply"},
    )


def test_gas_report_rebuilds_from_the_fetch_tax_removal() -> None:
    before_tax = gas.remove_embedded_sales_tax(
        _report().filter(pl.col("rate") != "county energy tax"), 0.06625, {"basic gas supply"}
    )
    removals = _gas_removals(before_tax)
    assert len(removals) == 6
    assert failed(removals) == []
    by_label = {r.label: r for r in removals}
    assert by_label["x_res, customer charge (per meter per month), 1/1/2025"].before_tax == Decimal("11.25")
    assert by_label["x_res, basic gas supply (per therm), 1/1/2025"].taxes == ()


def test_gas_report_flags_a_value_the_tax_was_not_taken_out_of() -> None:
    untouched = _report().filter(pl.col("rate") != "county energy tax")
    bad = failed(_gas_removals(untouched))
    assert {r.label.split(",")[1].strip().split(" (")[0] for r in bad} == {"customer charge", "delivery charge"}


def test_gas_report_needs_the_tax_rows_gone_and_nothing_else() -> None:
    with pytest.raises(TaxRemovalError, match="not the fetched rows"):
        _gas_removals(_report())


def test_gas_fetch_stops_when_a_removal_does_not_rebuild(monkeypatch: pytest.MonkeyPatch) -> None:
    """build_tariff_item runs the check before it builds anything."""
    configs = gas.FetchConfigs(baseline_excess_sources={}, rate_corrections=[], tax_rows=[])
    report = _report().filter(pl.col("rate") != "county energy tax")
    monkeypatch.setattr(gas, "UTILITY_EMBEDDED_SALES_TAX_RATES", {"x": 0.06625})
    # A removal that rounds too coarsely to give the fetched figure back.
    monkeypatch.setattr(
        gas,
        "remove_embedded_sales_tax",
        lambda df, _rate, _names=(): df.with_columns((pl.col("1/1/2025") / 1.06625).round(1)),
    )
    with pytest.raises(TaxRemovalError, match="x_res: tax removal"):
        gas.build_tariff_item(
            report,
            tariff_key="x_res",
            utility_shortcode="x",
            utility_name="X Gas",
            schedule_name="RES",
            start_month=gas.parse_start_month("2025-01"),
            apply_percentages=False,
            configs=configs,
        )


# --- Monthly rates -------------------------------------------------------------


def _charges(customer_charge: float, delivery: float, benefits: float) -> dict[str, dict]:
    def charge(master: str, unit: str, value: float) -> dict:
        return {
            "master_charge": master,
            "charge_unit": unit,
            "monthly_rates": {"2025-01": value},
            "band_monthly_rates": None,
        }

    return {
        "a": charge("Customer Charge", "$/month", customer_charge),
        "b": charge("Core Delivery Rate", "$/kWh", delivery),
        "c": charge("Societal Benefits Charge", "$/kWh", benefits),
    }


def test_monthly_rates_rebuild_with_a_revenue_tax_in_some_charges() -> None:
    tax = fmr.EmbeddedRevenueTax(rate=0.02, charges=frozenset({"customer_charge", "core_delivery_rate"}))
    as_fetched = {k: [dict(v["monthly_rates"])] for k, v in _charges(10.00, 0.04859, 0.00321).items()}
    removals = fmr.monthly_rate_removals(as_fetched, _charges(9.8, 0.0476182, 0.00321), 0.0, tax)
    assert failed(removals) == []
    assert [len(r.taxes) for r in removals] == [1, 1, 0]
    # The tax also taken out of a charge that does not carry it: that charge no longer gives its figure.
    bad = failed(fmr.monthly_rate_removals(as_fetched, _charges(9.8, 0.0476182, 0.0031458), 0.0, tax))
    assert [r.label for r in bad] == ["Societal Benefits Charge, 2025-01"]


def test_monthly_rates_rebuild_with_a_sales_tax_in_every_charge() -> None:
    as_fetched = {k: [dict(v["monthly_rates"])] for k, v in _charges(6.00, 0.083859, 0.010443).items()}
    assert failed(fmr.monthly_rate_removals(as_fetched, _charges(5.63, 0.078649, 0.009794), 0.06625, None)) == []
    bad = failed(fmr.monthly_rate_removals(as_fetched, _charges(5.63, 0.083859, 0.009794), 0.06625, None))
    assert [r.label for r in bad] == ["Core Delivery Rate, 2025-01"]


# --- Source values -------------------------------------------------------------


def _write_source_values(path_config_dir: Path, held: float, **overrides: object) -> Path:
    (path_config_dir / "rev_requirement").mkdir(parents=True, exist_ok=True)
    (path_config_dir / "rev_requirement" / "bge.yaml").write_text(
        yaml.safe_dump({"delivery_revenue_requirement_from_rate_case": held})
    )
    entry: dict[str, object] = {
        "name": "BGE distribution revenue",
        "as_filed": ["731639007", "48718575"],
        "document": "Karas Direct, Exhibit E-2",
        "taxes_inside": [{"tax": "Maryland franchise tax", "how": "revenue", "rate": 0.02}],
        "platform_value": {
            "file": "rev_requirement/bge.yaml",
            "key": ["delivery_revenue_requirement_from_rate_case"],
        },
    }
    entry.update(overrides)
    path = path_config_dir / "taxes" / "source_values.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump({"source_values": [entry]}))
    return path


def test_source_value_printed_in_parts_is_their_sum(tmp_path: Path) -> None:
    values = load_source_values(_write_source_values(tmp_path, 764750430.36))
    assert values[0].as_filed_total == Decimal("780357582")
    removals = source_value_removals(tmp_path, values)
    assert failed(removals) == []
    assert removals[0].rebuilt == Decimal("780357582")


def test_source_value_flags_a_platform_value_that_drifted(tmp_path: Path) -> None:
    values = load_source_values(_write_source_values(tmp_path, 780357582.0))
    assert len(failed(source_value_removals(tmp_path, values))) == 1


def test_source_value_file_is_optional_and_strict(tmp_path: Path) -> None:
    assert load_source_values(tmp_path / "taxes" / "source_values.yaml") == []
    with pytest.raises(ValueError, match="quoted figure"):
        load_source_values(_write_source_values(tmp_path, 1.0, as_filed=780357582))
    path = _write_source_values(tmp_path, 1.0)
    data = yaml.safe_load(path.read_text())
    del data["source_values"][0]["document"]
    path.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError, match="expected the fields"):
        load_source_values(path)


def test_source_value_can_carry_its_library_key_and_short_link(tmp_path: Path) -> None:
    key = "karas_Docket9888Direct_2026"
    values = load_source_values(
        _write_source_values(tmp_path, 1.0, citekey=key, short_url=f"https://pub.switch.box/{key}")
    )
    assert (values[0].citekeys, values[0].short_urls) == ((key,), (f"https://pub.switch.box/{key}",))
    # A document in the library with no published copy has a key and no link.
    assert load_source_values(_write_source_values(tmp_path, 1.0, citekey=key))[0].short_urls == ()
    assert load_source_values(_write_source_values(tmp_path, 1.0))[0].citekeys == ()
    # A value worked out from two documents names both, each link its key's own.
    two = [key, "other_Key_2025"]
    links = [f"https://pub.switch.box/{k}" for k in two]
    values = load_source_values(_write_source_values(tmp_path, 1.0, citekey=two, short_url=links))
    assert values[0].citekeys == tuple(two)
    with pytest.raises(ValueError, match="short_url must be"):
        load_source_values(_write_source_values(tmp_path, 1.0, citekey=two, short_url=links[:1]))
    with pytest.raises(ValueError, match="short_url needs the citekey"):
        load_source_values(_write_source_values(tmp_path, 1.0, short_url=f"https://pub.switch.box/{key}"))
    with pytest.raises(ValueError, match="short_url must be"):
        load_source_values(_write_source_values(tmp_path, 1.0, citekey=key, short_url="https://pub.switch.box/other"))
    with pytest.raises(ValueError, match="expected the fields"):
        load_source_values(_write_source_values(tmp_path, 1.0, zotero_key="ABCD1234"))


def test_source_value_needs_its_platform_value_to_exist(tmp_path: Path) -> None:
    place = {"file": "rev_requirement/bge.yaml", "key": ["no_such_key"]}
    values = load_source_values(_write_source_values(tmp_path, 1.0, platform_value=place))
    with pytest.raises(TaxRemovalError, match="no_such_key"):
        source_value_removals(tmp_path, values)


def test_source_value_reads_json_and_list_positions(tmp_path: Path) -> None:
    (tmp_path / "tariffs").mkdir()
    (tmp_path / "tariffs" / "x.json").write_text(json.dumps({"items": [{"fixedchargefirstmeter": 9.8}]}))
    place = {"file": "tariffs/x.json", "key": ["items", 0, "fixedchargefirstmeter"]}
    values = load_source_values(_write_source_values(tmp_path, 1.0, as_filed="10.00", platform_value=place))
    assert failed(source_value_removals(tmp_path, values)) == []


def test_source_value_with_parts_taxed_differently_puts_the_tax_back_as_an_amount(tmp_path: Path) -> None:
    """A $6.00 charge with a 2% revenue tax inside plus a $0.32 surcharge with none, held as 5.88 + 0.32."""
    (tmp_path / "tariffs").mkdir()
    place = {"file": "tariffs/x.json", "key": ["items", 0, "fixedchargefirstmeter"]}
    tax = {"tax": "franchise tax", "how": "revenue", "rate": 0.02}
    parts = [{"figure": "6.00", "taxes_inside": [tax]}, {"figure": "0.32", "taxes_inside": []}]
    path = _write_source_values(tmp_path, 1.0, as_filed=parts, taxes_inside=[], platform_value=place)

    (tmp_path / "tariffs" / "x.json").write_text(json.dumps({"items": [{"fixedchargefirstmeter": 6.2}]}))
    values = load_source_values(path)
    assert values[0].tax_taken_out == Decimal("0.12")
    removals = source_value_removals(tmp_path, values)
    assert failed(removals) == []
    assert removals[0].rebuilt == Decimal("6.32")

    # Taking the tax out of the surcharge as well gives 6.1936, which does not rebuild 6.32.
    (tmp_path / "tariffs" / "x.json").write_text(json.dumps({"items": [{"fixedchargefirstmeter": 6.1936}]}))
    assert len(failed(source_value_removals(tmp_path, values))) == 1


def test_source_value_parts_with_their_own_taxes_leave_the_entry_taxes_empty(tmp_path: Path) -> None:
    tax = {"tax": "franchise tax", "how": "revenue", "rate": 0.02}
    parts = [{"figure": "6.00", "taxes_inside": [tax]}, {"figure": "0.32", "taxes_inside": []}]
    with pytest.raises(ValueError, match="carry their own taxes"):
        load_source_values(_write_source_values(tmp_path, 1.0, as_filed=parts))
    with pytest.raises(ValueError, match="carry their own taxes"):
        load_source_values(_write_source_values(tmp_path, 1.0, as_filed=[{"figure": "6.00"}], taxes_inside=[]))


# --- The repo's own files, and the command ---------------------------------------


def test_every_committed_before_tax_value_gives_its_source_figure() -> None:
    """Every state's gas reports and source_values.yaml pass."""
    path_hp_rates = _PROJECT_ROOT / "rate_design" / "hp_rates"
    problems = {
        state: vtr.validate_state(state, path_config_dir)
        for state, path_config_dir in vtr.state_config_dirs(path_hp_rates).items()
    }
    assert problems == {state: [] for state in problems}
    assert {"ct", "md", "nj", "ny", "ri"} <= set(problems)


def test_committed_check_covers_the_values_with_a_tax_taken_out() -> None:
    """The check above is not passing by looking at nothing.

    Tied to today's states on purpose: New Jersey gas carries the Sales and Use
    Tax and Maryland gas the franchise tax, and Connecticut and Maryland have
    filed figures with a revenue tax inside. A state that gains or loses a tax
    inside its values should change these counts; that is fine.
    """
    path_hp_rates = _PROJECT_ROOT / "rate_design" / "hp_rates"
    for state in ("nj", "md"):
        removals, reports, not_from_report = vtr.gas_removals(path_hp_rates / state / "config")
        assert reports >= 7
        assert sum(1 for r in removals if r.taxes) >= 36, state
        assert not_from_report == []
    for state in ("ct", "md"):
        path_config_dir = path_hp_rates / state / "config"
        values = load_source_values(path_config_dir / "taxes" / "source_values.yaml")
        assert sum(1 for r in source_value_removals(path_config_dir, values) if r.taxes) >= 2, state


def test_command_exits_with_an_error_when_a_value_does_not_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _write_source_values(tmp_path / "md" / "config", 780357582.0)
    monkeypatch.setattr(sys, "argv", ["x", "--state", "md", "--path-hp-rates", str(tmp_path)])
    with pytest.raises(SystemExit) as stop:
        vtr.main()
    assert stop.value.code == 1
    assert "BGE distribution revenue" in capsys.readouterr().out

    _write_source_values(tmp_path / "md" / "config", 764750430.36)
    vtr.main()
    assert "Every before-tax value gives its source figure" in capsys.readouterr().out


def test_command_needs_a_state_that_exists(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["x", "--state", "zz", "--path-hp-rates", str(tmp_path)])
    with pytest.raises(SystemExit, match="zz"):
        vtr.main()


def _write_tariff_and_components(path_config_dir: Path, held: float) -> None:
    import yaml

    tariffs = path_config_dir / "tariffs" / "electric"
    tariffs.mkdir(parents=True)
    urdb = {"fixedchargefirstmeter": held, "energyratestructure": [[{"rate": 0.059, "unit": "kWh"}]]}
    (tariffs / "x_default.json").write_text(json.dumps({"items": [urdb]}))
    part = {"rate_name": "Customer Charge", "charge_class": ["DISTRIBUTION"]}
    components = {
        "fixedchargefirstmeter": {
            "value": 9.8,
            "components": {
                "customer_charge": part | {"as_fetched": 10.0, "revenue_tax": 0.02, "before_tax": 9.8, "in_tariff": 9.8}
            },
        },
        "energyratestructure": [
            {
                "period": 0,
                "months": list(range(1, 13)),
                "tiers": [
                    {
                        "rate": 0.059,
                        "components": {
                            "energy_charge": part | {"as_fetched": 0.05, "before_tax": 0.05, "in_tariff": 0.05},
                            "rider": part | {"as_fetched": 0.009, "before_tax": 0.009, "in_tariff": 0.009},
                        },
                    }
                ],
            }
        ],
    }
    snapshots = path_config_dir / "rev_requirement" / "top-ups" / "default_tariffs"
    snapshots.mkdir(parents=True)
    (snapshots / "x_components.yaml").write_text(
        yaml.safe_dump(
            {"tariff_key": "x", "tariffs": {"x_default.json": components, "x_default_supply.json": components}}
        )
    )


def test_tariff_components_are_checked_against_the_tariff_file(tmp_path: Path) -> None:
    from utils.validations.validate_tax_removal import tariff_component_checks

    assert tariff_component_checks(tmp_path) == (0, 0, [])
    _write_tariff_and_components(tmp_path, 9.8)
    checked, files, problems = tariff_component_checks(tmp_path)
    # The supply file named by the components is not there.
    assert (checked, files) == (2, 1)
    assert problems == ["x_components.yaml: no tariff file x_default_supply.json in electric/"]


def test_tariff_components_flag_a_tariff_file_edited_after_the_fetch(tmp_path: Path) -> None:
    from utils.validations.validate_tax_removal import tariff_component_checks

    _write_tariff_and_components(tmp_path, 10.0)
    _checked, _files, problems = tariff_component_checks(tmp_path)
    assert "x_default.json: fixedchargefirstmeter: the tariff holds 10.0, its components add up to 9.8" in problems
