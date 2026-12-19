"""Unit tests for Maryland FY26 OHEP benefit assignment and application."""

from __future__ import annotations

from types import ModuleType

import numpy as np
import polars as pl
import pytest

from utils.post import build_master_bills, build_master_bills_prefect
from utils.post.apply_md_ohep_to_master_bills import (
    _apply_bge_proposed_lim,
    _apply_md_ohep_benefits,
    _enrich_bge_proposed_lim_inputs,
    _sample_md_participation,
    _validate_md_ohep,
    _warn_md_lim_scope,
    primary_heating_fuel_expr,
)
from utils.post.lmi_common import (
    assign_md_eusp_kwh_band_expr,
    assign_md_ohep_level_expr,
    get_md_bge_proposed_lim_rates_df,
    get_md_eusp_benefits_df,
    get_md_meap_benefits_df,
    load_md_ohep_config,
    stable_uniform_draws,
)

MONTHS = [
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
    "Annual",
]


def test_load_md_ohep_config() -> None:
    config = load_md_ohep_config()
    assert config["program_year"] == "fy26"
    assert [level["level"] for level in config["poverty_levels"]] == [1, 2, 3, 4, 5]
    assert [level["level"] for level in config["excluded_levels"]] == [6, 7]


def test_assign_md_ohep_level_boundaries() -> None:
    df = pl.DataFrame(
        {
            "fpl_pct": [
                None,
                -1.0,
                0.0,
                25.0,
                25.01,
                50.0,
                50.01,
                100.0,
                100.01,
                150.0,
                150.01,
                200.0,
                200.01,
            ]
        }
    )
    result = df.with_columns(assign_md_ohep_level_expr("fpl_pct").alias("level"))
    assert result["level"].to_list() == [0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 0]


def test_assign_md_eusp_kwh_band_boundaries() -> None:
    df = pl.DataFrame(
        {
            "annual_kwh": [
                None,
                -1.0,
                0.0,
                4000.0,
                4000.01,
                8000.0,
                8000.01,
                12000.0,
                12000.01,
            ]
        }
    )
    result = df.with_columns(assign_md_eusp_kwh_band_expr("annual_kwh").alias("band"))
    assert result["band"].to_list() == [0, 0, 1, 1, 2, 2, 3, 3, 4]


def test_meap_source_matrix_cells() -> None:
    benefits = get_md_meap_benefits_df()
    l1_gas = benefits.filter((pl.col("ohep_poverty_level") == 1) & (pl.col("primary_heating_fuel") == "gas"))
    l5_oil = benefits.filter((pl.col("ohep_poverty_level") == 5) & (pl.col("primary_heating_fuel") == "oil_kerosene"))
    assert l1_gas["meap_annual_benefit"].item() == 550.0
    assert l5_oil["meap_annual_benefit"].item() == 650.0
    assert benefits.height == 25


def test_eusp_source_matrix_cells() -> None:
    benefits = get_md_eusp_benefits_df()
    l1_electric_band4 = benefits.filter(
        (pl.col("ohep_poverty_level") == 1)
        & (pl.col("primary_heating_fuel") == "electric")
        & (pl.col("eusp_kwh_band") == 4)
    )
    l5_gas_band1 = benefits.filter(
        (pl.col("ohep_poverty_level") == 5) & (pl.col("primary_heating_fuel") == "gas") & (pl.col("eusp_kwh_band") == 1)
    )
    assert l1_electric_band4["eusp_annual_benefit"].item() == 1000.0
    assert l5_gas_band1["eusp_annual_benefit"].item() == 175.0
    assert benefits.height == 100


def test_bge_proposed_lim_source_rates() -> None:
    rates = get_md_bge_proposed_lim_rates_df()
    level_1 = rates.filter(pl.col("ohep_poverty_level") == 1)
    level_5 = rates.filter(pl.col("ohep_poverty_level") == 5)
    assert level_1["bge_proposed_lim_electric_heat_rate"].item() == 0.08372
    assert level_1["bge_proposed_lim_non_electric_heat_rate"].item() == 0.13507
    assert level_1["bge_proposed_lim_gas_rate"].item() == 0.5768
    assert level_5["bge_proposed_lim_electric_heat_rate"].item() == 0.0
    assert level_5["bge_proposed_lim_non_electric_heat_rate"].item() == 0.05803
    assert level_5["bge_proposed_lim_gas_rate"].item() == 0.0
    assert rates.height == 5


def test_md_lim_scope_warning_lists_unsupported_utilities() -> None:
    master = pl.DataFrame(
        {
            "sb.electric_utility": ["bge", "pepco"],
            "sb.gas_utility": ["bge", "washgas"],
        }
    )
    with pytest.warns(
        RuntimeWarning,
        match=r"only for BGE.*electric=\['pepco'\].*gas=\['washgas'\]",
    ):
        _warn_md_lim_scope(master)


def test_primary_heating_fuel_mapping_and_hp_override() -> None:
    df = pl.DataFrame(
        {
            "postprocess_group.has_hp": [True, False, False, False, False, False],
            "in.heating_fuel": [
                "Natural Gas",
                "Electricity",
                "Natural Gas",
                "Fuel Oil",
                "Propane",
                "Other Fuel",
            ],
        }
    ).with_columns(primary_heating_fuel_expr().alias("fuel"))
    assert df["fuel"].to_list() == [
        "electric",
        "electric",
        "gas",
        "oil_kerosene",
        "propane",
        "wood_coal",
    ]


def _make_enriched_master(
    *,
    bldg_id: int,
    fuel: str,
    monthly_elec: float,
    monthly_gas: float,
    monthly_oil: float,
    monthly_propane: float,
    meap: float,
    eusp: float,
    participates: bool = True,
) -> pl.DataFrame:
    rows: list[dict[str, object]] = []
    for month in MONTHS:
        multiplier = 12.0 if month == "Annual" else 1.0
        rows.append(
            {
                "bldg_id": bldg_id,
                "month": month,
                "elec_total_bill": monthly_elec * multiplier,
                "gas_total_bill": monthly_gas * multiplier,
                "oil_total_bill": monthly_oil * multiplier,
                "propane_total_bill": monthly_propane * multiplier,
                "energy_total_bill": (monthly_elec + monthly_gas + monthly_oil + monthly_propane) * multiplier,
                "primary_heating_fuel": fuel,
                "meap_annual_benefit": meap,
                "eusp_annual_benefit": eusp,
                "participates": participates,
                "is_lmi_elec": eusp > 0 or (fuel == "electric" and meap > 0),
            }
        )
    return pl.DataFrame(rows)


def test_apply_electric_heat_stacks_meap_and_eusp() -> None:
    master = _make_enriched_master(
        bldg_id=1,
        fuel="electric",
        monthly_elec=200.0,
        monthly_gas=0.0,
        monthly_oil=0.0,
        monthly_propane=0.0,
        meap=100.0,
        eusp=1000.0,
    )
    result = _apply_md_ohep_benefits(master, 100, keep_component_columns=True)
    annual = result.filter(pl.col("month") == "Annual")
    assert annual["elec_total_bill_lmi_100"].item() == pytest.approx(1300.0)
    assert annual["energy_total_bill_lmi_100"].item() == pytest.approx(1300.0)
    assert annual["meap_annual_credit_100"].item() == 100.0
    assert annual["eusp_annual_credit_100"].item() == 1000.0
    _validate_md_ohep(result, 100, 1.0)


def test_meap_and_eusp_can_be_toggled_independently() -> None:
    master = _make_enriched_master(
        bldg_id=1,
        fuel="electric",
        monthly_elec=200.0,
        monthly_gas=0.0,
        monthly_oil=0.0,
        monthly_propane=0.0,
        meap=100.0,
        eusp=1000.0,
    )
    eusp_only = _apply_md_ohep_benefits(
        master,
        100,
        keep_component_columns=True,
        include_meap=False,
    )
    meap_only = _apply_md_ohep_benefits(
        master,
        100,
        keep_component_columns=True,
        include_eusp=False,
    )
    assert eusp_only.filter(pl.col("month") == "Annual")["elec_total_bill_lmi_100"].item() == pytest.approx(1400.0)
    assert meap_only.filter(pl.col("month") == "Annual")["elec_total_bill_lmi_100"].item() == pytest.approx(2300.0)
    assert eusp_only["meap_annual_credit_100"].sum() == 0.0
    assert meap_only["eusp_annual_credit_100"].sum() == 0.0


def test_apply_gas_heat_splits_meap_and_eusp_by_bill() -> None:
    master = _make_enriched_master(
        bldg_id=2,
        fuel="gas",
        monthly_elec=100.0,
        monthly_gas=100.0,
        monthly_oil=0.0,
        monthly_propane=0.0,
        meap=550.0,
        eusp=350.0,
    )
    result = _apply_md_ohep_benefits(master, 100, keep_component_columns=False)
    annual = result.filter(pl.col("month") == "Annual")
    assert annual["elec_total_bill_lmi_100"].item() == pytest.approx(850.0)
    assert annual["gas_total_bill_lmi_100"].item() == pytest.approx(650.0)
    assert annual["energy_total_bill_lmi_100"].item() == pytest.approx(1500.0)


def test_credit_exceeds_annual_bill_zeros_all_months() -> None:
    """When annual credit > annual bill, all months go to $0."""
    master = _make_enriched_master(
        bldg_id=3,
        fuel="electric",
        monthly_elec=20.0,
        monthly_gas=0.0,
        monthly_oil=0.0,
        monthly_propane=0.0,
        meap=100.0,
        eusp=1000.0,
    )
    result = _apply_md_ohep_benefits(master, 100, keep_component_columns=False)
    assert result["elec_total_bill_lmi_100"].min() == 0.0
    assert result.filter(pl.col("month") == "Annual")["elec_total_bill_lmi_100"].item() == 0.0


def test_proportional_allocation_preserves_full_grant() -> None:
    """Non-uniform monthly bills: full grant is consumed, no credit is lost.

    With equal-12ths: monthly credit = $1100/12 ≈ $91.67. In months where the
    bill ($50) < credit, the excess is lost. Annual discounted would be < $500.

    With proportional allocation: fraction_remaining = (1200-1100)/1200 ≈ 0.0833.
    Each month's discounted bill = month_bill × 0.0833. Annual = $100.
    The full $1100 grant is applied.
    """
    months_bills = [50, 50, 50, 150, 150, 150, 150, 150, 100, 100, 50, 50]
    annual_total = sum(months_bills)
    assert annual_total == 1200

    rows: list[dict[str, object]] = []
    for i, month in enumerate(MONTHS[:-1]):
        rows.append(
            {
                "bldg_id": 99,
                "month": month,
                "elec_total_bill": float(months_bills[i]),
                "gas_total_bill": 0.0,
                "oil_total_bill": 0.0,
                "propane_total_bill": 0.0,
                "energy_total_bill": float(months_bills[i]),
                "primary_heating_fuel": "electric",
                "meap_annual_benefit": 100.0,
                "eusp_annual_benefit": 1000.0,
                "participates": True,
                "is_lmi_elec": True,
            }
        )
    rows.append(
        {
            "bldg_id": 99,
            "month": "Annual",
            "elec_total_bill": float(annual_total),
            "gas_total_bill": 0.0,
            "oil_total_bill": 0.0,
            "propane_total_bill": 0.0,
            "energy_total_bill": float(annual_total),
            "primary_heating_fuel": "electric",
            "meap_annual_benefit": 100.0,
            "eusp_annual_benefit": 1000.0,
            "participates": True,
            "is_lmi_elec": True,
        }
    )
    master = pl.DataFrame(rows)

    result = _apply_md_ohep_benefits(master, 100, keep_component_columns=False)
    annual = result.filter(pl.col("month") == "Annual")

    # Full $1100 credit consumed: annual discounted = 1200 - 1100 = $100
    assert annual["elec_total_bill_lmi_100"].item() == pytest.approx(100.0)
    # No monthly bill is negative
    monthly = result.filter(pl.col("month") != "Annual")
    assert monthly.filter(pl.col("elec_total_bill_lmi_100") < 0.0).height == 0
    # Each month is proportionally reduced (same fraction)
    fraction = 100.0 / 1200.0
    for i, month in enumerate(MONTHS[:-1]):
        row = result.filter(pl.col("month") == month)
        expected = months_bills[i] * fraction
        assert row["elec_total_bill_lmi_100"].item() == pytest.approx(expected, abs=1e-6)

    _validate_md_ohep(result, 100, 1.0)


def test_nonparticipant_bills_are_unchanged() -> None:
    master = _make_enriched_master(
        bldg_id=4,
        fuel="propane",
        monthly_elec=100.0,
        monthly_gas=0.0,
        monthly_oil=0.0,
        monthly_propane=100.0,
        meap=1000.0,
        eusp=350.0,
        participates=False,
    )
    result = _apply_md_ohep_benefits(master, 0, keep_component_columns=True)
    assert result["elec_total_bill_lmi_0"].to_list() == result["elec_total_bill"].to_list()
    assert result["propane_total_bill_lmi_0"].to_list() == result["propane_total_bill"].to_list()
    assert result["meap_annual_credit_0"].sum() == 0.0
    assert result["eusp_annual_credit_0"].sum() == 0.0


def test_electric_meap_without_eusp_still_discounts_electric() -> None:
    master = _make_enriched_master(
        bldg_id=5,
        fuel="electric",
        monthly_elec=100.0,
        monthly_gas=0.0,
        monthly_oil=0.0,
        monthly_propane=0.0,
        meap=120.0,
        eusp=0.0,
    )
    result = _apply_md_ohep_benefits(master, 100, keep_component_columns=True)
    annual = result.filter(pl.col("month") == "Annual")
    assert annual["elec_total_bill_lmi_100"].item() == pytest.approx(1080.0)
    assert annual["applied_discount_elec_100"].item() is True
    assert annual["meap_annual_credit_100"].item() == 120.0
    assert annual["eusp_annual_credit_100"].item() == 0.0
    _validate_md_ohep(result, 100, 1.0)


def test_bge_proposed_lim_applies_volumetric_credits_after_ohep() -> None:
    rows: list[dict[str, object]] = []
    for month in MONTHS:
        multiplier = 12.0 if month == "Annual" else 1.0
        rows.append(
            {
                "bldg_id": 1,
                "month": month,
                "sb.electric_utility": "bge",
                "sb.gas_utility": "bge",
                "ohep_poverty_level": 1,
                "primary_heating_fuel": "electric",
                "participates": True,
                "elec_total_bill_lmi_100": 50.0 * multiplier,
                "gas_total_bill_lmi_100": 10.0 * multiplier,
                "oil_total_bill_lmi_100": 0.0,
                "propane_total_bill_lmi_100": 0.0,
                "energy_total_bill_lmi_100": 60.0 * multiplier,
                "elec_grid_kwh": 100.0 * multiplier,
                "gas_therms": 1.0 * multiplier,
            }
        )

    enriched = _enrich_bge_proposed_lim_inputs(pl.DataFrame(rows))
    result = _apply_bge_proposed_lim(enriched, 100)
    monthly = result.filter(pl.col("month") == "Jan")
    annual = result.filter(pl.col("month") == "Annual")

    assert monthly["elec_total_bill_lmi_100"].item() == pytest.approx(50.0 - 100.0 * 0.08372)
    assert monthly["gas_total_bill_lmi_100"].item() == pytest.approx(10.0 - 0.5768)
    assert annual["bge_proposed_lim_electric_credit_100"].item() == pytest.approx(12 * 100.0 * 0.08372)
    assert annual["bge_proposed_lim_gas_credit_100"].item() == pytest.approx(12 * 0.5768)
    assert annual["energy_total_bill_lmi_100"].item() == pytest.approx(
        annual["elec_total_bill_lmi_100"].item() + annual["gas_total_bill_lmi_100"].item()
    )
    assert annual["applied_bge_proposed_lim_electric_100"].item() is True
    assert annual["applied_bge_proposed_lim_gas_100"].item() is True


def test_bge_proposed_lim_is_zero_for_nonparticipants_and_other_utilities() -> None:
    master = pl.DataFrame(
        {
            "bldg_id": [1, 2],
            "month": ["Jan", "Jan"],
            "sb.electric_utility": ["bge", "pepco"],
            "sb.gas_utility": ["bge", "none"],
            "ohep_poverty_level": [1, 1],
            "primary_heating_fuel": ["gas", "gas"],
            "participates": [False, True],
            "elec_total_bill_lmi_100": [50.0, 50.0],
            "gas_total_bill_lmi_100": [10.0, 0.0],
            "oil_total_bill_lmi_100": [0.0, 0.0],
            "propane_total_bill_lmi_100": [0.0, 0.0],
            "energy_total_bill_lmi_100": [60.0, 50.0],
            "elec_grid_kwh": [100.0, 100.0],
            "gas_therms": [1.0, 0.0],
        }
    )
    enriched = _enrich_bge_proposed_lim_inputs(master)
    assert enriched["bge_proposed_lim_electric_rate"].to_list() == [0.13507, 0.0]
    assert enriched["bge_proposed_lim_gas_rate"].to_list() == [0.5768, 0.0]


def test_unknown_participation_mode_raises() -> None:
    profiles = pl.DataFrame({"bldg_id": [1], "ohep_poverty_level": [3], "fpl_pct": [50.0]})
    with pytest.raises(ValueError, match="participation_mode"):
        _sample_md_participation(profiles, 0.4, "coin-flip", 42)


def test_sampling_never_selects_ineligible_profiles() -> None:
    profiles = pl.DataFrame(
        {
            "bldg_id": [1, 2],
            "ohep_poverty_level": [3, 0],
            "fpl_pct": [50.0, 250.0],
        }
    )
    sampled = _sample_md_participation(profiles, 1.0, "uniform", 42)
    assert sampled["participates"].to_list() == [True, False]


def test_weighted_sampling_handles_no_eligible_profiles() -> None:
    profiles = pl.DataFrame(
        {
            "bldg_id": [1, 2],
            "ohep_poverty_level": [0, 0],
            "fpl_pct": [250.0, 300.0],
        }
    )
    sampled = _sample_md_participation(profiles, 0.4, "weighted", 42)
    assert sampled["participates"].to_list() == [False, False]


def _income_profiles(n: int = 200) -> pl.DataFrame:
    """Profiles with a range of incomes; every fourth home is above 200% FPL."""
    fpl = [10.0 + (i * 7) % 190 for i in range(n)]
    return pl.DataFrame(
        {
            "bldg_id": list(range(1000, 1000 + n)),
            "fpl_pct": [250.0 if i % 4 == 0 else f for i, f in enumerate(fpl)],
        }
    ).with_columns(assign_md_ohep_level_expr("fpl_pct").alias("ohep_poverty_level"))


@pytest.mark.parametrize("mode", ["weighted", "uniform"])
def test_participants_do_not_change_when_a_home_gains_a_grant_after_upgrade(mode: str) -> None:
    """Regression: two MD homes with no heating fuel before the upgrade earn a grant only after it.

    Participants used to be drawn from homes with a grant at each stage, so those homes
    changed the pool and reshuffled the whole draw between the before and after tables.
    """
    before = _income_profiles().with_columns(pl.lit(True).alias("is_lmi_any"))
    no_grant_before = before.filter(pl.col("ohep_poverty_level") > 0)["bldg_id"].head(2).to_list()
    before = before.with_columns(
        pl.when(pl.col("bldg_id").is_in(no_grant_before))
        .then(False)
        .otherwise(pl.col("is_lmi_any"))
        .alias("is_lmi_any")
    )
    after = before.with_columns(pl.lit(True).alias("is_lmi_any"))

    sampled_before = _sample_md_participation(before, 0.28, mode, 42)
    sampled_after = _sample_md_participation(after, 0.28, mode, 42)

    assert sampled_before.sort("bldg_id")["participates"].to_list() == (
        sampled_after.sort("bldg_id")["participates"].to_list()
    )


def test_weighted_participation_counts_income_eligible_homes() -> None:
    profiles = _income_profiles()
    n_eligible = profiles.filter(pl.col("ohep_poverty_level") > 0).height
    sampled = _sample_md_participation(profiles, 0.28, "weighted", 42)

    assert sampled["participates"].sum() == round(n_eligible * 0.28)
    assert sampled.filter(pl.col("participates") & (pl.col("ohep_poverty_level") < 1)).is_empty()


def test_weighted_participation_is_stable_when_other_homes_are_added() -> None:
    """Building one utility alone or with another should pick nearly the same homes."""
    profiles = _income_profiles(400)
    utility_a = profiles.filter(pl.col("bldg_id") % 2 == 0)

    alone = _sample_md_participation(utility_a, 0.28, "weighted", 42).filter(pl.col("participates"))
    together = _sample_md_participation(profiles, 0.28, "weighted", 42).filter(
        pl.col("participates") & (pl.col("bldg_id") % 2 == 0)
    )
    overlap = len(set(alone["bldg_id"]) & set(together["bldg_id"]))

    assert overlap >= 0.8 * min(alone.height, together.height)


def test_weighted_participation_favors_lower_incomes() -> None:
    profiles = _income_profiles(2000)
    sampled = _sample_md_participation(profiles, 0.28, "weighted", 42).filter(pl.col("ohep_poverty_level") > 0)
    mean_fpl = sampled.group_by("participates").agg(pl.col("fpl_pct").mean()).sort("participates")["fpl_pct"]

    assert mean_fpl[1] < mean_fpl[0]


def test_stable_uniform_draws_do_not_depend_on_other_buildings() -> None:
    ids = np.array([5, 17, 123456, 999999], dtype=np.int64)
    together = stable_uniform_draws(ids, 42)
    alone = np.array([stable_uniform_draws(np.array([i]), 42)[0] for i in ids])

    assert np.array_equal(together, alone)
    assert np.all((together > 0) & (together < 1))
    assert not np.array_equal(together, stable_uniform_draws(ids, 7))


@pytest.mark.parametrize("builder", [build_master_bills, build_master_bills_prefect])
def test_master_builder_dispatches_md_ohep(
    builder: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    master = pl.DataFrame({"bldg_id": [1]})
    expected = pl.DataFrame({"bldg_id": [1], "md_ohep_called": [True]})
    captured: dict[str, object] = {}

    def fake_apply(master_arg: pl.DataFrame, **kwargs: object) -> pl.DataFrame:
        captured["master"] = master_arg
        captured.update(kwargs)
        return expected

    monkeypatch.setattr(builder, "apply_md_ohep_to_master", fake_apply)
    monkeypatch.setattr(builder, "get_aws_storage_options", lambda: {"region": "x"})

    result = builder._apply_lmi_discounts_to_master(
        master,
        state_upper="MD",
        utilities=["bge"],
        upgrade="00",
        path_resstock_release="/resstock",
        lmi_fpl_year=2025,
        lmi_cpi_s3_path="s3://cpi/",
        lmi_participation_rates=[1.0, 0.4],
        lmi_participation_mode="weighted",
        lmi_seed=42,
        lmi_calculation_type="monthly",
        include_lim=True,
    )

    assert result.equals(expected)
    assert captured["master"] is master
    assert captured["state"] == "MD"
    assert captured["upgrade"] == "00"
    assert captured["participation_rates"] == [1.0, 0.4]
    assert captured["opts"] == {"region": "x"}
    assert captured["include_lim"] is True
