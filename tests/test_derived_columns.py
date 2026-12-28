"""Net, site-energy and emissions columns stay right after every load-adjustment step."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from data.resstock.load_curve.adjust_gas_usage import adjust_gas_usage_hourly_dir, scale_gas_hourly
from data.resstock.load_curve.adjust_mf_electricity import (
    ANNUAL_ELECTRICITY_COL,
    BUILDING_TYPE_RECS_COL,
    FLOOR_AREA_COL,
    NON_HVAC_RELATED_ELECTRICITY_COLS,
    _adjust_mf_electricity_hourly_one_bldg,
    _get_non_hvac_mf_to_sf_ratios,
    adjust_mf_electricity_parquet,
)
from data.resstock.load_curve.aggregate_loads import monthly_aggregation_exprs
from data.resstock.load_curve.approximate_non_hp_load import update_load_curve_hourly
from data.resstock.load_curve.correct_ach50_infiltration import (
    BuildingCorrection,
    EndUseGroup,
    GroupDefinition,
    _process_one_building,
)
from data.resstock.load_curve.derived_columns import (
    ANNUAL_SUFFIXES,
    check_annual_dir,
    check_load_curve_dir,
    drop_emissions_hourly_dir,
    main,
    recompute_net_and_site_energy,
    repair_annual_dir,
    repair_load_curve_dir,
)
from data.resstock.manifest import read_manifest, write_manifest
from tests.resstock_frames import (
    EMISSIONS_COL,
    assert_derived_columns_consistent,
    assert_only_derived_columns_differ,
    hourly_frame,
    with_derived_inputs,
)

ELEC_TOTAL = "out.electricity.total.energy_consumption"
GAS_TOTAL = "out.natural_gas.total.energy_consumption"
PV = "out.electricity.pv.energy_consumption"
ANNUAL_PV = "out.electricity.pv.energy_consumption.kwh"


def _write(directory: Path, bldg_id: int, end_use_kwh: float = 1.0) -> pl.DataFrame:
    df = hourly_frame(bldg_id, end_use_kwh)
    df.write_parquet(directory / f"{bldg_id}-0.parquet")
    return df


# ---- the function itself ----


@pytest.mark.parametrize("lazy", [False, True])
def test_recompute_replaces_stale_values_and_touches_nothing_else(lazy: bool) -> None:
    before = hourly_frame(1)
    after = recompute_net_and_site_energy(before.lazy()).collect() if lazy else recompute_net_and_site_energy(before)
    assert_derived_columns_consistent(after)
    assert after.columns == before.columns
    assert_only_derived_columns_differ(after, before)


def test_recompute_raises_on_missing_column() -> None:
    with pytest.raises(ValueError, match="propane"):
        recompute_net_and_site_energy(hourly_frame(1).drop("out.propane.total.energy_consumption"))


# ---- after each pipeline step ----


def test_gas_scaling_updates_site_energy(tmp_path: Path) -> None:
    before = _write(tmp_path, 1)
    adjust_gas_usage_hourly_dir(tmp_path, 1.5, max_workers=1)
    after = pl.read_parquet(tmp_path / "1-0.parquet")
    assert after[GAS_TOTAL][0] == pytest.approx(before[GAS_TOTAL][0] * 1.5)
    assert after[PV].equals(before[PV])
    assert_derived_columns_consistent(after)
    # The gas columns are what the scaling alone gives: the step's own result did not change.
    assert_only_derived_columns_differ(after, scale_gas_hourly(before.lazy(), 1.5).collect())


def test_mf_adjustment_updates_net_and_site_energy(tmp_path: Path) -> None:
    """Multifamily buildings use twice the kWh per sqft, so the step halves their non-HVAC end uses."""
    hourly_dir = tmp_path / "hourly"
    hourly_dir.mkdir()
    before = _write(hourly_dir, 3)
    path_metadata = tmp_path / "metadata.parquet"
    pl.DataFrame(
        {
            "bldg_id": [1, 2, 3, 4],
            BUILDING_TYPE_RECS_COL: ["Single-Family Detached"] * 2 + ["Multi-Family with 5+ Units"] * 2,
            FLOOR_AREA_COL: ["1000"] * 4,
            # Building 4 only feeds the ratio; it has no hourly file.
            "mf_non_hvac_electricity_adjusted": [False, False, False, True],
        }
    ).write_parquet(path_metadata)
    # PV is in the step's column list. Its annual values are negative, as in ResStock,
    # so it gets no ratio and the step leaves it and its share of the total alone.
    annual = pl.DataFrame(
        {"bldg_id": [1, 2, 3, 4], ANNUAL_ELECTRICITY_COL: [5000.0] * 4}
        | {c: [100.0, 100.0, 200.0, 200.0] for c in NON_HVAC_RELATED_ELECTRICITY_COLS}
        | {ANNUAL_PV: [-50.0] * 4}
    )
    ratios = _get_non_hvac_mf_to_sf_ratios(annual.lazy(), pl.scan_parquet(path_metadata))
    assert ratios[ANNUAL_PV] == 1.0
    adjust_mf_electricity_parquet(
        metadata=pl.scan_parquet(path_metadata),
        input_load_curve_annual=annual.lazy(),
        load_curve_hourly_dir=hourly_dir,
        path_metadata=path_metadata,
        storage_options={},
    )
    after = pl.read_parquet(hourly_dir / "3-0.parquet")
    halved = (len(NON_HVAC_RELATED_ELECTRICITY_COLS) - 1) * 0.5
    assert after[ELEC_TOTAL][0] == pytest.approx(before[ELEC_TOTAL][0] - halved)
    assert after[PV].equals(before[PV])
    assert_derived_columns_consistent(after)
    # Every other column is what the adjustment alone gives: the step's own result did not change.
    assert_only_derived_columns_differ(after, _adjust_mf_electricity_hourly_one_bldg(before.lazy(), ratios).collect())


def test_non_hp_approximation_updates_net_and_site_energy(tmp_path: Path) -> None:
    before = _write(tmp_path, 1, end_use_kwh=1.0)
    _write(tmp_path, 2, end_use_kwh=3.0)
    _write(tmp_path, 3, end_use_kwh=5.0)
    update_load_curve_hourly({1: [(2, 0.0), (3, 0.0)]}, tmp_path, tmp_path, "00", max_workers=1)
    after = pl.read_parquet(tmp_path / "1-0.parquet")
    # Six HVAC end uses go from 1 kWh to the neighbors' average of 4 kWh.
    assert after[ELEC_TOTAL][0] == pytest.approx(before[ELEC_TOTAL][0] + 6 * 3.0)
    assert after[PV].equals(before[PV])
    assert_derived_columns_consistent(after)


def test_infiltration_correction_fixes_net_that_was_already_stale(tmp_path: Path) -> None:
    """The step used to shift net by the change in total, which kept an error in its input."""
    input_dir, output_dir = tmp_path / "in", tmp_path / "out"
    input_dir.mkdir()
    output_dir.mkdir()
    before = _write(input_dir, 1)
    heating = "out.electricity.heating.energy_consumption"
    group = GroupDefinition(
        name="g",
        conditions=[],
        enduse_groups=[
            EndUseGroup(name="elec_heating", hourly_consumption_cols=[heating], annual_kwh_cols=[f"{heating}.kwh"])
        ],
    )
    correction = BuildingCorrection(
        enduse_name="elec_heating", annual_kwh=4.0, frac=0.25, delta_ach50=1.0, slope=0.1, intercept=1.0
    )
    _process_one_building(1, "00", input_dir, output_dir, [correction], group)
    after = pl.read_parquet(output_dir / "1-0.parquet")
    assert after[ELEC_TOTAL][0] == pytest.approx(before[ELEC_TOTAL][0] - 0.25)
    assert after[PV].equals(before[PV])
    assert_derived_columns_consistent(after)


# ---- emissions columns ----


def test_drop_emissions_covers_every_file_and_skips_done_ones(tmp_path: Path) -> None:
    before = _write(tmp_path, 1)
    before.drop(EMISSIONS_COL).write_parquet(tmp_path / "2-0.parquet")
    assert drop_emissions_hourly_dir(tmp_path, max_workers=1) == 1
    combined = pl.scan_parquet(tmp_path / "*.parquet").collect()
    assert EMISSIONS_COL not in combined.columns
    assert pl.read_parquet(tmp_path / "1-0.parquet").equals(before.drop(EMISSIONS_COL))
    assert sorted(p.name for p in tmp_path.iterdir()) == ["1-0.parquet", "2-0.parquet"]


def test_monthly_aggregation_skips_emissions_but_not_other_missing_columns() -> None:
    rules = {"timestamp": "first", ELEC_TOTAL: "sum", EMISSIONS_COL: "sum"}
    hourly = hourly_frame(1)
    out = hourly.drop(EMISSIONS_COL).select(monthly_aggregation_exprs(rules))
    assert out.columns == [ELEC_TOTAL]
    assert hourly.select(monthly_aggregation_exprs(rules)).columns == [ELEC_TOTAL]
    with pytest.raises(pl.exceptions.ColumnNotFoundError):
        hourly.drop(ELEC_TOTAL).select(monthly_aggregation_exprs(rules))


# ---- repairing an existing release ----


def _write_release(path_release: Path) -> dict[str, pl.DataFrame]:
    """A release with one building's hourly and monthly file and a two-building annual file, all stale."""
    partition = Path("state=CT") / "upgrade=00"
    before = {
        "load_curve_hourly": hourly_frame(1),
        "load_curve_monthly": hourly_frame(1, end_use_kwh=30.0, n_hours=2),
        "load_curve_annual": with_derived_inputs(
            pl.DataFrame({"bldg_id": [1, 2], "out.electricity.total.energy_consumption.kwh": [5000.0, 7000.0]}),
            ANNUAL_SUFFIXES,
        ),
    }
    for file_type, df in before.items():
        directory = path_release / file_type / partition
        directory.mkdir(parents=True)
        df.write_parquet(directory / ("annual.parquet" if file_type == "load_curve_annual" else "1-0.parquet"))
    return before


def test_repair_fixes_what_check_reports_and_changes_nothing_else(tmp_path: Path) -> None:
    before = _write(tmp_path, 1)
    gaps = check_load_curve_dir(tmp_path, max_workers=1)
    assert gaps["out.electricity.net.energy_consumption"][0] > 1
    assert gaps["emissions_columns"][0] == 1

    assert repair_load_curve_dir(tmp_path, max_workers=1) == 1
    after = pl.read_parquet(tmp_path / "1-0.parquet")
    assert_derived_columns_consistent(after)
    assert_only_derived_columns_differ(after, before)
    gaps = check_load_curve_dir(tmp_path, max_workers=1).drop("building")
    assert gaps.row(0) == pytest.approx((0, 0, 0, 0))
    assert repair_load_curve_dir(tmp_path, max_workers=1) == 0
    assert [p.name for p in tmp_path.iterdir()] == ["1-0.parquet"]


def test_repair_refuses_to_replace_a_file_when_another_column_would_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = _write(tmp_path, 1)

    def _recompute_and_break_a_total(df: pl.DataFrame, suffixes: tuple[str, ...]) -> pl.DataFrame:
        return recompute_net_and_site_energy(df, suffixes).with_columns(pl.col(ELEC_TOTAL) + 1.0)

    monkeypatch.setattr(
        "data.resstock.load_curve.derived_columns.recompute_net_and_site_energy", _recompute_and_break_a_total
    )
    with pytest.raises(RuntimeError, match="other than the derived ones"):
        repair_load_curve_dir(tmp_path, max_workers=1)
    assert pl.read_parquet(tmp_path / "1-0.parquet").equals(before)
    assert [p.name for p in tmp_path.iterdir()] == ["1-0.parquet"]


def test_repair_annual_file(tmp_path: Path) -> None:
    before = _write_release(tmp_path)["load_curve_annual"]
    annual_dir = tmp_path / "load_curve_annual" / "state=CT" / "upgrade=00"
    assert check_annual_dir(annual_dir)["out.site_energy.total.energy_consumption"].to_list() == [5999.0, 7999.0]

    assert repair_annual_dir(annual_dir) == 1
    after = pl.read_parquet(annual_dir / "annual.parquet")
    assert_derived_columns_consistent(after, ANNUAL_SUFFIXES)
    assert_only_derived_columns_differ(after, before, ANNUAL_SUFFIXES)
    assert check_annual_dir(annual_dir)["building"].to_list() == ["1", "2"]
    assert repair_annual_dir(annual_dir) == 0


def test_command_repairs_hourly_monthly_and_annual_and_records_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path_release = tmp_path / "res_test_sb"
    before = _write_release(path_release)
    write_manifest(path_release, {"runs": []})
    args = ["--path-release", str(path_release), "--state", "CT", "--upgrade-ids", "0", "--workers", "1"]

    monkeypatch.setattr("sys.argv", ["derived_columns", "check", *args])
    assert main() == 1
    assert "with emissions columns: 1" in capsys.readouterr().out
    assert read_manifest(path_release)["runs"] == []

    monkeypatch.setattr("sys.argv", ["derived_columns", "repair", *args])
    assert main() == 0
    partition = Path("state=CT") / "upgrade=00"
    for file_type, name, suffixes in (
        ("load_curve_hourly", "1-0.parquet", None),
        ("load_curve_monthly", "1-0.parquet", None),
        ("load_curve_annual", "annual.parquet", ANNUAL_SUFFIXES),
    ):
        after = pl.read_parquet(path_release / file_type / partition / name)
        kwargs = {"suffixes": suffixes} if suffixes else {}
        assert_derived_columns_consistent(after, **kwargs)
        assert_only_derived_columns_differ(after, before[file_type], **kwargs)
    (run,) = read_manifest(path_release)["runs"]
    assert run["status"] == "completed"
    assert run["args"]["file_types"] == ["load_curve_annual", "load_curve_hourly", "load_curve_monthly"]
    (step,) = run["steps"]
    assert step["step"] == "repair_derived_columns"
    assert step["details"]["files_rewritten"] == {
        "00": {"load_curve_hourly": 1, "load_curve_monthly": 1, "load_curve_annual": 1}
    }

    monkeypatch.setattr("sys.argv", ["derived_columns", "check", *args])
    assert main() == 0


def test_command_raises_when_the_state_and_upgrade_have_no_load_curves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    args = ["--path-release", str(tmp_path), "--state", "CT", "--upgrade-ids", "00"]
    monkeypatch.setattr("sys.argv", ["derived_columns", "check", *args])
    with pytest.raises(FileNotFoundError, match="upgrade=00"):
        main()
