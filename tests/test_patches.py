# tests/test_patches.py
"""Tests for utils/mid/patches.py — CAIRO performance monkey-patches."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

LOAD_DIR = Path("/data.sb/nrel/resstock/res_2024_amy2018_2/load_curve_hourly/state=RI/upgrade=00/")
SAMPLE_IDS = [100147, 100151, 100312]  # first 3 buildings from the upgrade dir
SOLAR_IDS = [8584, 85645, 121546]  # solar PV buildings (from RI upgrade=00)
ALL_IDS = SAMPLE_IDS + SOLAR_IDS


@pytest.fixture
def sample_filepaths():
    """Return {bldg_id: path} for ALL_IDS. Skip if data not accessible."""
    from utils.cairo import build_bldg_id_to_load_filepath

    if not LOAD_DIR.exists():
        pytest.skip("ResStock load dir not accessible")
    fps = build_bldg_id_to_load_filepath(
        path_resstock_loads=LOAD_DIR,
        building_ids=ALL_IDS,
    )
    if len(fps) < len(ALL_IDS):
        pytest.skip("Not all sample building IDs found")
    return fps


def test_combined_reader_matches_separate_reads(sample_filepaths):
    """_return_loads_combined returns same data as two separate _return_load calls."""
    from cairo.rates_tool.loads import _return_load

    from utils.mid.patches import _return_loads_combined

    target_year = 2025
    bldg_ids = list(sample_filepaths.keys())

    # reference: two separate reads
    ref_elec = _return_load(
        load_type="electricity",
        target_year=target_year,
        building_stock_sample=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )
    ref_gas = _return_load(
        load_type="gas",
        target_year=target_year,
        building_stock_sample=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    # patched: one combined read
    new_elec, new_gas = _return_loads_combined(
        target_year=target_year,
        building_ids=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    pd.testing.assert_frame_equal(
        new_elec.sort_index(),
        ref_elec.sort_index(),
        check_exact=False,
        rtol=1e-4,
        check_names=True,
    )
    pd.testing.assert_frame_equal(
        new_gas.sort_index(),
        ref_gas.sort_index(),
        check_exact=False,
        rtol=1e-4,
        check_names=True,
    )


def test_vectorized_aggregation_matches_cairo(sample_filepaths):
    """_vectorized_process_building_demand_by_period returns same agg_load as CAIRO."""
    from pathlib import Path

    from cairo.rates_tool.loads import _return_load
    from cairo.rates_tool.tariffs import get_default_tariff_structures

    # conftest applies the patches, so CAIRO's module attributes now point at the
    # vectorized versions; the unpatched reference is kept in utils.mid.patches.
    from utils.mid.patches import (
        _orig_process_building_demand_by_period,
        _vectorized_process_building_demand_by_period,
    )

    # Load the flat tariff used in run 1 — convert from URDB JSON to PySAM format,
    # matching how _initialize_tariffs prepares tariffs before calling
    # process_building_demand_by_period in the real run.
    tariff_path = (
        Path(__file__).resolve().parent.parent / "rate_design/hp_rates/ri/config/tariffs/electric/rie_flat.json"
    )
    if not tariff_path.exists():
        pytest.skip("rie_flat.json not found")

    tariff_base = get_default_tariff_structures(["rie_flat"], {"rie_flat": tariff_path})
    bldg_ids = list(sample_filepaths.keys())
    tariff_map = pd.DataFrame({"bldg_id": bldg_ids, "tariff_key": "rie_flat"})

    # Load electricity
    raw_load = _return_load(
        load_type="electricity",
        target_year=2025,
        building_stock_sample=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    # Reference: CAIRO's version
    ref_agg_load, _ref_agg_solar = _orig_process_building_demand_by_period(
        target_year=2025,
        load_col_key="total_fuel_electricity",
        prototype_ids=bldg_ids,
        tariff_base=tariff_base,
        tariff_map=tariff_map,
        prepassed_load=raw_load,
        solar_pv_compensation=None,
    )

    # Patched: vectorized version
    new_agg_load, _new_agg_solar = _vectorized_process_building_demand_by_period(
        target_year=2025,
        load_col_key="total_fuel_electricity",
        prototype_ids=bldg_ids,
        tariff_base=tariff_base,
        tariff_map=tariff_map,
        prepassed_load=raw_load,
        solar_pv_compensation=None,
    )

    # Sort both for comparison (row order may differ)
    sort_cols = [
        c for c in ["bldg_id", "month", "period", "tier", "charge_type"] if c in ref_agg_load.reset_index().columns
    ]
    ref_sorted = ref_agg_load.reset_index().sort_values(sort_cols).reset_index(drop=True)
    new_sorted = new_agg_load.reset_index().sort_values(sort_cols).reset_index(drop=True)

    # Compare numeric columns present in both
    numeric_cols = [c for c in ref_sorted.select_dtypes("number").columns if c in new_sorted.columns]
    for col in numeric_cols:
        pd.testing.assert_series_equal(
            ref_sorted[col].reset_index(drop=True),
            new_sorted[col].reset_index(drop=True),
            check_exact=False,
            rtol=1e-4,
            check_names=False,
        )


def test_vectorized_billing_matches_cairo(sample_filepaths):
    """_vectorized_run_system_revenues returns same bills as CAIRO."""
    from cairo.rates_tool import loads as _cairo_loads_orig
    from cairo.rates_tool.tariffs import get_default_tariff_structures

    from utils.mid.patches import _orig_run_system_revenues, _vectorized_run_system_revenues

    tariff_path = (
        Path(__file__).resolve().parent.parent / "rate_design/hp_rates/ri/config/tariffs/electric/rie_flat.json"
    )
    if not tariff_path.exists():
        pytest.skip("rie_flat.json not found")

    # Load tariff in PySAM format (same as the real run uses via _initialize_tariffs)
    tariff_base = get_default_tariff_structures(["rie_flat"], {"rie_flat": tariff_path})
    bldg_ids = list(sample_filepaths.keys())
    tariff_map = pd.DataFrame({"bldg_id": bldg_ids, "tariff_key": "rie_flat"})

    raw = _cairo_loads_orig._return_load(
        load_type="electricity",
        target_year=2025,
        building_stock_sample=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )
    # Use the original (pre-patch) process_building_demand_by_period for clean agg_load
    from utils.mid.patches import _orig_process_building_demand_by_period

    agg_load, agg_solar = _orig_process_building_demand_by_period(
        target_year=2025,
        load_col_key="total_fuel_electricity",
        prototype_ids=bldg_ids,
        tariff_base=tariff_base,
        tariff_map=tariff_map,
        prepassed_load=raw,
        solar_pv_compensation=None,
    )

    ref_bills = _orig_run_system_revenues(
        aggregated_load=agg_load,
        aggregated_solar=agg_solar,
        solar_compensation_df=None,
        prototype_ids=bldg_ids,
        tariff_config=tariff_base,
        tariff_strategy=tariff_map,
    )
    new_bills = _vectorized_run_system_revenues(
        aggregated_load=agg_load,
        aggregated_solar=agg_solar,
        solar_compensation_df=None,
        prototype_ids=bldg_ids,
        tariff_config=tariff_base,
        tariff_strategy=tariff_map,
    )

    pd.testing.assert_frame_equal(
        ref_bills.sort_index(),
        new_bills.sort_index(),
        check_exact=False,
        rtol=1e-4,
    )


def test_gas_bills_not_double_converted(sample_filepaths):
    """Gas bills computed via _return_loads_combined must NOT be 29x smaller than expected.

    The double-conversion bug: _return_loads_combined converts kWh->therms (once).
    CAIRO's aggregate_load_worker converts again. The result is therms * 0.034 ~= 0.034*therms.
    A correctly working gas path produces bills based on therms (not therms^2).

    This test verifies the bill magnitude is in the expected range for a real RI building.
    An average residential building uses ~500-1,200 therms/year. At ~$1.50/therm,
    annual gas bill should be ~$750-$1,800. If double-converted, the bill would be ~$26-$62.
    """
    from utils.mid.patches import _return_loads_combined

    bldg_ids = list(sample_filepaths.keys())[:1]  # just one building for speed

    _elec, gas = _return_loads_combined(
        target_year=2025,
        building_ids=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    # gas["load_data"] should be in therms -- check annual total is in reasonable range
    annual_therms = gas["load_data"].sum()

    # A single RI residential building: expect 200-1,500 therms/year total
    # If double-converted this would be 7-51 therms (too small)
    assert annual_therms > 100, (
        f"Annual gas load {annual_therms:.1f} therms looks double-converted "
        f"(expected 200-1500 for RI residential building)"
    )
    assert annual_therms < 5000, (
        f"Annual gas load {annual_therms:.1f} therms looks unconverted kWh "
        f"(expected 200-1500 therms for RI residential building)"
    )


def test_gas_path_produces_reasonable_bills(sample_filepaths):
    """After Phase 2/3 gas vectorization, gas monthly loads are in a plausible range.

    This test is expected to FAIL before the gas vectorization is applied (because CAIRO
    double-converts gas), and PASS after.

    RI residential gas: ~$50-$200/month in heating season, ~$10-$30 in summer.
    Double-converted bills would be ~$2-$7/month (too small).
    """
    import dask
    from cairo.rates_tool.loads import _return_load, process_building_demand_by_period
    from cairo.rates_tool.tariffs import get_default_tariff_structures

    bldg_ids = list(sample_filepaths.keys())[:3]

    gas = _return_load(
        load_type="gas",
        target_year=2025,
        building_stock_sample=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    # Load a gas tariff using PySAM format (same as the real run uses)
    gas_tariff_dir = Path(__file__).resolve().parent.parent / "rate_design/hp_rates/ri/config/tariffs/gas"
    gas_tariff_files = [p for p in gas_tariff_dir.glob("*.json") if p.stem != "null_gas_tariff"]
    if not gas_tariff_files:
        pytest.skip("No gas tariff files found")

    tariff_key = gas_tariff_files[0].stem
    tariff_base = get_default_tariff_structures([tariff_key], {tariff_key: gas_tariff_files[0]})
    tariff_map = pd.DataFrame({"bldg_id": bldg_ids, "tariff_key": tariff_key})

    dask.config.set(scheduler="synchronous")
    agg_gas, _ = process_building_demand_by_period(
        target_year=2025,
        load_col_key="total_fuel_gas",
        prototype_ids=bldg_ids,
        tariff_base=tariff_base,
        tariff_map=tariff_map,
        prepassed_load=gas,
        solar_pv_compensation=None,
    )

    # Monthly gas usage in aggregated_load should be in therms.
    # Winter month (month=1): expect 30-150 therms per building.
    jan_rows = agg_gas.reset_index()
    jan_rows = jan_rows[(jan_rows["month"] == 1) & (jan_rows["charge_type"] == "energy_charge")]
    jan_load = jan_rows["load_data"].median()

    assert jan_load > 10, (
        f"January gas load {jan_load:.2f} therms is suspiciously small -- "
        f"double-conversion likely (expected 30-150 therms)"
    )


def test_vectorized_gas_billing_matches_correct_bills(sample_filepaths):
    """Vectorized gas billing produces reasonable monthly bills.

    Verifies _vectorized_calculate_gas_bills produces annual bills in the
    expected range for RI residential buildings after the double-conversion fix.
    """
    import dask
    from cairo.rates_tool.tariffs import get_default_tariff_structures

    from utils.mid.patches import (
        _return_loads_combined,
        _vectorized_calculate_gas_bills,
        _vectorized_process_building_demand_by_period,
    )

    bldg_ids = list(sample_filepaths.keys())[:3]

    _, gas = _return_loads_combined(
        target_year=2025,
        building_ids=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    gas_tariff_dir = Path(__file__).resolve().parent.parent / "rate_design/hp_rates/ri/config/tariffs/gas"
    gas_tariff_files = [f for f in gas_tariff_dir.glob("*.json") if "null" not in f.name]
    if not gas_tariff_files:
        pytest.skip("No non-null gas tariff files found")

    tariff_file = gas_tariff_files[0]
    tariff_key = tariff_file.stem
    tariff_base_raw = {tariff_key: __import__("json").loads(tariff_file.read_text())}
    tariff_base = get_default_tariff_structures(tariff_base_raw, {tariff_key: tariff_file})
    tariff_map = pd.DataFrame({"bldg_id": bldg_ids, "tariff_key": tariff_key})

    dask.config.set(scheduler="synchronous")
    agg_gas, _ = _vectorized_process_building_demand_by_period(
        target_year=2025,
        load_col_key="total_fuel_gas",
        prototype_ids=bldg_ids,
        tariff_base=tariff_base,
        tariff_map=tariff_map,
        prepassed_load=gas,
        solar_pv_compensation=None,
    )

    new_bills = _vectorized_calculate_gas_bills(
        aggregated_gas_load=agg_gas,
        prototype_ids=bldg_ids,
        gas_tariff_base=tariff_base,
        gas_tariff_map=tariff_map,
    )

    assert set(new_bills.index) == set(bldg_ids)
    assert "Annual" in new_bills.columns
    annual_bills = new_bills["Annual"]
    # RI residential annual gas bill: ~$100-$3000
    assert (annual_bills > 50).all(), f"Bills too low: {annual_bills.to_dict()}"
    assert (annual_bills < 10000).all(), f"Bills too high: {annual_bills.to_dict()}"


def test_vectorized_billing_with_solar_matches_cairo(sample_filepaths):
    """Vectorized run_system_revenues with net_metering matches CAIRO's per-building loop."""
    from cairo.rates_tool import loads as _cairo_loads_orig
    from cairo.rates_tool.system_revenues import _determine_sell_rate
    from cairo.rates_tool.tariffs import get_default_tariff_structures

    from utils.mid.patches import (
        _orig_process_building_demand_by_period,
        _orig_run_system_revenues,
        _vectorized_run_system_revenues,
    )

    tariff_path = (
        Path(__file__).resolve().parent.parent / "rate_design/hp_rates/ri/config/tariffs/electric/rie_flat.json"
    )
    if not tariff_path.exists():
        pytest.skip("rie_flat.json not found")

    tariff_base = get_default_tariff_structures(["rie_flat"], {"rie_flat": tariff_path})
    bldg_ids = list(sample_filepaths.keys())
    tariff_map = pd.DataFrame({"bldg_id": bldg_ids, "tariff_key": "rie_flat"})

    raw = _cairo_loads_orig._return_load(
        load_type="electricity",
        target_year=2025,
        building_stock_sample=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    agg_load, agg_solar = _orig_process_building_demand_by_period(
        target_year=2025,
        load_col_key="total_fuel_electricity",
        prototype_ids=bldg_ids,
        tariff_base=tariff_base,
        tariff_map=tariff_map,
        prepassed_load=raw,
        solar_pv_compensation=None,
    )

    sell_rate = _determine_sell_rate(
        solar_pv_compensation="net_metering",
        export_import_ratio=1.0,
        year_run=2025,
        tariff_dict=tariff_base,
    )

    ref_bills = _orig_run_system_revenues(
        aggregated_load=agg_load,
        aggregated_solar=agg_solar,
        solar_compensation_df=sell_rate,
        solar_compensation_style="net_metering",
        prototype_ids=bldg_ids,
        tariff_config=tariff_base,
        tariff_strategy=tariff_map,
    )
    new_bills = _vectorized_run_system_revenues(
        aggregated_load=agg_load,
        aggregated_solar=agg_solar,
        solar_compensation_df=sell_rate,
        solar_compensation_style="net_metering",
        prototype_ids=bldg_ids,
        tariff_config=tariff_base,
        tariff_strategy=tariff_map,
    )

    pd.testing.assert_frame_equal(
        ref_bills.sort_index(),
        new_bills.sort_index(),
        check_exact=False,
        rtol=1e-4,
    )


def test_vectorized_billing_style_none_with_sell_rate(sample_filepaths):
    """When solar_compensation_style=None but sell_rate is populated, bills match CAIRO.

    This is the pattern used by run_scenario.py: it passes solar_pv_compensation=None
    to simulate(), but a populated sell_rate dict still flows through. CAIRO's
    calculate_compensation returns an empty DataFrame when style is None, so the
    sell_rate is effectively unused. The patch must not fall back in this case.
    """
    from cairo.rates_tool import loads as _cairo_loads_orig
    from cairo.rates_tool.system_revenues import _determine_sell_rate
    from cairo.rates_tool.tariffs import get_default_tariff_structures

    from utils.mid.patches import (
        _orig_process_building_demand_by_period,
        _orig_run_system_revenues,
        _vectorized_run_system_revenues,
    )

    tariff_path = (
        Path(__file__).resolve().parent.parent / "rate_design/hp_rates/ri/config/tariffs/electric/rie_flat.json"
    )
    if not tariff_path.exists():
        pytest.skip("rie_flat.json not found")

    tariff_base = get_default_tariff_structures(["rie_flat"], {"rie_flat": tariff_path})
    bldg_ids = list(sample_filepaths.keys())
    tariff_map = pd.DataFrame({"bldg_id": bldg_ids, "tariff_key": "rie_flat"})

    raw = _cairo_loads_orig._return_load(
        load_type="electricity",
        target_year=2025,
        building_stock_sample=bldg_ids,
        load_filepath_key=sample_filepaths,
        force_tz="EST",
    )

    agg_load, agg_solar = _orig_process_building_demand_by_period(
        target_year=2025,
        load_col_key="total_fuel_electricity",
        prototype_ids=bldg_ids,
        tariff_base=tariff_base,
        tariff_map=tariff_map,
        prepassed_load=raw,
        solar_pv_compensation=None,
    )

    sell_rate = _determine_sell_rate(
        solar_pv_compensation="net_metering",
        export_import_ratio=1.0,
        year_run=2025,
        tariff_dict=tariff_base,
    )

    ref_bills = _orig_run_system_revenues(
        aggregated_load=agg_load,
        aggregated_solar=agg_solar,
        solar_compensation_df=sell_rate,
        solar_compensation_style=None,
        prototype_ids=bldg_ids,
        tariff_config=tariff_base,
        tariff_strategy=tariff_map,
    )
    new_bills = _vectorized_run_system_revenues(
        aggregated_load=agg_load,
        aggregated_solar=agg_solar,
        solar_compensation_df=sell_rate,
        solar_compensation_style=None,
        prototype_ids=bldg_ids,
        tariff_config=tariff_base,
        tariff_strategy=tariff_map,
    )

    pd.testing.assert_frame_equal(
        ref_bills.sort_index(),
        new_bills.sort_index(),
        check_exact=False,
        rtol=1e-4,
    )


def test_monthly_min_charge_matches_cairo_floor_rule():
    """CAIRO floors monthly bills whenever the tariff has ur_monthly_min_charge, even at 0.0.

    A 0.0 floor matters under net metering, where solar credits can push a month
    below zero. Runs without ResStock data, unlike the equivalence tests above.
    """
    from utils.mid.patches import _monthly_min_charge

    assert _monthly_min_charge({"ur_monthly_min_charge": 0.0}) == 0.0
    assert _monthly_min_charge({"ur_monthly_min_charge": 12.5}) == 12.5
    assert _monthly_min_charge({}) is None
    assert _monthly_min_charge({"ur_monthly_min_charge": -1e39}) is None


# ---------------------------------------------------------------------------
# billing_kwh_8760 timestamp time zone (RDP-290)
# ---------------------------------------------------------------------------


def _synthetic_elec_load(bldg_ids: list[int], tz: str | None = "EST") -> pd.DataFrame:
    """Build a ``[bldg_id, time]`` load frame shaped like CAIRO's (EST index by default)."""
    times = pd.date_range("2025-01-01", periods=8760, freq="h", tz=tz)
    mi = pd.MultiIndex.from_product([bldg_ids, times], names=["bldg_id", "time"])
    load = np.random.default_rng(0).uniform(0.5, 3.0, len(mi))
    return pd.DataFrame({"load_data": load, "electricity_net": load - 1.0}, index=mi)


def test_billing_kwh_8760_timestamp_is_tz_aware_est(tmp_path):
    """The written 8760 keeps the CAIRO index's zone; instants match the old naive UTC."""
    import polars as pl
    import pyarrow as pa
    import pyarrow.parquet as pq

    from utils.mid.patches import prepare_billing_kwh, write_billing_kwh

    bldg_ids = [101, 202, 303]
    elec_load = _synthetic_elec_load(bldg_ids)
    write_billing_kwh(tmp_path, prepare_billing_kwh(elec_load, target_year=2025))
    path = tmp_path / "billing_kwh_8760.parquet"

    assert pq.read_schema(path).field("timestamp").type == pa.timestamp("us", tz="EST")

    df = pl.read_parquet(path)
    assert df.schema["timestamp"] == pl.Datetime("us", "EST")
    assert df.group_by("bldg_id").len()["len"].to_list() == [8760] * len(bldg_ids)

    # Old files stored ``time_idx.values``: naive datetime64 in UTC. The new
    # column's UTC instants must equal those values exactly.
    old_naive_utc = pl.Series(np.tile(elec_load.index.get_level_values("time")[:8760].values, len(bldg_ids))).cast(
        pl.Datetime("us")
    )
    new_utc_naive = df["timestamp"].dt.convert_time_zone("UTC").dt.replace_time_zone(None)
    assert new_utc_naive.equals(old_naive_utc)


def test_billing_kwh_8760_month_is_local_standard(tmp_path):
    """2025-01-31 23:00 EST is January; its old naive UTC value (Feb 1 04:00) read as February."""
    from datetime import datetime

    import polars as pl

    from utils.mid.patches import prepare_billing_kwh, write_billing_kwh

    write_billing_kwh(tmp_path, prepare_billing_kwh(_synthetic_elec_load([101])))
    df = pl.read_parquet(tmp_path / "billing_kwh_8760.parquet")

    row = df.filter(pl.col("timestamp").dt.replace_time_zone(None) == datetime(2025, 1, 31, 23))
    assert row.height == 1
    assert row["timestamp"].dt.month().item() == 1
    old_naive = row["timestamp"].dt.convert_time_zone("UTC").dt.replace_time_zone(None)
    assert old_naive.item() == datetime(2025, 2, 1, 4)
    assert old_naive.dt.month().item() == 2

    # Grouping by local month: January holds all 31 * 24 of its hours.
    assert df.filter(pl.col("timestamp").dt.month() == 1).height == 31 * 24


def test_billing_kwh_8760_naive_index_stays_naive():
    """A naive CAIRO index (force_tz=None) still writes a naive column."""
    import pyarrow as pa

    from utils.mid.patches import prepare_billing_kwh

    tables = prepare_billing_kwh(_synthetic_elec_load([101], tz=None))
    assert tables.hourly.schema.field("timestamp").type == pa.timestamp("us")
