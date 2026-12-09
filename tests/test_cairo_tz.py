"""Tests for tz-tolerant MC loaders and the loads/MC time-index preflight in utils.cairo."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from utils.cairo import (
    _align_mc_to_index,
    _ensure_tz,
    _load_cambium_marginal_costs,
    _load_supply_mc_column,
    add_bulk_tx_and_dist_and_sub_tx_marginal_cost,
    assert_aligned_time_index,
    load_bulk_tx_marginal_costs,
    load_dist_and_sub_tx_marginal_costs,
)

# Naive wall-clock hours of 2025 (EST, no DST) and the same instants in other zones.
NAIVE_2025 = pd.date_range("2025-01-01", periods=8760, freq="h")
EST_2025 = NAIVE_2025.tz_localize("EST")
UTC_2025 = EST_2025.tz_convert("UTC")


def _write_parquet(path: Path, timestamps: pd.DatetimeIndex, **cols: np.ndarray) -> Path:
    pd.DataFrame({"timestamp": timestamps, **cols}).to_parquet(path, index=False)
    return path


def _values() -> np.ndarray:
    return np.arange(8760, dtype=float)


# ---------------------------------------------------------------------------
# _ensure_tz
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("index", [NAIVE_2025, EST_2025, UTC_2025])
def test_ensure_tz_naive_and_aware_yield_same_index(index: pd.DatetimeIndex) -> None:
    out = _ensure_tz(index, "EST")
    assert str(out.tz) == "EST"
    assert out.equals(EST_2025)


def test_ensure_tz_naive_matches_plain_localize() -> None:
    """Naive input must be exactly what the old hard-coded tz_localize('EST') produced."""
    pd.testing.assert_index_equal(_ensure_tz(NAIVE_2025, "EST"), NAIVE_2025.tz_localize("EST"))


# ---------------------------------------------------------------------------
# Loaders: naive and tz-aware files give identical output
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("timestamps", [NAIVE_2025, EST_2025, UTC_2025], ids=["naive", "est", "utc"])
def test_delivery_loaders_accept_naive_or_aware(tmp_path: Path, timestamps: pd.DatetimeIndex) -> None:
    dist_path = _write_parquet(tmp_path / "dist.parquet", timestamps, mc_total_per_kwh=_values())
    btx_path = _write_parquet(tmp_path / "btx.parquet", timestamps, bulk_tx_cost_enduse=_values())
    for series in (
        load_dist_and_sub_tx_marginal_costs(dist_path, tz="EST"),
        load_bulk_tx_marginal_costs(btx_path, tz="EST"),
    ):
        assert str(pd.DatetimeIndex(series.index).tz) == "EST"
        assert series.index.equals(EST_2025)
        np.testing.assert_array_equal(series.to_numpy(), _values())


@pytest.mark.parametrize("timestamps", [NAIVE_2025, EST_2025, UTC_2025], ids=["naive", "est", "utc"])
@pytest.mark.parametrize("target_year", [2025, 2026])
def test_supply_mc_column_accepts_naive_or_aware(
    tmp_path: Path, timestamps: pd.DatetimeIndex, target_year: int
) -> None:
    path = _write_parquet(tmp_path / "energy.parquet", timestamps, energy_cost_enduse=_values())
    naive_path = _write_parquet(tmp_path / "naive.parquet", NAIVE_2025, energy_cost_enduse=_values())
    label = "Marginal Energy Costs ($/kWh)"
    df = _load_supply_mc_column(path, "energy_cost_enduse", label, target_year, tz="EST")
    ref = _load_supply_mc_column(naive_path, "energy_cost_enduse", label, target_year, tz="EST")
    assert str(pd.DatetimeIndex(df.index).tz) == "EST"
    pd.testing.assert_frame_equal(df, ref, check_index_type=False)


@pytest.mark.parametrize("timestamps", [NAIVE_2025, EST_2025, UTC_2025], ids=["naive", "est", "utc"])
def test_cambium_parquet_accepts_naive_or_aware(tmp_path: Path, timestamps: pd.DatetimeIndex) -> None:
    cols = {"energy_cost_enduse": _values(), "capacity_cost_enduse": _values() * 2}
    path = _write_parquet(tmp_path / "cambium.parquet", timestamps, **cols)
    naive_path = _write_parquet(tmp_path / "cambium_naive.parquet", NAIVE_2025, **cols)
    df = _load_cambium_marginal_costs(path, 2025, tz="EST")
    ref = _load_cambium_marginal_costs(naive_path, 2025, tz="EST")
    assert str(pd.DatetimeIndex(df.index).tz) == "EST"
    pd.testing.assert_frame_equal(df, ref, check_index_type=False)


# ---------------------------------------------------------------------------
# assert_aligned_time_index
# ---------------------------------------------------------------------------


def _loads_index(times: pd.DatetimeIndex, bldg_ids: tuple[int, ...] = (1, 2)) -> pd.MultiIndex:
    """[bldg_id, time] MultiIndex built from codes, like utils.mid.patches._return_loads_combined."""
    n = len(times)
    return pd.MultiIndex(
        levels=[pd.Index(list(bldg_ids), name="bldg_id"), times],
        codes=[np.repeat(np.arange(len(bldg_ids)), n), np.tile(np.arange(n), len(bldg_ids))],
        names=["bldg_id", "time"],
    )


def _mc_frames(index: pd.DatetimeIndex) -> dict[str, pd.DataFrame | pd.Series]:
    supply = pd.DataFrame(
        {"Marginal Energy Costs ($/kWh)": 0.0, "Marginal Capacity Costs ($/kWh)": 0.0},
        index=index,
    )
    delivery = pd.Series(np.arange(len(index), dtype=float), index=index, name="Marginal Distribution Costs ($/kWh)")
    return {"bulk_marginal_costs": supply, "dist_and_sub_tx_marginal_costs": delivery}


def test_preflight_passes_for_current_style_inputs() -> None:
    """Loads and MCs both localized to 'EST', zero supply MCs: the case every run has today."""
    assert_aligned_time_index(_loads_index(EST_2025), _mc_frames(EST_2025))


def test_preflight_accepts_plain_datetime_index_for_loads() -> None:
    assert_aligned_time_index(EST_2025, _mc_frames(EST_2025))


def test_preflight_raises_on_tz_mismatch_even_for_same_offset() -> None:
    """'EST' and 'Etc/GMT+5' are both UTC-5 but are different zones: refuse to mix them."""
    with pytest.raises(ValueError, match="time zone"):
        assert_aligned_time_index(_loads_index(EST_2025), _mc_frames(EST_2025.tz_convert("Etc/GMT+5")))


def test_preflight_raises_on_naive_mc() -> None:
    with pytest.raises(ValueError, match="time zone"):
        assert_aligned_time_index(_loads_index(EST_2025), _mc_frames(NAIVE_2025))


def test_preflight_raises_on_naive_loads() -> None:
    with pytest.raises(ValueError, match="tz-naive"):
        assert_aligned_time_index(_loads_index(NAIVE_2025), _mc_frames(EST_2025))


def test_preflight_raises_on_wrong_length() -> None:
    with pytest.raises(ValueError, match="8759 rows"):
        assert_aligned_time_index(_loads_index(EST_2025), _mc_frames(EST_2025[:-1]))


def test_preflight_raises_on_wrong_loads_length() -> None:
    with pytest.raises(ValueError, match="Loads have 8759"):
        assert_aligned_time_index(_loads_index(EST_2025[:-1]), _mc_frames(EST_2025[:-1]))


def test_preflight_raises_on_misaligned_timestamps() -> None:
    shifted = EST_2025 + pd.Timedelta(hours=1)
    with pytest.raises(ValueError, match="timestamps differ"):
        assert_aligned_time_index(_loads_index(EST_2025), _mc_frames(shifted))


def test_preflight_raises_on_wrong_year() -> None:
    other_year = pd.date_range("2026-01-01", periods=8760, freq="h", tz="EST")
    with pytest.raises(ValueError, match="timestamps differ"):
        assert_aligned_time_index(_loads_index(EST_2025), _mc_frames(other_year))


# ---------------------------------------------------------------------------
# _align_mc_to_index: positional relabel only for a pure change of year
# ---------------------------------------------------------------------------

# The same instants as an EST calendar year, but covering the UTC calendar year.
UTC_CALENDAR_2025 = pd.date_range("2025-01-01", periods=8760, freq="h", tz="UTC")


def test_align_relabels_pure_year_change_by_position() -> None:
    """An EST 2018 file relabeled onto the 2025 run keeps each value at the same calendar hour."""
    est_2018 = pd.date_range("2018-01-01", periods=8760, freq="h", tz="EST")
    mc = pd.Series(_values(), index=est_2018, name="mc")
    aligned = _align_mc_to_index(mc, EST_2025, "test")
    assert aligned.index.equals(EST_2025)
    np.testing.assert_array_equal(aligned.to_numpy(), _values())
    assert aligned.name == "mc"


def test_align_raises_on_utc_calendar_year_instead_of_shifting() -> None:
    """A UTC calendar-year file read for an EST run starts 5 h early: raise, never relabel."""
    mc = pd.Series(_values(), index=UTC_CALENDAR_2025.tz_convert("EST"), name="mc")
    with pytest.raises(ValueError, match="cannot be aligned"):
        _align_mc_to_index(mc, EST_2025, "test")


def test_combined_delivery_raises_on_utc_calendar_year_file(tmp_path: Path) -> None:
    dist_path = _write_parquet(tmp_path / "dist.parquet", UTC_CALENDAR_2025, mc_total_per_kwh=_values())
    with pytest.raises(ValueError, match="cannot be aligned"):
        add_bulk_tx_and_dist_and_sub_tx_marginal_cost(dist_path, None, EST_2025)


def test_combined_delivery_requires_tz_aware_target(tmp_path: Path) -> None:
    dist_path = _write_parquet(tmp_path / "dist.parquet", EST_2025, mc_total_per_kwh=_values())
    with pytest.raises(ValueError, match="tz-aware"):
        add_bulk_tx_and_dist_and_sub_tx_marginal_cost(dist_path, None, NAIVE_2025)


def test_supply_mc_column_raises_on_utc_calendar_year_file(tmp_path: Path) -> None:
    path = _write_parquet(tmp_path / "energy.parquet", UTC_CALENDAR_2025, energy_cost_enduse=_values())
    with pytest.raises(ValueError, match="spans calendar years"):
        _load_supply_mc_column(path, "energy_cost_enduse", "label", 2025, tz="EST")


# ---------------------------------------------------------------------------
# Zone comes from the utility, not a hard-coded EST
# ---------------------------------------------------------------------------

CST_2025 = pd.date_range("2025-01-01", periods=8760, freq="h", tz="Etc/GMT+6")


def test_loaders_read_zone_aware_file_in_a_central_run(tmp_path: Path) -> None:
    dist_path = _write_parquet(tmp_path / "dist.parquet", CST_2025, mc_total_per_kwh=_values())
    btx_path = _write_parquet(tmp_path / "btx.parquet", CST_2025, bulk_tx_cost_enduse=_values())
    energy_path = _write_parquet(tmp_path / "energy.parquet", CST_2025, energy_cost_enduse=_values())
    for series in (
        load_dist_and_sub_tx_marginal_costs(dist_path, tz="Etc/GMT+6"),
        load_bulk_tx_marginal_costs(btx_path, tz="Etc/GMT+6"),
    ):
        assert series.index.equals(CST_2025)
    supply = _load_supply_mc_column(energy_path, "energy_cost_enduse", "label", 2025, tz="Etc/GMT+6")
    assert supply.index.equals(CST_2025)


def test_loaders_refuse_naive_file_outside_est(tmp_path: Path) -> None:
    """Naive MC files are legacy Eastern files; reading one for a Central run would mislabel hours."""
    dist_path = _write_parquet(tmp_path / "dist.parquet", NAIVE_2025, mc_total_per_kwh=_values())
    btx_path = _write_parquet(tmp_path / "btx.parquet", NAIVE_2025, bulk_tx_cost_enduse=_values())
    energy_path = _write_parquet(tmp_path / "energy.parquet", NAIVE_2025, energy_cost_enduse=_values())
    with pytest.raises(ValueError, match="naive"):
        load_dist_and_sub_tx_marginal_costs(dist_path, tz="Etc/GMT+6")
    with pytest.raises(ValueError, match="naive"):
        load_bulk_tx_marginal_costs(btx_path, tz="Etc/GMT+6")
    with pytest.raises(ValueError, match="naive"):
        _load_supply_mc_column(energy_path, "energy_cost_enduse", "label", 2025, tz="Etc/GMT+6")


def test_cambium_refuses_non_est_run(tmp_path: Path) -> None:
    cols = {"energy_cost_enduse": _values(), "capacity_cost_enduse": _values()}
    path = _write_parquet(tmp_path / "cambium.parquet", NAIVE_2025, **cols)
    with pytest.raises(ValueError, match="timestamp_local"):
        _load_cambium_marginal_costs(path, 2025, tz="Etc/GMT+6")


# ---------------------------------------------------------------------------
# No silent NaN: different lengths and nulls raise
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "timestamps",
    [
        pd.date_range("2024-01-01", periods=8784, freq="h"),  # leap year
        NAIVE_2025.delete(1633),  # one hour missing, like a prevailing-time file
    ],
    ids=["leap_year", "missing_hour"],
)
def test_combined_delivery_without_bulk_tx_raises_on_length_mismatch(
    tmp_path: Path, timestamps: pd.DatetimeIndex
) -> None:
    """Without a bulk Tx path, a file of the wrong length must raise, not come back as NaN."""
    dist_path = _write_parquet(tmp_path / "dist.parquet", timestamps, mc_total_per_kwh=np.ones(len(timestamps)))
    with pytest.raises(ValueError, match="rows but the run has 8760 hours"):
        add_bulk_tx_and_dist_and_sub_tx_marginal_cost(dist_path, None, EST_2025)


def test_align_raises_on_length_mismatch() -> None:
    mc = pd.Series(np.ones(8759), index=EST_2025[:-1], name="mc")
    with pytest.raises(ValueError, match="rows but the run has 8760 hours"):
        _align_mc_to_index(mc, EST_2025, "test")


def test_combined_delivery_without_bulk_tx_raises_on_null_values(tmp_path: Path) -> None:
    values = _values()
    values[10] = np.nan
    dist_path = _write_parquet(tmp_path / "dist.parquet", EST_2025, mc_total_per_kwh=values)
    with pytest.raises(ValueError, match="null"):
        add_bulk_tx_and_dist_and_sub_tx_marginal_cost(dist_path, None, EST_2025)


@pytest.mark.parametrize("frame_kind", ["series", "frame"])
def test_preflight_raises_on_null_mc_values(frame_kind: str) -> None:
    frames = _mc_frames(EST_2025)
    if frame_kind == "series":
        frames["dist_and_sub_tx_marginal_costs"].iloc[5] = np.nan
    else:
        frames["bulk_marginal_costs"].iloc[5, 0] = np.nan
    with pytest.raises(ValueError, match="null values"):
        assert_aligned_time_index(_loads_index(EST_2025), frames)


# ---------------------------------------------------------------------------
# Year relabel when the source year starts on the target year's weekday
# ---------------------------------------------------------------------------


def test_supply_mc_column_relabels_year_with_same_starting_weekday(tmp_path: Path) -> None:
    """2014 and 2025 both start on a Wednesday: CAIRO's timeshift leaves the year as 2014."""
    naive_2014 = pd.date_range("2014-01-01", periods=8760, freq="h")
    path = _write_parquet(tmp_path / "energy.parquet", naive_2014, energy_cost_enduse=_values())
    df = _load_supply_mc_column(path, "energy_cost_enduse", "label", 2025, tz="EST")
    assert pd.DatetimeIndex(df.index).equals(EST_2025)
    np.testing.assert_array_equal(df["label"].to_numpy(), _values() / 1000)


def test_cambium_relabels_year_when_reference_year_shares_weekday(tmp_path: Path) -> None:
    """2062 maps to Cambium's nearest reference year 2051; both start on a Sunday."""
    cols = {"energy_cost_enduse": _values(), "capacity_cost_enduse": _values()}
    path = _write_parquet(tmp_path / "cambium.parquet", NAIVE_2025, **cols)
    df = _load_cambium_marginal_costs(path, 2062, tz="EST")
    expected = pd.date_range("2062-01-01", periods=8760, freq="h", tz="EST")
    assert pd.DatetimeIndex(df.index).equals(expected)


# ---------------------------------------------------------------------------
# Fair-default supply MC seasonal ratio goes through the checked loader
# ---------------------------------------------------------------------------


def _supply_files(tmp_path: Path, timestamps: pd.DatetimeIndex) -> tuple[Path, Path]:
    month = np.array([ts.month for ts in EST_2025])  # same hours in every case; months in local standard time
    energy = np.where(np.isin(month, [1, 2, 12]), 60.0, 30.0)  # $/MWh, winter twice summer
    energy_path = _write_parquet(tmp_path / "energy.parquet", timestamps, energy_cost_enduse=energy)
    capacity_path = _write_parquet(tmp_path / "capacity.parquet", timestamps, capacity_cost_enduse=np.zeros(8760))
    return energy_path, capacity_path


def test_fair_default_supply_ratio_reads_files_in_run_zone(tmp_path: Path) -> None:
    from utils.mid.prepare_fair_default_tariffs import _compute_supply_mc_seasonal_ratio

    load = pd.Series(np.ones(8760), index=EST_2025, name="load")
    for timestamps in (NAIVE_2025, EST_2025.tz_convert("UTC")):
        energy_path, capacity_path = _supply_files(tmp_path, timestamps)
        ratio = _compute_supply_mc_seasonal_ratio(
            str(energy_path), str(capacity_path), [1, 2, 12], load, tz="EST", target_year=2025
        )
        assert ratio == pytest.approx(2.0)


def test_fair_default_supply_ratio_raises_on_utc_calendar_year(tmp_path: Path) -> None:
    from utils.mid.prepare_fair_default_tariffs import _compute_supply_mc_seasonal_ratio

    load = pd.Series(np.ones(8760), index=EST_2025, name="load")
    energy_path, capacity_path = _supply_files(tmp_path, UTC_CALENDAR_2025)
    with pytest.raises(ValueError, match="spans calendar years"):
        _compute_supply_mc_seasonal_ratio(
            str(energy_path), str(capacity_path), [1, 2, 12], load, tz="EST", target_year=2025
        )


def test_supply_loader_raises_when_files_cover_different_hours(tmp_path: Path) -> None:
    """A missing energy hour must not become NaN (a run) or a zero cost (fair-default sums)."""
    from utils.cairo import _load_supply_marginal_costs

    energy = _values()
    energy[100] = np.nan
    energy_path = _write_parquet(tmp_path / "energy.parquet", NAIVE_2025, energy_cost_enduse=energy)
    capacity_path = _write_parquet(tmp_path / "capacity.parquet", NAIVE_2025, capacity_cost_enduse=_values())
    with pytest.raises(ValueError, match="do not cover the same hours"):
        _load_supply_marginal_costs(energy_path, capacity_path, 2025, tz="EST")
