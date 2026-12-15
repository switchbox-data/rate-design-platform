"""Tests for the monthly kWh rollup and overwrite guard of the Prefect master builders (RDP-290)."""

from __future__ import annotations

import datetime
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from utils.loads import with_standard_month
from utils.post import build_master_bat_prefect, build_master_bills_prefect
from utils.post.build_master_bills_prefect import _billing_kwh_monthly_from_8760
from utils.post.master_output import (
    MASTER_TABLE_METADATA,
    TIMESTAMP_CONVENTION,
    TIMESTAMP_CONVENTION_KEY,
    check_outputs_absent,
    output_exists,
    write_hive_partitioned,
    write_parquet_dir,
)
from utils.post.pipeline_runs import RunPair
from utils.utility_codes import standard_tz

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def _est_year_naive_utc(n_bldgs: int = 2) -> pl.DataFrame:
    """CAIRO's 8760 EST index, stored as naive UTC like pre-RDP-290 billing_kwh_8760 files.

    kWh varies by hour and month so a 5-hour month shift changes monthly totals.
    """
    est_index = pd.date_range("2025-01-01", periods=8760, freq="h", tz="EST")
    naive_utc = est_index.tz_convert("UTC").tz_localize(None)
    frames = []
    for bldg_id in range(1, n_bldgs + 1):
        kwh = [
            float(bldg_id) * (1.0 + ts.month) * (1.0 + (ts.hour % 24) / 10.0)
            for ts in est_index  # month/hour as CAIRO sees them (EST)
        ]
        frames.append(
            pl.DataFrame(
                {
                    "bldg_id": [bldg_id] * 8760,
                    "timestamp": pl.Series(naive_utc).cast(pl.Datetime("us")),
                    "grid_cons_kwh": kwh,
                }
            )
        )
    return pl.concat(frames)


def _to_aware_est(df: pl.DataFrame) -> pl.DataFrame:
    """The post-PR-5 layout: the same instants, tz-aware in standard time."""
    return df.with_columns(pl.col("timestamp").dt.replace_time_zone("UTC").dt.convert_time_zone("EST"))


def _write_run(tmp_path: Path, name: str, df: pl.DataFrame) -> str:
    run_dir = tmp_path / name
    run_dir.mkdir()
    df.write_parquet(run_dir / "billing_kwh_8760.parquet")
    return str(run_dir)


# ---------------------------------------------------------------------------
# Standard-time month
# ---------------------------------------------------------------------------


def test_standard_tz_for_eastern_utility_is_est() -> None:
    assert standard_tz("ct_eversource", "CT") == "EST"


@pytest.mark.parametrize("tz_aware", [False, True])
def test_month_end_hour_lands_in_its_est_month(tz_aware: bool) -> None:
    """2025-01-31 23:00 EST (naive UTC 2025-02-01 04:00) is January."""
    lf = pl.LazyFrame({"timestamp": [datetime.datetime(2025, 2, 1, 4), datetime.datetime(2025, 2, 1, 5)]})
    if tz_aware:
        lf = lf.with_columns(pl.col("timestamp").dt.replace_time_zone("UTC").dt.convert_time_zone("EST"))
    months = with_standard_month(lf, "EST").collect()["month"].to_list()
    assert months == [1, 2]


def test_with_standard_month_rejects_non_datetime() -> None:
    with pytest.raises(TypeError, match="Datetime"):
        with_standard_month(pl.LazyFrame({"timestamp": ["2025-01-01"]}), "EST")


def test_naive_utc_and_aware_est_give_identical_monthly_kwh(tmp_path: Path) -> None:
    naive = _est_year_naive_utc()
    out_naive = _billing_kwh_monthly_from_8760(_write_run(tmp_path, "naive", naive), "EST")
    out_aware = _billing_kwh_monthly_from_8760(_write_run(tmp_path, "aware", _to_aware_est(naive)), "EST")
    assert out_naive is not None and out_aware is not None
    # Float sums may differ in the last bit with group_by order, hence the tolerance.
    assert_frame_equal(out_naive, out_aware, check_row_order=False, rel_tol=1e-12)
    assert out_naive.height == 2 * 13


def test_month_edge_value_rolls_into_january(tmp_path: Path) -> None:
    df = pl.DataFrame(
        {
            "bldg_id": [1, 1],
            "timestamp": [datetime.datetime(2025, 2, 1, 4), datetime.datetime(2025, 2, 1, 5)],
            "grid_cons_kwh": [7.0, 3.0],
        }
    )
    out = _billing_kwh_monthly_from_8760(_write_run(tmp_path, "run", df), "EST")
    assert out is not None
    by_month = dict(zip(out["month"].to_list(), out["elec_grid_kwh"].to_list(), strict=True))
    assert by_month == {"Jan": 7.0, "Feb": 3.0, "Annual": 10.0}


def test_missing_file_returns_none(tmp_path: Path) -> None:
    assert _billing_kwh_monthly_from_8760(str(tmp_path), "EST") is None


def test_flat_rate_monthly_bill_over_kwh_equals_rate(tmp_path: Path) -> None:
    """Regression: on a flat volumetric rate, delivery bill / elec_grid_kwh is the rate in every month.

    Bills are computed the way CAIRO does: on the EST index, grouped by EST month.
    Before the fix, the rollup used UTC months and the ratio drifted month to month.
    """
    rate = 0.16335
    naive = _est_year_naive_utc()
    est_index = pd.date_range("2025-01-01", periods=8760, freq="h", tz="EST")

    bill_rows = []
    for bldg_id, part in naive.group_by("bldg_id"):
        kwh = pd.Series(part.sort("timestamp")["grid_cons_kwh"].to_numpy(), index=est_index)
        monthly = kwh.groupby([ts.month for ts in est_index]).sum() * rate
        for month_int, bill in monthly.items():
            bill_rows.append({"bldg_id": bldg_id[0], "month": MONTHS[int(month_int) - 1], "elec_delivery_bill": bill})
    bills = pl.DataFrame(bill_rows)

    kwh_monthly = _billing_kwh_monthly_from_8760(_write_run(tmp_path, "run", naive), "EST")
    assert kwh_monthly is not None
    joined = bills.join(kwh_monthly, on=["bldg_id", "month"], how="inner")
    assert joined.height == 2 * 12
    ratio = (joined["elec_delivery_bill"] / joined["elec_grid_kwh"]).to_list()
    assert ratio == pytest.approx([rate] * len(ratio), rel=1e-12)

    # The old UTC-month rollup would not match (guards that the fixture is sensitive).
    utc_monthly = (
        naive.with_columns(pl.col("timestamp").dt.month().alias("m"))
        .group_by("bldg_id", "m")
        .agg(pl.col("grid_cons_kwh").sum())
        .with_columns(pl.col("m").map_elements(lambda m: MONTHS[m - 1], return_dtype=pl.String).alias("month"))
    )
    old = bills.join(utc_monthly, on=["bldg_id", "month"])
    old_ratio = (old["elec_delivery_bill"] / old["grid_cons_kwh"]).to_list()
    assert max(abs(r - rate) for r in old_ratio) > 1e-4


# ---------------------------------------------------------------------------
# Overwrite guard and metadata stamp
# ---------------------------------------------------------------------------


def test_output_exists(tmp_path: Path) -> None:
    missing = tmp_path / "missing"
    empty = tmp_path / "empty"
    empty.mkdir()
    full = tmp_path / "full"
    full.mkdir()
    (full / "data.parquet").write_bytes(b"x")
    assert not output_exists(str(missing) + "/")
    assert not output_exists(str(empty) + "/")
    assert output_exists(str(full) + "/")


def test_guard_raises_on_existing_target_without_force(tmp_path: Path) -> None:
    existing = tmp_path / "seg" / "comb_bills_year_target"
    existing.mkdir(parents=True)
    (existing / "data.parquet").write_bytes(b"x")
    new = tmp_path / "seg2" / "comb_bills_year_target"
    with pytest.raises(FileExistsError, match="--force"):
        check_outputs_absent([f"{new}/", f"{existing}/"], force=False)


def test_guard_proceeds_with_force(tmp_path: Path) -> None:
    existing = tmp_path / "seg" / "comb_bills_year_target"
    existing.mkdir(parents=True)
    (existing / "data.parquet").write_bytes(b"x")
    check_outputs_absent([f"{existing}/"], force=True)


def test_guard_proceeds_for_new_target(tmp_path: Path) -> None:
    check_outputs_absent([f"{tmp_path / 'new_batch' / 'seg' / 'comb_bills_year_target'}/"], force=False)


def test_bat_target_not_blocked_by_bills_in_same_segment(tmp_path: Path) -> None:
    """build-all-master-prefect writes bills then BAT into the same segment dir; BAT must still run."""
    bills = tmp_path / "all_utilities" / "b" / "seg" / "comb_bills_year_target"
    bills.mkdir(parents=True)
    (bills / "data.parquet").write_bytes(b"x")
    bat_targets = build_master_bat_prefect._output_targets(
        str(tmp_path), "ct", "b", ["seg"], ["ct_eversource"], {"ct_eversource": {"seg": _run_pair()}}
    )
    check_outputs_absent(bat_targets, force=False)


def _run_pair() -> RunPair:
    return RunPair(
        scenario="s",
        stage="calibrated",
        upgrade="00",
        dir_delivery="d",
        dir_supply="s",
    )


@pytest.mark.parametrize(
    ("module", "table"),
    [
        (build_master_bills_prefect, "comb_bills_year_target"),
        (build_master_bat_prefect, "cross_subsidization_BAT_values"),
    ],
)
def test_output_targets_cover_per_utility_and_all_utilities(module, table: str) -> None:
    run_pairs = {"u1": {"a": _run_pair(), "b": _run_pair()}, "u2": {"a": _run_pair()}}
    targets = module._output_targets("s3://x/hp_rates", "ct", "ct_b", ["a", "b"], ["u1", "u2"], run_pairs)
    assert targets == [
        f"s3://x/hp_rates/ct/u1/ct_b/a/{table}/",
        f"s3://x/hp_rates/ct/u2/ct_b/a/{table}/",
        f"s3://x/hp_rates/ct/all_utilities/ct_b/a/{table}/",
        f"s3://x/hp_rates/ct/u1/ct_b/b/{table}/",
        f"s3://x/hp_rates/ct/all_utilities/ct_b/b/{table}/",
    ]


def test_written_parquet_carries_convention_metadata(tmp_path: Path) -> None:
    df = pl.DataFrame({"bldg_id": [1, 2], "sb.electric_utility": ["u1", "u2"], "x": [1.0, 2.0]})
    write_parquet_dir(df, str(tmp_path / "per_util"))
    write_hive_partitioned(df, str(tmp_path / "all"), "sb.electric_utility")

    files = [tmp_path / "per_util" / "data.parquet", *sorted((tmp_path / "all").glob("*/data.parquet"))]
    assert len(files) == 3
    for f in files:
        meta = pl.read_parquet_metadata(f)
        assert meta[TIMESTAMP_CONVENTION_KEY] == TIMESTAMP_CONVENTION
    assert MASTER_TABLE_METADATA == {TIMESTAMP_CONVENTION_KEY: TIMESTAMP_CONVENTION}
