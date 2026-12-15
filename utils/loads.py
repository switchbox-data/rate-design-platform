"""ResStock load scanning with hive partitions and optional building ID filter.

Use the base S3 path and partition columns (state, upgrade) so the engine
discovers and prunes partitions instead of globbing. Optionally filter to
specific building IDs for alignment with CAIRO sample runs.
"""

from __future__ import annotations

import pandas as pd
import polars as pl

# ResStock column names that match CAIRO's ``total_fuel_electricity`` load key.
# CAIRO reads (total, pv), makes PV positive, and bills on
# ``grid_cons = max(total - abs(pv), 0)``.
# We replicate that formula so platform kWh (seasonal-rate derivation, TOU
# derivation, validation) agree with the kWh CAIRO bills against.
# Do NOT use ``out.electricity.net``; it diverges from ``total`` even for
# non-solar buildings and causes ~10% calibration drift.
ELECTRIC_LOAD_COL = "out.electricity.total.energy_consumption"
ELECTRIC_PV_COL = "out.electricity.pv.energy_consumption"

# ResStock load_curve_hourly layout: .../load_curve_hourly/state=XX/upgrade=YY/*.parquet
LOAD_CURVE_HOURLY_SUBDIR = "load_curve_hourly/"
# ResStock load_curve_monthly layout: .../load_curve_monthly/state=XX/upgrade=YY/*.parquet
LOAD_CURVE_MONTHLY_SUBDIR = "load_curve_monthly/"
BLDG_ID_COL = "bldg_id"


def grid_consumption_expr(
    load_col: str = ELECTRIC_LOAD_COL,
    pv_col: str = ELECTRIC_PV_COL,
) -> pl.Expr:
    """Polars expression for grid consumption, matching CAIRO's formula.

    ``grid_cons = max(total_load - abs(pv), 0)``
    """
    return (pl.col(load_col).cast(pl.Float64) - pl.col(pv_col).cast(pl.Float64).abs()).clip(lower_bound=0.0)


def with_standard_month(
    lf: pl.LazyFrame,
    std_tz: str,
    *,
    timestamp_col: str = "timestamp",
    alias: str = "month",
) -> pl.LazyFrame:
    """Add the calendar month (1-12) of ``timestamp_col`` in local standard time.

    CAIRO bills on a fixed-offset standard-time index (e.g. ``"EST"``), so bill
    months are standard-time months. ``billing_kwh_8760.parquet`` files written
    before RDP-290 store that index as naive UTC; newer files are tz-aware.
    A naive column is read as UTC; an aware column is used as is. Both are
    converted to ``std_tz`` before taking the month, so the two layouts give
    the same months. Take ``std_tz`` from ``utils.utility_codes.standard_tz``.
    """
    dtype = lf.collect_schema()[timestamp_col]
    if not isinstance(dtype, pl.Datetime):
        raise TypeError(f"Column {timestamp_col!r} must be Datetime, got {dtype}.")
    ts = pl.col(timestamp_col)
    if dtype.time_zone is None:
        ts = ts.dt.replace_time_zone("UTC")
    return lf.with_columns(ts.dt.convert_time_zone(std_tz).dt.month().alias(alias))


def scan_resstock_loads(
    resstock_base: str,
    state: str,
    upgrade: str,
    *,
    building_ids: list[int] | None = None,
    storage_options: dict[str, str] | None = None,
) -> pl.LazyFrame:
    """Scan ResStock hourly loads via hive partitions; optionally filter to building IDs.

    Uses the base ResStock path (e.g. s3://.../res_2024_amy2018_2) and
    state/upgrade so the reader discovers partitions instead of globbing.
    No file listing or glob pattern is used.

    Args:
        resstock_base: Base S3 or local path to the ResStock release
            (e.g. s3://data.sb/nrel/resstock/res_2024_amy2018_2).
        state: State partition value (e.g. "NY", "RI").
        upgrade: Upgrade partition value (e.g. "00").
        building_ids: If set, filter to these building IDs so the scan aligns
            with the CAIRO sample.
        storage_options: Passed to scan_parquet for S3 (e.g. aws_region).

    Returns:
        LazyFrame of hourly load data with partition columns state, upgrade
        and optionally filtered to building_ids.
    """
    base = resstock_base.rstrip("/")
    loads_root = f"{base}/{LOAD_CURVE_HOURLY_SUBDIR}"
    kwargs: dict = {}
    if storage_options is not None:
        kwargs["storage_options"] = storage_options

    # Hive-partition root: parse partition columns as strings so filters are plain equality.
    lf = pl.scan_parquet(
        loads_root,
        hive_partitioning=True,
        hive_schema={"state": pl.String, "upgrade": pl.String},
        **kwargs,
    )

    state_partition = str(state).upper()
    upgrade_raw = str(upgrade)
    upgrade_partition = upgrade_raw.zfill(2) if upgrade_raw.isdigit() else upgrade_raw

    lf = lf.filter(
        pl.col("state") == state_partition,
        pl.col("upgrade") == upgrade_partition,
    )
    if building_ids is not None:
        lf = lf.filter(pl.col("bldg_id").is_in(building_ids))
    return lf


def scan_resstock_loads_monthly(
    resstock_base: str,
    state: str,
    upgrade: str,
    *,
    building_ids: list[int] | None = None,
    storage_options: dict[str, str] | None = None,
) -> pl.LazyFrame:
    """Scan ResStock monthly loads via hive partitions; optionally filter to building IDs.

    Monthly loads have 12 rows per building (one per calendar month) with the
    same ``out.electricity.*`` column names as the hourly files but summed to
    monthly totals.  The ``month`` column is ``Int8`` (1–12).

    Args:
        resstock_base: Base S3 or local path to the ResStock release.
        state: State partition value (e.g. "NY", "RI").
        upgrade: Upgrade partition value (e.g. "00").
        building_ids: If set, filter to these building IDs.
        storage_options: Passed to scan_parquet for S3.

    Returns:
        LazyFrame of monthly load data (12 rows per building).
    """
    base = resstock_base.rstrip("/")
    loads_root = f"{base}/{LOAD_CURVE_MONTHLY_SUBDIR}"
    kwargs: dict = {}
    if storage_options is not None:
        kwargs["storage_options"] = storage_options

    lf = pl.scan_parquet(
        loads_root,
        hive_partitioning=True,
        hive_schema={"state": pl.String, "upgrade": pl.String},
        **kwargs,
    )

    state_partition = str(state).upper()
    upgrade_raw = str(upgrade)
    upgrade_partition = upgrade_raw.zfill(2) if upgrade_raw.isdigit() else upgrade_raw

    lf = lf.filter(
        pl.col("state") == state_partition,
        pl.col("upgrade") == upgrade_partition,
    )
    if building_ids is not None:
        lf = lf.filter(pl.col("bldg_id").is_in(building_ids))
    return lf


def hourly_resstock_load_from_parquet(
    loads_lf: pl.LazyFrame,
    weights: pl.DataFrame,
    *,
    load_col: str = ELECTRIC_LOAD_COL,
    pv_col: str = ELECTRIC_PV_COL,
    timestamp_col: str = "timestamp",
    bldg_id_col: str = BLDG_ID_COL,
    weight_col: str = "weight",
    tz: str,
) -> pd.Series:
    """Compute weighted hourly ResStock grid consumption (one value per hour).

    Uses ``grid_cons = max(total - abs(pv), 0)`` to match CAIRO's billing
    kWh.  Joins with weights, multiplies, and sums by timestamp.  Returns a
    pandas Series indexed by datetime in ``tz`` for TOU derivation. ResStock
    timestamps are naive local standard time, so pass the utility's
    ``standard_tz(utility, state)``; it must match the marginal costs' zone.
    """
    weights_lf = weights.select(
        pl.col(bldg_id_col).cast(pl.Int64),
        pl.col(weight_col).cast(pl.Float64),
    ).lazy()
    schema_names = loads_lf.collect_schema().names()
    if load_col not in schema_names:
        raise ValueError(f"Load column '{load_col}' not found; available: {schema_names[:15]}")
    aggregated = (
        loads_lf.select(bldg_id_col, timestamp_col, load_col, pv_col)
        .join(weights_lf, on=bldg_id_col, how="inner")
        .with_columns(
            pl.col(timestamp_col).cast(pl.String, strict=False).str.to_datetime(strict=False).alias("_ts"),
            (grid_consumption_expr(load_col, pv_col) * pl.col(weight_col)).alias("_wload"),
        )
        .group_by("_ts")
        .agg(pl.col("_wload").sum().alias("load"))
        .sort("_ts")
    )
    df = aggregated.collect()
    index = df["_ts"].to_pandas()
    series = df["load"].to_pandas()
    series.index = index
    series.index.name = "time"
    # Match the marginal cost index (the run's standard zone) so TOU derivation can
    # align load with MC.
    if series.index.tz is None:
        series.index = series.index.tz_localize(tz)
    else:
        series.index = series.index.tz_convert(tz)
    return series
