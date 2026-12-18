"""Derive ICOS (incremental cost of service) tariff JSONs from CAIRO outputs.

Given a parent scenario's CAIRO output directories (precalc/calibrated delivery
runs), compute the ICOS delivery rate that zeroes the weighted-average
overpayment for the target population, then write delivery and supply URDB JSON
tariff pairs.

The ICOS rate satisfies, in expectation over the target population:

    overpayment = bill_after - (bill_before + delta_MC) = 0

where delta_MC = economic_burden_after - economic_burden_before (delivery runs).

Flat (requires a base delivery tariff with one rate all year):
    r_new = (r_base * avg_kwh_before + avg_delta_MC) / avg_kwh_after

Seasonal (keeps the base tariff's monthly rate steps). With r_m the posted
delivery rate in month m, summer months stay at r_m and winter months move to
r_m + delta:
    bill_before = sum_m r_m * kwh_before_m
    bill_after_posted = sum_m r_m * kwh_after_m
    delta = (avg_bill_before + avg_delta_MC - avg_bill_after_posted)
            / avg_winter_kwh_after

The supply (delivery + supply) tariff is the posted supply rate in month m, plus
delta in winter months, so supply itself stays at posted rates. When the base
delivery rate is the same all year, the supply component is instead the simple
average over the base tariff's periods.

The fixed charge is the base delivery tariff's. Base tariffs with tiers or
hour-of-day (or weekday/weekend) variation are rejected.

Called from ``run_pipeline.py``'s dependent-scenario loop when
``scenario.derive_method == "icos"``.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl

from utils.data_prep.tariffs.create_tariff import (
    create_default_flat_tariff,
    create_seasonal_tariff,
    extract_base_rate_and_fixed_charge,
    load_tariff_json,
    write_tariff_json,
)
from utils.pre.season_config import load_winter_months_from_periods

if TYPE_CHECKING:
    from rate_design.hp_rates.pipeline_config import PipelineConfig, ScenarioConfig

log = logging.getLogger(__name__)

BLDG_ID = "bldg_id"
WEIGHT = "weight"
HEATING_TYPE_V2 = "postprocess_group.heating_type_v2"
ECONOMIC_BURDEN = "customer_level_economic_burden"
BAT_CSV = "cross_subsidization/cross_subsidization_BAT_values.csv"
KWH_ANNUAL = "billing_kwh_annual.parquet"
KWH_8760 = "billing_kwh_8760.parquet"
METADATA_CSV = "customer_metadata.csv"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _monthly_rates(tariff_path: Path) -> list[float]:
    """Return a tariff's effective volumetric rate (rate + adj) for Jan..Dec.

    Raises ``ValueError`` if the tariff has tiers, or if the rate varies by hour
    of day or between weekdays and weekends within a month.
    """
    item = load_tariff_json(tariff_path)["items"][0]
    structure = item["energyratestructure"]
    if any(len(period) != 1 for period in structure):
        raise ValueError(f"ICOS derivation does not support tiered base tariffs: {tariff_path}")
    period_rates = [float(period[0]["rate"]) + float(period[0].get("adj", 0.0)) for period in structure]

    weekday = item["energyweekdayschedule"]
    weekend = item["energyweekendschedule"]
    monthly: list[float] = []
    for month_0 in range(12):
        rates = {period_rates[i] for i in [*weekday[month_0], *weekend[month_0]]}
        if len(rates) != 1:
            raise ValueError(
                "ICOS derivation does not support base tariffs with hour-of-day or "
                f"weekday/weekend variation: {tariff_path}, month {month_0 + 1}"
            )
        monthly.append(rates.pop())
    return monthly


def _is_flat(monthly_rates: list[float]) -> bool:
    return len(set(monthly_rates)) == 1


def _monthly_tariff(
    label: str,
    monthly_rates: list[float],
    month_order: list[int],
    fixed_charge: float,
    utility: str,
) -> dict[str, Any]:
    """Build a tariff with one period per distinct rate, numbered in *month_order*."""
    negative = {m: monthly_rates[m - 1] for m in month_order if monthly_rates[m - 1] < 0}
    if negative:
        raise ValueError(f"ICOS tariff {label} has negative rates by month: {negative}")

    months_by_rate: dict[float, list[int]] = {}
    for month in month_order:
        months_by_rate.setdefault(round(monthly_rates[month - 1], 8), []).append(month)

    return create_seasonal_tariff(
        label=label,
        seasons=[(sorted(months), rate) for rate, months in months_by_rate.items()],
        fixed_charge=fixed_charge,
        utility=utility,
    )


def _load_population(metadata_dir: Path, heating_types: list[str]) -> pl.DataFrame:
    """Load CAIRO output metadata and filter to the target population.

    Returns a DataFrame with ``bldg_id`` and ``weight`` for buildings whose
    ``postprocess_group.heating_type_v2`` matches one of *heating_types*.
    """
    meta = pl.read_csv(
        metadata_dir / METADATA_CSV,
        columns=[BLDG_ID, WEIGHT, HEATING_TYPE_V2],
    )
    pop = meta.filter(pl.col(HEATING_TYPE_V2).is_in(heating_types))
    if pop.is_empty():
        raise ValueError(
            f"No buildings found with {HEATING_TYPE_V2} in {heating_types}. "
            f"Distinct values: {meta[HEATING_TYPE_V2].unique().sort().to_list()}"
        )
    log.info(
        "icos: population filter %s -> %d / %d buildings",
        heating_types,
        pop.height,
        meta.height,
    )
    return pop.select(BLDG_ID, WEIGHT)


def _load_economic_burden(run_dir: Path, bldg_ids: pl.Series) -> pl.DataFrame:
    """Load per-building economic burden from a CAIRO BAT CSV, filtered to *bldg_ids*."""
    bat = pl.read_csv(
        run_dir / BAT_CSV,
        columns=[BLDG_ID, ECONOMIC_BURDEN],
    )
    return bat.filter(pl.col(BLDG_ID).is_in(bldg_ids.to_list()))


def _load_annual_kwh(run_dir: Path, bldg_ids: pl.Series) -> pl.DataFrame:
    """Load per-building annual grid kWh from a CAIRO output, filtered to *bldg_ids*."""
    kwh = pl.read_parquet(
        run_dir / KWH_ANNUAL,
        columns=[BLDG_ID, "annual_kwh_grid"],
    )
    return kwh.filter(pl.col(BLDG_ID).is_in(bldg_ids.to_list()))


def _weighted_avg(values: pl.Series, weights: pl.Series) -> float:
    """Compute a weighted average, raising if weights sum to zero."""
    w_sum = float(weights.sum())
    if w_sum == 0:
        raise ValueError("Weights sum to zero; cannot compute weighted average.")
    return float((values * weights).sum()) / w_sum


# ---------------------------------------------------------------------------
# Core derivation
# ---------------------------------------------------------------------------


def _compute_icos_inputs(
    precalc_dir: Path,
    calibrated_dir: Path,
    heating_types: list[str],
) -> dict[str, Any]:
    """Compute the weighted-average ICOS inputs from two CAIRO delivery runs.

    Returns a dict with keys: ``avg_delta_mc``, ``avg_kwh_before``,
    ``avg_kwh_after``, and ``population`` (DataFrame with bldg_id + weight).
    """
    population = _load_population(precalc_dir, heating_types)
    bldg_ids = population[BLDG_ID]

    eb_before = _load_economic_burden(precalc_dir, bldg_ids)
    eb_after = _load_economic_burden(calibrated_dir, bldg_ids)
    kwh_before = _load_annual_kwh(precalc_dir, bldg_ids)
    kwh_after = _load_annual_kwh(calibrated_dir, bldg_ids)

    joined = (
        population.join(eb_before, on=BLDG_ID, how="inner", suffix="_eb_pre")
        .join(eb_after, on=BLDG_ID, how="inner", suffix="_eb_post")
        .join(kwh_before, on=BLDG_ID, how="inner", suffix="_kwh_pre")
        .join(kwh_after, on=BLDG_ID, how="inner", suffix="_kwh_post")
    )

    delta_mc = joined[f"{ECONOMIC_BURDEN}_eb_post"] - joined[ECONOMIC_BURDEN]
    w = joined[WEIGHT]

    return {
        "avg_delta_mc": _weighted_avg(delta_mc, w),
        "avg_kwh_before": _weighted_avg(joined["annual_kwh_grid"], w),
        "avg_kwh_after": _weighted_avg(joined["annual_kwh_grid_kwh_post"], w),
        "population": joined.select(BLDG_ID, WEIGHT),
    }


def _compute_monthly_kwh(run_dir: Path, population: pl.DataFrame) -> list[float]:
    """Weighted-average grid kWh per building for Jan..Dec.

    Reads hourly grid consumption from ``billing_kwh_8760.parquet``. Every
    building in *population* (``bldg_id``, ``weight``) must be present.
    """
    kwh = (
        pl.scan_parquet(run_dir / KWH_8760)
        .filter(pl.col(BLDG_ID).is_in(population[BLDG_ID].to_list()))
        .group_by(BLDG_ID, pl.col("timestamp").dt.month().alias("month"))
        .agg(pl.col("grid_cons_kwh").sum())
        .collect()
    )
    missing = population.height - kwh[BLDG_ID].n_unique()
    if missing:
        raise ValueError(f"{missing} target buildings are missing from {run_dir / KWH_8760}")
    joined = kwh.join(population, on=BLDG_ID, how="inner")
    total_weight = float(population[WEIGHT].sum())
    if total_weight == 0:
        raise ValueError("Weights sum to zero; cannot compute weighted average.")
    by_month = dict(joined.group_by("month").agg((pl.col("grid_cons_kwh") * pl.col(WEIGHT)).sum()).iter_rows())
    return [float(by_month.get(month, 0.0)) / total_weight for month in range(1, 13)]


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


def derive_icos_tariffs(
    config: PipelineConfig,
    scenario: ScenarioConfig,
    dep_outputs: dict[str, Path],
) -> list[Path]:
    """Derive ICOS delivery + supply tariff JSONs and write them to disk.

    Parameters
    ----------
    config
        The loaded pipeline config.
    scenario
        The ICOS scenario config (must have ``derive_method``, ``structure``,
        ``icos`` fields set).
    dep_outputs
        Dict keyed by ``{stage}_{variant}`` pointing to CAIRO run output dirs,
        as returned by ``check_dependency()``.

    Returns
    -------
    list[Path]
        Paths to the written tariff JSON files (delivery, supply).
    """
    from rate_design.hp_rates.pipeline_config import tariff_json_path

    assert scenario.derive_method == "icos"
    assert scenario.icos is not None
    assert scenario.structure in ("flat", "seasonal")

    heating_types: list[str] = scenario.icos["heating_types"]

    # --- Resolve parent scenario's base tariff ---
    assert scenario.depends_on is not None
    parent_name = scenario.depends_on[0]
    parent = config.scenarios[parent_name]
    base_delivery_path = tariff_json_path(config, f"{config.utility}_{parent.tariff_base}")
    base_supply_path = tariff_json_path(config, f"{config.utility}_{parent.tariff_base}_supply")

    _, fixed_charge = extract_base_rate_and_fixed_charge(base_delivery_path)
    delivery_rates = _monthly_rates(base_delivery_path)
    supply_rates = _monthly_rates(base_supply_path)

    # A base delivery rate with no monthly steps keeps a single supply component.
    if _is_flat(delivery_rates):
        supply_avg, _ = extract_base_rate_and_fixed_charge(base_supply_path)
        if not _is_flat(supply_rates):
            log.warning("icos: averaging supply rate steps of %s", base_supply_path.name)
        supply_rates = [supply_avg] * 12
    elif scenario.structure == "flat":
        raise ValueError(
            f"ICOS structure 'flat' would average the monthly steps of {base_delivery_path}; use 'seasonal'."
        )

    # --- Compute ICOS inputs from CAIRO outputs ---
    precalc_dir = dep_outputs["precalc_delivery"]
    calibrated_dir = dep_outputs["calibrated_delivery"]

    inputs = _compute_icos_inputs(precalc_dir, calibrated_dir, heating_types)
    avg_delta_mc = inputs["avg_delta_mc"]
    avg_kwh_before = inputs["avg_kwh_before"]
    avg_kwh_after = inputs["avg_kwh_after"]
    population: pl.DataFrame = inputs["population"]

    log.info(
        "icos: avg_delta_mc=%.2f, avg_kwh_before=%.1f, avg_kwh_after=%.1f",
        avg_delta_mc,
        avg_kwh_before,
        avg_kwh_after,
    )

    # --- Derive tariff rates ---
    utility = config.utility
    label_d = f"{utility}_{scenario.tariff_base}"
    label_s = f"{label_d}_supply"
    fixed = round(fixed_charge, 2)

    if scenario.structure == "flat":
        if avg_kwh_after == 0.0:
            raise ValueError("avg_kwh_after is zero; cannot derive ICOS flat rate.")
        base_rate = delivery_rates[0]
        r_new = (base_rate * avg_kwh_before + avg_delta_mc) / avg_kwh_after
        log.info("icos flat: r_new=%.6f (base=%.6f)", r_new, base_rate)
        r_supply = r_new + supply_rates[0] - base_rate
        if min(r_new, r_supply) < 0:
            raise ValueError(f"ICOS flat rates are negative: delivery={r_new}, supply={r_supply}")

        delivery_tariff = create_default_flat_tariff(
            label=label_d,
            volumetric_rate=round(r_new, 8),
            fixed_charge=fixed,
            utility=utility,
        )
        supply_tariff = create_default_flat_tariff(
            label=label_s,
            volumetric_rate=round(r_supply, 8),
            fixed_charge=fixed,
            utility=utility,
        )

    else:
        periods_path = config.state_config_dir / config.run_defaults.periods_yaml
        winter_months = load_winter_months_from_periods(periods_path)
        summer_months = sorted(set(range(1, 13)) - set(winter_months))

        kwh_before_m = _compute_monthly_kwh(precalc_dir, population)
        kwh_after_m = _compute_monthly_kwh(calibrated_dir, population)
        winter_kwh = sum(kwh_after_m[m - 1] for m in winter_months)
        if winter_kwh == 0.0:
            raise ValueError("avg_kwh_after_winter is zero; cannot concentrate ICOS adjustment in winter.")

        bill_before = sum(r * k for r, k in zip(delivery_rates, kwh_before_m, strict=True))
        bill_after_posted = sum(r * k for r, k in zip(delivery_rates, kwh_after_m, strict=True))
        delta = (bill_before + avg_delta_mc - bill_after_posted) / winter_kwh
        log.info(
            "icos seasonal: bill_before=%.2f, bill_after_posted=%.2f, winter_kwh_after=%.1f, winter delta=%.6f",
            bill_before,
            bill_after_posted,
            winter_kwh,
            delta,
        )

        month_order = [*winter_months, *summer_months]
        delivery_tariff, supply_tariff = (
            _monthly_tariff(
                label,
                [r + delta if m in winter_months else r for m, r in enumerate(rates, start=1)],
                month_order,
                fixed,
                utility,
            )
            for label, rates in ((label_d, delivery_rates), (label_s, supply_rates))
        )

    # --- Write tariff JSONs ---
    out_d = tariff_json_path(config, label_d)
    out_s = tariff_json_path(config, label_s)
    write_tariff_json(delivery_tariff, out_d)
    write_tariff_json(supply_tariff, out_s)
    log.info("icos: wrote %s", out_d.name)
    log.info("icos: wrote %s", out_s.name)

    return [out_d, out_s]
