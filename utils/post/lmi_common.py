"""Shared LMI helpers: FPL, inflation, tier assignment, participation.

Designed for use with polars lazy execution; functions return expressions
or small collected data where needed.

Covers MD (OHEP, FPL-only), RI (LIDR+, FPL-only), and NY
(EAP/EEAP, FPL + SMI/AMI).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import yaml

RESSTOCK_INCOME_DOLLAR_YEAR = 2019
OCCUPANTS_CAP = 10


def _data_dir() -> Path:
    return Path(__file__).resolve().parent / "data"


def load_fpl_guidelines(year: int) -> dict[str, int]:
    """Load FPL base and increment for the given guideline year from YAML."""
    path = _data_dir() / "fpl_guidelines.yaml"
    with path.open() as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict):
        raise ValueError(f"FPL guidelines invalid in {path}")
    entry = data.get(year) or data.get(str(year))
    if entry is None:
        raise ValueError(f"FPL guidelines not found for year {year} in {path}")
    return {"base": int(entry["base"]), "increment": int(entry["increment"])}


def compute_fpl_threshold(occupants: int, base: int, increment: int) -> float:
    """FPL threshold for household size: base + (occupants - 1) * increment."""
    return base + (occupants - 1) * increment


def fpl_threshold_expr(
    occupants_col: str,
    base: int,
    increment: int,
) -> pl.Expr:
    """Polars expression: FPL threshold from occupants column."""
    return pl.lit(base) + (pl.col(occupants_col) - 1) * pl.lit(increment)


def fpl_pct_expr(income_col: str, threshold_expr: pl.Expr) -> pl.Expr:
    """Polars expression: FPL% = income / threshold * 100."""
    return pl.col(income_col) / threshold_expr * 100.0


def inflate_income_expr(income_col: str, ratio: float) -> pl.Expr:
    """Polars expression: multiply income by CPI ratio (e.g. CPI_to / CPI_from)."""
    return pl.col(income_col) * pl.lit(ratio)


def load_cpi_ratio(cpi_s3_path: str, inflation_year: int, opts: dict[str, str]) -> float:
    """Load CPI parquet (year, value), return ratio for inflating income from 2019 to *inflation_year*."""
    cpi_df = (
        pl.scan_parquet(cpi_s3_path, storage_options=opts)
        .filter(pl.col("year").is_in([RESSTOCK_INCOME_DOLLAR_YEAR, inflation_year]))
        .collect()
    )
    cpi_2019 = cpi_df.filter(pl.col("year") == RESSTOCK_INCOME_DOLLAR_YEAR)
    cpi_target = cpi_df.filter(pl.col("year") == inflation_year)
    if cpi_2019.is_empty() or cpi_target.is_empty():
        raise ValueError(f"CPI data must contain {RESSTOCK_INCOME_DOLLAR_YEAR} and {inflation_year}")
    return float(cpi_target["value"][0]) / float(cpi_2019["value"][0])


def parse_occupants_expr(occupants_col: str) -> pl.Expr:
    """Parse in.occupants string to int; treat '10+' as 10."""
    return pl.col(occupants_col).str.replace_all("10+", "10", literal=True).cast(pl.Int64).clip(1, OCCUPANTS_CAP)


def load_ri_lidr_config() -> dict:
    """Load RI LIDR+/LIDR tier config from YAML.

    Returns the full config with ``electric`` and ``gas`` sub-sections.
    """
    path = _data_dir() / "ri_lidr_plus.yaml"
    with path.open() as f:
        config = yaml.safe_load(f)
    for section in ("electric", "gas"):
        if section not in config or "tiers" not in config[section]:
            raise ValueError(f"ri_lidr_plus.yaml missing '{section}.tiers'; expected 'electric' and 'gas' sub-sections")
    return config


def assign_ri_tier_expr(fpl_pct_col: str, config: dict | None = None) -> pl.Expr:
    """Assign LIDR+ electric tier 0/1/2/3 from FPL% column. 0 = ineligible."""
    if config is None:
        config = load_ri_lidr_config()["electric"]
    tiers = sorted(config["tiers"], key=lambda t: t["fpl_upper_bound"], reverse=True)
    expr = pl.lit(0)
    for t in tiers:
        ub = t["fpl_upper_bound"]
        tier_num = t["tier"]
        expr = pl.when(pl.col(fpl_pct_col) <= ub).then(pl.lit(tier_num)).otherwise(expr)
    return expr


def assign_ri_gas_tier_expr(fpl_pct_col: str, config: dict | None = None) -> pl.Expr:
    """Assign flat LIDR gas tier 0/1/2 from FPL% column. 0 = ineligible.

    Gas stays on the current flat LIDR (not LIDR+). Tiers are proxied via
    FPL%: <=138% -> tier 2 (30%, Medicaid-eligible), >138% to <=185% ->
    tier 1 (25%, SNAP/LIHEAP range), >185% -> 0 (ineligible).
    """
    if config is None:
        config = load_ri_lidr_config()["gas"]
    tiers = sorted(config["tiers"], key=lambda t: t["fpl_upper_bound"], reverse=True)
    expr = pl.lit(0)
    for t in tiers:
        ub = t["fpl_upper_bound"]
        tier_num = t["tier"]
        expr = pl.when(pl.col(fpl_pct_col) <= ub).then(pl.lit(tier_num)).otherwise(expr)
    return expr


def discount_fractions_for_ri(
    config: dict | None = None,
) -> tuple[dict[int, float], dict[int, float]]:
    """Return (electric_discount_by_tier, gas_discount_by_tier) for RI.

    Electric discounts are keyed by LIDR+ tiers (1-3).
    Gas discounts are keyed by flat LIDR tiers (1-2).
    """
    if config is None:
        config = load_ri_lidr_config()
    elec = {t["tier"]: t["discount_pct"] for t in config["electric"]["tiers"]}
    gas = {t["tier"]: t["discount_pct"] for t in config["gas"]["tiers"]}
    return elec, gas


def participation_uniform_expr(
    bldg_id_col: str,
    rate: float,
    seed: int,
    eligible: pl.Expr,
) -> pl.Expr:
    """Deterministic 'uniform' participation: (hash(bldg_id, seed) % 10000) / 10000 < rate."""
    if rate >= 1.0:
        return eligible
    if rate <= 0.0:
        return pl.lit(False)
    h = pl.col(bldg_id_col).hash(seed) % 10000
    return eligible & (h / 10000.0 < pl.lit(rate))


def select_participants_weighted(
    eligible_df: pl.DataFrame,
    rate: float,
    seed: int,
    weight_col: str,
    bldg_id_col: str = "bldg_id",
) -> pl.DataFrame:
    """
    Weighted participation: sample eligible rows by weight (higher weight = more likely).
    Returns a DataFrame with bldg_id and participates (bool) for joining back to pipeline.
    """
    if rate >= 1.0:
        return eligible_df.select(pl.col(bldg_id_col)).with_columns(pl.lit(True).alias("participates"))
    if rate <= 0.0:
        return eligible_df.select(pl.col(bldg_id_col)).with_columns(pl.lit(False).alias("participates"))
    n = max(1, int(eligible_df.height * rate + 0.5))
    n = min(n, eligible_df.height)
    # Weighted sampling without replacement so exactly n unique participants are selected
    weights = eligible_df[weight_col].to_numpy()
    weights = weights / weights.sum()
    rng = np.random.default_rng(seed)
    indices = rng.choice(eligible_df.height, size=n, replace=False, p=weights)
    participant_ids = {eligible_df[bldg_id_col].to_list()[i] for i in indices}
    return eligible_df.select(pl.col(bldg_id_col)).with_columns(
        pl.col(bldg_id_col).is_in(list(participant_ids)).alias("participates")
    )


_SPLITMIX64_GAMMA = np.uint64(0x9E3779B97F4A7C15)
_SPLITMIX64_MUL1 = np.uint64(0xBF58476D1CE4E5B9)
_SPLITMIX64_MUL2 = np.uint64(0x94D049BB133111EB)


def stable_uniform_draws(bldg_ids: np.ndarray, seed: int) -> np.ndarray:
    """One uniform draw in (0, 1) per building, from (bldg_id, seed) alone.

    Uses the SplitMix64 mixer, so a building's draw does not depend on which
    other buildings are present, their order, or the Polars version.
    """
    with np.errstate(over="ignore"):
        x = bldg_ids.astype(np.int64).astype(np.uint64)
        x = x + np.uint64(seed & 0xFFFFFFFFFFFFFFFF) * _SPLITMIX64_GAMMA + _SPLITMIX64_GAMMA
        x = (x ^ (x >> np.uint64(30))) * _SPLITMIX64_MUL1
        x = (x ^ (x >> np.uint64(27))) * _SPLITMIX64_MUL2
        x = x ^ (x >> np.uint64(31))
    # Top 53 bits -> [0, 1); shift by half a step so the draw is never 0.
    return ((x >> np.uint64(11)).astype(np.float64) + 0.5) / float(1 << 53)


def select_participants_weighted_stable(
    eligible_df: pl.DataFrame,
    rate: float,
    seed: int,
    weight_col: str,
    bldg_id_col: str = "bldg_id",
) -> pl.DataFrame:
    """Weighted participation that keeps each building's draw fixed.

    Efraimidis-Spirakis sampling without replacement: each building gets the key
    u ** (1 / weight), with u from ``stable_uniform_draws``, and the n buildings
    with the largest keys participate (n = rate x eligible buildings, rounded).
    Because the keys depend only on (bldg_id, seed, weight), the same buildings
    are chosen whenever the eligible pool is the same, and adding or removing a
    few buildings changes the selection only at the margin. Unlike
    ``select_participants_weighted``, which reshuffles every draw when the pool
    changes.
    """
    if rate >= 1.0:
        return eligible_df.select(pl.col(bldg_id_col)).with_columns(pl.lit(True).alias("participates"))
    if rate <= 0.0 or eligible_df.is_empty():
        return eligible_df.select(pl.col(bldg_id_col)).with_columns(pl.lit(False).alias("participates"))
    weights = eligible_df[weight_col].to_numpy().astype(np.float64)
    if not np.all(np.isfinite(weights)) or np.any(weights <= 0):
        raise ValueError(f"{weight_col} must be finite and positive for weighted participation")
    n = min(max(1, int(eligible_df.height * rate + 0.5)), eligible_df.height)
    u = stable_uniform_draws(eligible_df[bldg_id_col].to_numpy(), seed)
    # log(u ** (1 / w)) = log(u) / w; larger is selected. Ties break by bldg_id.
    keyed = eligible_df.select(pl.col(bldg_id_col)).with_columns(pl.Series("_key", np.log(u) / weights))
    chosen = keyed.sort(["_key", bldg_id_col], descending=[True, False]).head(n)[bldg_id_col]
    return keyed.select(pl.col(bldg_id_col), pl.col(bldg_id_col).is_in(chosen.to_list()).alias("participates"))


# ---------------------------------------------------------------------------
# MD OHEP helpers
# ---------------------------------------------------------------------------


def load_md_ohep_config(
    config_name: str = "md_ohep_benefits.yaml",
) -> dict[str, Any]:
    """Load and minimally validate an MD OHEP MEAP/EUSP benefit config.

    Parameters
    ----------
    config_name:
        Filename within the data directory (default: ``md_ohep_benefits.yaml``
        which is the FY26 schedule). Pass a different filename to load an
        alternate program year when one is added.
    """
    path = _data_dir() / config_name
    with path.open() as f:
        config = yaml.safe_load(f)
    if not isinstance(config, dict):
        raise ValueError(f"MD OHEP config invalid in {path}")
    required = {
        "program_year",
        "fpl_guideline_year",
        "poverty_levels",
        "meap",
        "eusp",
    }
    missing = sorted(required - config.keys())
    if missing:
        raise ValueError(f"MD OHEP config missing keys {missing} in {path}")
    return config


def assign_md_ohep_level_expr(fpl_pct_col: str, config: dict[str, Any] | None = None) -> pl.Expr:
    """Assign modeled OHEP Poverty Level 1-5 from FPL%; 0 means unmodeled.

    The published labels use whole-number ranges (for example, 26-50% FPL).
    Continuous modeled values use the explicit interval bounds in the YAML:
    Level 1 is [0, 25], and later levels are (prior upper bound, upper bound].
    Null, negative, and above-200% values return 0. Levels 6 and 7 are not
    assigned because the required housing/categorical-enrollment fields are
    unavailable in ResStock.
    """
    if config is None:
        config = load_md_ohep_config()
    fpl = pl.col(fpl_pct_col)
    expr = pl.lit(0, dtype=pl.Int32)
    for tier in sorted(config["poverty_levels"], key=lambda item: item["level"], reverse=True):
        lower = float(tier["fpl_lower_bound"])
        upper = float(tier["fpl_upper_bound"])
        lower_match = fpl >= lower if tier["fpl_lower_inclusive"] else fpl > lower
        upper_match = fpl <= upper if tier["fpl_upper_inclusive"] else fpl < upper
        expr = (
            pl.when(fpl.is_not_null() & lower_match & upper_match)
            .then(pl.lit(int(tier["level"]), dtype=pl.Int32))
            .otherwise(expr)
        )
    return expr


def assign_md_eusp_kwh_band_expr(annual_kwh_col: str, config: dict[str, Any] | None = None) -> pl.Expr:
    """Assign EUSP annual-electric-consumption band 1-4; 0 means invalid."""
    if config is None:
        config = load_md_ohep_config()
    annual_kwh = pl.col(annual_kwh_col)
    expr = pl.lit(0, dtype=pl.Int32)
    for band in sorted(config["eusp"]["kwh_bands"], key=lambda item: item["band"], reverse=True):
        lower = float(band["lower_bound_kwh"])
        lower_match = annual_kwh >= lower if band["lower_inclusive"] else annual_kwh > lower
        upper = band["upper_bound_kwh"]
        if upper is None:
            upper_match = pl.lit(True)
        else:
            upper_value = float(upper)
            upper_match = annual_kwh <= upper_value if band["upper_inclusive"] else annual_kwh < upper_value
        expr = (
            pl.when(annual_kwh.is_not_null() & lower_match & upper_match)
            .then(pl.lit(int(band["band"]), dtype=pl.Int32))
            .otherwise(expr)
        )
    return expr


def get_md_meap_benefits_df(
    config: dict[str, Any] | None = None,
) -> pl.DataFrame:
    """Flatten MEAP benefits to level × primary fuel annual amounts."""
    if config is None:
        config = load_md_ohep_config()
    rows: list[dict[str, object]] = []
    for level in config["meap"]["levels"]:
        for fuel, amount in level["annual_grant"].items():
            rows.append(
                {
                    "ohep_poverty_level": int(level["level"]),
                    "primary_heating_fuel": fuel,
                    "meap_annual_benefit": float(amount),
                }
            )
    return pl.DataFrame(rows).with_columns(
        pl.col("ohep_poverty_level").cast(pl.Int32),
        pl.col("meap_annual_benefit").cast(pl.Float64),
    )


def get_md_eusp_benefits_df(
    config: dict[str, Any] | None = None,
) -> pl.DataFrame:
    """Flatten EUSP benefits to level × primary fuel × kWh-band amounts."""
    if config is None:
        config = load_md_ohep_config()
    rows: list[dict[str, object]] = []
    for level in config["eusp"]["levels"]:
        for fuel, fuel_data in level["annual_grant_by_heating_fuel"].items():
            amounts = fuel_data["annual_grant_by_kwh_band"]
            for band, amount in enumerate(amounts, start=1):
                rows.append(
                    {
                        "ohep_poverty_level": int(level["level"]),
                        "primary_heating_fuel": fuel,
                        "eusp_kwh_band": band,
                        "eusp_annual_benefit": float(amount),
                    }
                )
    return pl.DataFrame(rows).with_columns(
        pl.col("ohep_poverty_level").cast(pl.Int32),
        pl.col("eusp_kwh_band").cast(pl.Int32),
        pl.col("eusp_annual_benefit").cast(pl.Float64),
    )


def load_md_bge_proposed_lim_config() -> dict[str, Any]:
    """Load BGE's filed, unapproved July 2026 LIM rate schedule."""
    path = _data_dir() / "md_bge_proposed_lim_rates.yaml"
    with path.open() as f:
        config = yaml.safe_load(f)
    if not isinstance(config, dict):
        raise ValueError(f"BGE proposed LIM config invalid in {path}")
    required = {"utility", "filing_date", "status", "electric", "gas"}
    missing = sorted(required - config.keys())
    if missing:
        raise ValueError(f"BGE proposed LIM config missing keys {missing} in {path}")
    if config["status"] != "proposed":
        raise ValueError(f"BGE LIM config must be marked proposed in {path}")
    return config


def get_md_bge_proposed_lim_rates_df(
    config: dict[str, Any] | None = None,
) -> pl.DataFrame:
    """Flatten BGE's proposed electric and gas LIM rates by OHEP level."""
    if config is None:
        config = load_md_bge_proposed_lim_config()
    electric_by_level = {int(row["ohep_poverty_level"]): row for row in config["electric"]["rates"]}
    gas_by_level = {int(row["ohep_poverty_level"]): row for row in config["gas"]["rates"]}
    levels = sorted(electric_by_level)
    if levels != sorted(gas_by_level):
        raise ValueError("BGE proposed electric and gas LIM levels do not match")
    return pl.DataFrame(
        [
            {
                "ohep_poverty_level": level,
                "bge_proposed_lim_electric_heat_rate": float(electric_by_level[level]["electric_heat"]),
                "bge_proposed_lim_non_electric_heat_rate": float(electric_by_level[level]["non_electric_heat"]),
                "bge_proposed_lim_gas_rate": float(gas_by_level[level]["rate"]),
            }
            for level in levels
        ]
    ).with_columns(pl.col("ohep_poverty_level").cast(pl.Int32))


# ---------------------------------------------------------------------------
# CT LIDR helpers
# ---------------------------------------------------------------------------


def load_ct_lidr_config(config_name: str = "ct_lidr.yaml") -> dict[str, Any]:
    """Load CT LIDR five-tier config from YAML.

    See context/domain/charges/lmi_discounts_in_ct.md Section 2.2 for sourcing
    (PURA 2024 Annual Report, Table 14; DSS/HHS LIHEAP 60% SMI dollar table)
    and Section 3.1 for the usage-cap proration assumption this config's
    ``usage_cap_kwh`` encodes.
    """
    path = _data_dir() / config_name
    with path.open() as f:
        config = yaml.safe_load(f)
    if not isinstance(config, dict):
        raise ValueError(f"CT LIDR config invalid in {path}")
    required = {"tiers", "usage_cap_kwh", "smi"}
    missing = sorted(required - config.keys())
    if missing:
        raise ValueError(f"CT LIDR config missing keys {missing} in {path}")
    smi = config["smi"]
    if not isinstance(smi, dict) or "by_household_size" not in smi:
        raise ValueError(f"CT LIDR config missing smi.by_household_size in {path}")
    sizes = {int(k) for k in smi["by_household_size"]}
    if sizes != set(range(1, 9)):
        raise ValueError(f"CT LIDR smi.by_household_size must have keys 1-8, got {sorted(sizes)} in {path}")
    return config


def ct_lidr_smi_100_by_hh_size(
    config: dict[str, Any] | None = None,
) -> dict[int, float]:
    """100% SMI by household size, inferred from the published 60% table.

    CT LIDR Tier 1 is ``smi_pct <= 60``, with
    ``smi_pct = income / (100% SMI_n) * 100``. DSS/UI publish **60% SMI**
    dollars, not 100% SMI, so ``100% SMI_n = table_n / 0.60``. Households
    larger than 8 reuse the 8-person amount (same convention as HUD SMI).

    Do not use ``load_smi_for_state`` / HUD SMI here -- that is a different
    series than the LIHEAP/CEAP table encoded in ``ct_lidr.yaml``.
    """
    if config is None:
        config = load_ct_lidr_config()
    smi_60 = config["smi"]["by_household_size"]
    return {int(hh): float(amount) / 0.60 for hh, amount in smi_60.items()}


def assign_ct_lidr_tier_expr(
    fpl_pct_col: str,
    smi_pct_col: str,
    config: dict[str, Any] | None = None,
) -> pl.Expr:
    """Assign CT LIDR tier 0-5 from FPL% and SMI% columns. 0 = ineligible.

    Tiers 2-5 are bounded by FPL% (PURA 2024 Annual Report, Table 14); Tier 1
    is bounded by SMI% (up to 60% of HHS LIHEAP / DSS CEAP SMI, not HUD SMI).
    Assignment is nested highest-discount-first:
    a household passing a more generous (lower-FPL%) tier's bound is assigned
    that tier even though it would also pass a less generous tier's bound,
    matching ``assign_ri_tier_expr``'s pattern of sorting bounds descending
    and letting the last-applied (most generous) match win.
    """
    if config is None:
        config = load_ct_lidr_config()
    fpl = pl.col(fpl_pct_col)
    smi = pl.col(smi_pct_col)
    fpl_tiers = [t for t in config["tiers"] if "fpl_upper_bound" in t]
    smi_tiers = [t for t in config["tiers"] if "smi_upper_bound" in t]

    expr = pl.lit(0, dtype=pl.Int32)
    # SMI-bound tier(s) are the base assignment; FPL-bound tiers (applied
    # next, most-generous-last) override it for any lower-income household.
    for t in sorted(smi_tiers, key=lambda t: t["smi_upper_bound"], reverse=True):
        expr = pl.when(smi <= t["smi_upper_bound"]).then(pl.lit(int(t["tier"]), dtype=pl.Int32)).otherwise(expr)
    for t in sorted(fpl_tiers, key=lambda t: t["fpl_upper_bound"], reverse=True):
        expr = pl.when(fpl <= t["fpl_upper_bound"]).then(pl.lit(int(t["tier"]), dtype=pl.Int32)).otherwise(expr)
    return expr


def discount_fractions_for_ct(config: dict[str, Any] | None = None) -> dict[int, float]:
    """Return {tier: discount_pct} for CT LIDR (tiers 1-5)."""
    if config is None:
        config = load_ct_lidr_config()
    return {int(t["tier"]): float(t["discount_pct"]) for t in config["tiers"]}


def ct_usage_cap_kwh_expr(
    heats_with_electricity_col: str,
    config: dict[str, Any] | None = None,
) -> pl.Expr:
    """CT LIDR monthly usage cap (kWh): higher cap for electric-heat households.

    Per PURA PA 2026's LIDR row: "Discount limited to 800 kWh for
    non-electric heating customers and 1200 kWh for electric heating
    customers per month."
    """
    if config is None:
        config = load_ct_lidr_config()
    caps = config["usage_cap_kwh"]
    return (
        pl.when(pl.col(heats_with_electricity_col).fill_null(False))
        .then(pl.lit(float(caps["electric_heat"])))
        .otherwise(pl.lit(float(caps["non_electric_heat"])))
    )


# ---------------------------------------------------------------------------
# NY EAP / EEAP helpers
# ---------------------------------------------------------------------------


def load_ny_eap_config() -> dict[str, Any]:
    """Load NY EAP/EEAP credit config from YAML."""
    path = _data_dir() / "ny_eap_credits.yaml"
    with path.open() as f:
        return yaml.safe_load(f)


def get_ny_eap_credits_df(config: dict[str, Any] | None = None) -> pl.DataFrame:
    """Build a flat DataFrame of NY EAP credits: utility × tier × credit columns.

    Returns columns: utility (str), tier (int), elec_heat (f64 nullable),
    elec_nonheat (f64 nullable), gas_heat (f64 nullable), gas_nonheat (f64 nullable).
    Null values mean unpublished credit (treated as $0 in discount application).
    """
    if config is None:
        config = load_ny_eap_config()
    rows: list[dict[str, object]] = []
    for util_name, util_data in config["utilities"].items():
        for t in util_data["tiers"]:
            rows.append(
                {
                    "utility": util_name,
                    "tier": t["tier"],
                    "elec_heat": float(t["elec_heat"]) if t["elec_heat"] is not None else None,
                    "elec_nonheat": float(t["elec_nonheat"]) if t["elec_nonheat"] is not None else None,
                    "gas_heat": float(t["gas_heat"]) if t["gas_heat"] is not None else None,
                    "gas_nonheat": float(t["gas_nonheat"]) if t["gas_nonheat"] is not None else None,
                }
            )
    return pl.DataFrame(rows).with_columns(pl.col("tier").cast(pl.Int64))


def get_ami_territories(config: dict[str, Any] | None = None) -> list[str]:
    """Return utility std_names that use AMI (not SMI) for EEAP thresholds."""
    if config is None:
        config = load_ny_eap_config()
    ami = config.get("ami_territories", {})
    if isinstance(ami, list):
        return ami
    return list(ami.keys())


def load_smi_for_state(
    state: str,
    fy: int,
    storage_options: dict[str, str],
    s3_base: str = "s3://data.sb/hud/smi",
) -> pl.DataFrame:
    """Load HUD State Median Income data for a state and fiscal year.

    Returns a single-row DataFrame with median_income, l50_1..l50_8, l80_1..l80_8.
    """
    path = f"{s3_base}/fy={fy}/data.parquet"
    df = pl.read_parquet(path, storage_options=storage_options)
    state_df = df.filter(pl.col("state_abbr") == state.upper())
    if state_df.is_empty():
        raise ValueError(f"No SMI data for state={state}, fy={fy} at {path}")
    return state_df


def smi_threshold_by_hh_size(
    smi_row: pl.DataFrame,
    pct: float,
) -> dict[int, float]:
    """Derive SMI threshold at a given % for household sizes 1-8.

    Uses HUD l50 (50% of median) limits as basis, scaled to the target percentage.
    E.g. for 60% SMI: l50_n * (60/50) = l50_n * 1.2.
    For 100% SMI: l50_n * 2.0.

    Returns {hh_size: annual_threshold}.
    """
    scale = pct / 50.0
    result: dict[int, float] = {}
    for hh_size in range(1, 9):
        col = f"l50_{hh_size}"
        val = smi_row[col][0]
        if val is not None:
            result[hh_size] = float(val) * scale
    return result


def get_ami_threshold_for_utility(
    utility: str,
    fy: int,
    pct: float,
    storage_options: dict[str, str],
    config: dict[str, Any] | None = None,
    s3_base: str = "s3://data.sb/hud/ami",
) -> dict[int, float]:
    """Get AMI threshold at a given % for a utility in an AMI territory.

    Looks up the utility's reference_county_fips from ny_eap_credits.yaml,
    loads the HUD Section 8 Income Limits for that county and fiscal year,
    and scales the l50 (50%-of-median) values to the requested percentage.

    The reference county is a stable Census FIPS anchor into the HUD data;
    all counties in the same HUD FMR area share identical income limits.

    Returns {hh_size: annual_threshold} for household sizes 1-8.
    """
    if config is None:
        config = load_ny_eap_config()

    ami_cfg = config.get("ami_territories", {})
    if utility not in ami_cfg:
        raise ValueError(f"Utility '{utility}' is not in ami_territories config")

    full_fips = ami_cfg[utility]["reference_county_fips"]
    state_fips = full_fips[:2]
    county_fips = full_fips[2:]

    path = f"{s3_base}/fy={fy}/data.parquet"
    df = pl.read_parquet(path, storage_options=storage_options)
    matched = df.filter((pl.col("state_fips") == state_fips) & (pl.col("county_fips") == county_fips))
    if matched.is_empty():
        raise ValueError(
            f"No AMI data for state_fips={state_fips}, county_fips={county_fips} (utility={utility}) at {path}"
        )
    if matched.height > 1:
        raise ValueError(
            f"Multiple AMI rows for state_fips={state_fips}, county_fips={county_fips} "
            f"(utility={utility}) at {path}: expected 1, got {matched.height}"
        )

    scale = pct / 50.0
    result: dict[int, float] = {}
    for hh_size in range(1, 9):
        col = f"l50_{hh_size}"
        val = matched[col][0]
        if val is not None:
            result[hh_size] = float(val) * scale
    return result


def smi_pct_expr(income_col: str, threshold_col: str) -> pl.Expr:
    """Polars expression: income / SMI_threshold * 100."""
    return pl.col(income_col) / pl.col(threshold_col) * 100.0


def assign_ny_tier_expr(
    fpl_pct_col: str,
    smi_pct_col: str,
    is_vulnerable_col: str,
    heats_with_oil_col: str,
    heats_with_propane_col: str,
    ami_pct_col: str | None = None,
) -> pl.Expr:
    """Assign NY EAP/EEAP tier (0-7) from FPL%, SMI%, vulnerability, fuel.

    Tier logic (see context/domain/charges/lmi_discounts_in_ny.md):

    Traditional EAP (Tiers 1-3) — always use SMI:
      - ≤130% FPL + vulnerable + utility-heated → Tier 3
      - ≤130% FPL + not vulnerable + utility-heated → Tier 2
      - 131% FPL to 60% SMI + vulnerable + utility-heated → Tier 2
      - ≤60% SMI + not otherwise Tier 2/3 → Tier 1
      Deliverable-fuel households (oil/propane) are capped at Tier 1:
      their HEAP grant goes to the fuel vendor, not the utility, so
      HEAP-based Tier 2/3 enrollment is impossible.
    Tier 4 (DSS) is NOT assigned (requires program enrollment data).

    EEAP (Tiers 5-7) — use AMI in AMI territories, else SMI:
      - >60% SMI but ≤60% AMI → Tier 5 (AMI gap; vacuous for SMI
        territories since >60% SMI & ≤60% SMI is impossible)
      - 60-80% AMI → Tier 6
      - 80-100% AMI → Tier 7

    Args:
        ami_pct_col: Column with income as % of AMI.  Pass for utilities in
            AMI territories (ConEd, KEDNY, KEDLI).  When None (SMI
            territories), EEAP thresholds fall back to smi_pct_col.

    Returns 0 for ineligible (>100% SMI/AMI or vacant).
    """
    fpl = pl.col(fpl_pct_col)
    smi = pl.col(smi_pct_col)
    eeap = pl.col(ami_pct_col) if ami_pct_col else smi
    vuln = pl.col(is_vulnerable_col).fill_null(False)
    deliverable_fuel = pl.col(heats_with_oil_col).fill_null(False) | pl.col(heats_with_propane_col).fill_null(False)

    return (
        # Tier 3: ≤130% FPL AND vulnerable AND utility-heated (not deliverable fuel)
        pl.when((fpl <= 130.0) & vuln & ~deliverable_fuel)
        .then(pl.lit(3))
        # Tier 2: ≤130% FPL, not vulnerable, utility-heated
        .when((fpl <= 130.0) & ~vuln & ~deliverable_fuel)
        .then(pl.lit(2))
        # Tier 2: 131% FPL to 60% SMI, vulnerable, utility-heated
        .when((fpl > 130.0) & (smi <= 60.0) & vuln & ~deliverable_fuel)
        .then(pl.lit(2))
        # Tier 1: all remaining ≤60% SMI (including deliverable fuel,
        # non-vulnerable >130% FPL, etc.)
        .when(smi <= 60.0)
        .then(pl.lit(1))
        # EEAP Tier 5: >60% SMI but ≤60% EEAP threshold (AMI or SMI)
        .when((smi > 60.0) & (eeap <= 60.0))
        .then(pl.lit(5))
        # Tier 6: 60-80% EEAP threshold
        .when((eeap > 60.0) & (eeap <= 80.0))
        .then(pl.lit(6))
        # Tier 7: 80-100% EEAP threshold
        .when((eeap > 80.0) & (eeap <= 100.0))
        .then(pl.lit(7))
        # Ineligible: >100% EEAP threshold
        .otherwise(pl.lit(0))
    )
