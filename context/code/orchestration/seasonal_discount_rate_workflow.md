# Seasonal Discount Rate Workflow

## Purpose

Build the HP seasonal electric tariff used in runs 5–8: a flat 2-period rate
(summer + winter) whose winter discount eliminates the HP subclass
cross-subsidy measured in runs 1–2. Inputs:

- CAIRO run outputs from run 1 (delivery) or run 2 (delivery + supply)
- ResStock hourly electric loads
- BAT cross-subsidy metric (default: `BAT_percustomer`)
- The calibrated base tariff JSON (`<utility>_<base_tariff_pattern>_calibrated.json`
  or `..._supply_calibrated.json`), for the fixed charge

Runs 1–4 use the utility's actual rate structure (tiered, seasonal, TOU) so the
cross-subsidy is measured under realistic rates. The HP seasonal rate then
deliberately flattens that structure: it is a "simple flat rate with a winter
discount", not a structure-preserving variant of the default tariff.

## Winter Definition

Winter months come from `winter_months` in
`rate_design/hp_rates/<state>/config/periods/<utility>.yaml`. If the file is
missing, the default is `DEFAULT_SEASONAL_DISCOUNT_WINTER_MONTHS` in
`utils/pre/season_config.py` (October through March).

## Core Formula (HP subclass only)

Implemented in `compute_subclass_seasonal_discount_inputs`
(`utils/mid/compute_subclass_rr.py`). All sums are weighted by
`customer_metadata.weight` over HP buildings.

$$
Rev_{energy} = \sum_{i \in HP} w_i \left( Bill^{annual}_i - 12 \cdot FC \right)
$$

$$
\overline{r} = \frac{Rev_{energy}}{kWh_{summer} + kWh_{winter}}
\qquad
d_{winter} = \frac{CS^{HP}}{kWh_{winter}}
$$

$$
r_{summer} = \overline{r}
\qquad
r_{winter} = \overline{r} - d_{winter}
$$

Where:

- $Bill^{annual}_i$ is the `Annual` row of the run's electric bills, the same
  bills that produced the subclass revenue requirement.
- $FC$ is `fixedchargefirstmeter` from the calibrated base tariff JSON. CAIRO
  calibration only scales volumetric rates, so the calibrated and pre-calibrated
  fixed charges are identical.
- $CS^{HP}$ is the HP total of the chosen BAT column from
  `cross_subsidization/cross_subsidization_BAT_values.csv`.
- $kWh$ is weighted grid consumption from ResStock loads
  (`grid_consumption_expr`, i.e. total load net of PV, floored at zero), split by
  winter months. Summer kWh is annual minus winter.

The function raises if winter or summer kWh is zero or if $r_{winter} < 0$.

For a flat base tariff, $\overline{r}$ equals the flat rate, so this reduces to
`winter_rate = flat_rate - CS / winter_kwh`. For a structured base tariff it
produces a flat starting point, which is why the default tariff's own rates are
not read directly: picking one period/tier entry from a multi-rate tariff would
give an arbitrary rate.

### Revenue neutrality

Under the seasonal tariff, aggregate weighted HP revenue is

$$
\begin{aligned}
Rev_{HP} &= 12 \cdot FC \cdot N + r_{summer} \cdot kWh_{summer} + r_{winter} \cdot kWh_{winter} \\
&= 12 \cdot FC \cdot N + \overline{r} \cdot (kWh_{summer} + kWh_{winter}) - CS^{HP} \\
&= 12 \cdot FC \cdot N + Rev_{energy} - CS^{HP} \\
&= TotalBills_{HP} - CS^{HP} = RR_{HP}
\end{aligned}
$$

where $N$ is the weighted HP customer count. So the pre-calibrated tariff is
subclass revenue neutral by construction, and `rate_unity` for the HP key at
CAIRO precalc should be 1.0 up to floating-point precision. The non-HP key is
calibrated independently to $RR_{total} - RR_{HP}$ and is not touched here.

### Known caveats

- **Fixed charge is a single scalar.** True for all current tariffs; seasonal
  fixed charges would need per-month values.
- **Fixed-charge cross-subsidy.** `BAT_percustomer` measures total-bill
  cross-subsidy, but only energy rates are discounted. Any fixed-charge residual
  is small and absorbed by CAIRO precalc.
- **Minimum bills.** If `mincharge > 0` and an HP building hits the floor in
  winter, its revenue stays at the floor. Low severity because HP customers have
  high winter consumption.
- **Policy presentation.** The HP key gets a flat seasonal rate while the non-HP
  key may keep a structured default tariff. CAIRO calibrates each key
  independently, so this is not a model inconsistency, but the HP rate looks
  simpler than a real filing.

## CLI / Justfile Flow

`run-5` and `run-6` in `rate_design/hp_rates/Justfile` chain both steps, using
run 1 and run 2 outputs respectively:

1. Compute inputs (writes `seasonal_discount_rate_inputs_has_hp_true.csv` to the
   run directory; script: `utils/mid/compute_seasonal_discount_inputs.py`):

```bash
just compute-seasonal-discount-inputs <run_dir> <resstock_base> <state> <upgrade> \
  BAT_percustomer "" <path_tariffs_electric>/<utility>_<pattern>_calibrated.json has_hp true
```

2. Create the tariff JSON (script: `utils/mid/create_seasonal_discount_tariff.py`):

```bash
just create-seasonal-discount-tariff \
  <path_tariffs_electric>/<utility>_<pattern>_calibrated.json \
  <run_dir>/seasonal_discount_rate_inputs_has_hp_true.csv \
  <utility>_hp_seasonal \
  <path_tariffs_electric>/<utility>_hp_seasonal.json
```

The calibrated base tariff is produced earlier by `copy-calibrated-tariff-from-run`
(runs 3 and 4), which converts `<run_dir>/tariff_final_config.json` from CAIRO's
internal format back to URDB `items[0]` format.

## Seasonal Inputs CSV

`seasonal_discount_rate_inputs_<group_col>_<subclass>.csv` columns:

- `subclass`, `group_col`, `cross_subsidy_col`
- `equivalent_flat_rate`, `winter_discount`
- `summer_rate`, `winter_rate`, `winter_rate_raw`
- `total_cross_subsidy`, `annual_energy_rev`
- `winter_kwh`, `summer_kwh`, `annual_kwh`
- `winter_months` (comma-separated)

`create_seasonal_discount_tariff.py` reads `summer_rate` and `winter_rate`
(falling back to the legacy `winter_rate_hp` column).
