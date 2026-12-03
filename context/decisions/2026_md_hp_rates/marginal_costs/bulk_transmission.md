# 2026 MD heat pump rates: bulk transmission marginal cost

What the 2026 Maryland heat pump rates project uses for the bulk transmission marginal cost (`bulk_tx`), and where each input comes from. The allocation formula is in [top_n_load_share_allocation.md](../../../methods/marginal_costs/top_n_load_share_allocation.md). The research behind these choices, including the PJM billing mechanics and the alternatives considered, is in [md_bulk_transmission.md](../../../methods/marginal_costs/md_bulk_transmission.md).

## Decision

| Choice          | Value                                                                                                                     |
| --------------- | ------------------------------------------------------------------------------------------------------------------------- |
| Annual cost     | PJM zonal Network Integration Transmission Service (NITS) rate, January and June rates blended by days in effect          |
| Allocation      | Top-N load-share, N = 150, full calendar year, no seasonal filter                                                         |
| Load curve      | PJM metered hourly load for the utility's transmission zone, unscaled                                                     |
| Dollar year     | 2025                                                                                                                      |
| Load year       | 2025 (`BULK_TX_LOAD_YEAR` in `rate_design/hp_rates/md/state.env`)                                                         |
| Output          | `s3://data.sb/switchbox/marginal_costs/md/bulk_tx/utility={utility}/year=2025/data.parquet`, column `bulk_tx_cost_enduse` |
| Utilities built | All ten Maryland slugs in the `bulk_tx` block of `allocation.yaml`; CAIRO runs currently use `bge`                        |

## Annual `$/kW-yr`: blended NITS rate

PJM posts one NITS rate per transmission zone under OATT Attachment H: the zonal annual transmission revenue requirement divided by the zone's network service peak load. Where a zone has two transmission owners, the posted rate already combines them (SMECO in PEPCO, ODEC in DPL). The NITS rate is an embedded average cost, not a long-run marginal cost. PJM does not publish a marginal transmission cost, so we use the NITS rate as an upper-bound proxy, following E3's 2025 Illinois avoided-cost study for ComEd ([E3 ICC-VDER report](https://www.ethree.com/wp-content/uploads/2025/01/ICC-VDER-Report-FINAL-2025-1-17.pdf), Section 6.1.2 and Table 8).

PJM updates the rate on January 1 and June 1 and bills it daily, so a constant 1 kW load pays the day-weighted blend over a calendar year:

$$C = \frac{d_{\text{Jan}} \, R_{\text{Jan}} + 214 \, R_{\text{Jun}}}{d_{\text{year}}}$$

with $d_{\text{Jan}} = 151$ and $d_{\text{year}} = 365$ in a non-leap year (152 and 366 in a leap year).

2025 rates, from PJM's [January 2025](https://www.pjm.com/-/media/DotCom/markets-ops/settlements/network-integration-trans-service-jan-2025.pdf) and [June 2025](https://www.pjm.com/-/media/DotCom/markets-ops/settlements/network-integration-trans-service-june-2025.pdf) NITS tables:

| Zone  | January 1 (`$/kW-yr`) | June 1 (`$/kW-yr`) | 2025 blend (`$/kW-yr`) |
| ----- | --------------------- | ------------------ | ---------------------- |
| BGE   | 55.851                | 59.070             | 57.738                 |
| PEPCO | 54.684                | 60.517             | 58.104                 |
| DPL   | 61.897                | 65.833             | 64.204                 |
| APS   | 25.052                | 25.052             | 25.052                 |

The rates are transcribed into `data/pjm/bulk_tx/nits/sources/nits_{year}.md` and generated into `data/pjm/bulk_tx/nits/nits_rates.csv` (`just -f data/pjm/bulk_tx/nits/Justfile convert`). The blend is computed at run time by `pjm_nits` in `utils/data_prep/marginal_costs/inputs/pjm.py`. The CSV holds 2021 through 2026. This project uses 2025.

## Hourly allocation: top-150 load-share

The annual cost goes on the 150 highest-load hours of the calendar year, each in proportion to its load. Every other hour is zero. With $T_{150}$ the 150 highest-load hours and $L_h$ the zone load in hour $h$:

$$MC_h = C \, \frac{L_h}{\sum_{k \in T_{150}} L_k} \quad \text{for } h \in T_{150}, \qquad MC_h = 0 \quad \text{otherwise}$$

The 8760 sums to $C$. N = 150 follows E3's choice for transmission and distribution capacity (Appendix C). We follow E3's Appendix C prose (load-share), not its Figure 42 (exceedance over a threshold). The two differ materially, as shown in [md_bulk_transmission.md](../../../methods/marginal_costs/md_bulk_transmission.md#e3s-figure-42-says-something-different--and-the-difference-is-not-small).

## Load curve: PJM zone load, unscaled

Load is PJM Data Miner `hrl_load_metered`, summed over each zone's load areas and stored as one series per utility:

```
s3://data.sb/pjm/hourly_demand/utilities/utility={utility}/year={year}/month={MM}/data.parquet
```

Pipeline: `data/pjm/hourly_demand/` (`fetch_pjm_zone_loads.py`, then `aggregate_pjm_utility_loads.py`). Every Maryland utility maps to exactly one zone (`data/pjm/zone_mapping/csv/pjm_utility_zone_mapping.csv`), so a utility's series is its full zone's series. The runner reads it with `pjm_hive_load`, which aligns it to the CAIRO 8760, interpolates gaps, and fills any remaining null with 0.

| Zone  | Data Miner code | Utilities                                       | Zone footprint                                        |
| ----- | --------------- | ----------------------------------------------- | ----------------------------------------------------- |
| BGE   | BC              | `bge`                                           | Maryland only                                         |
| PEPCO | PEP             | `pepco`, `smeco`                                | Maryland and the District of Columbia                 |
| DPL   | DPL             | `dpl`, `choptank`, `easton_muni`, `berlin_muni` | Maryland, Delaware, Virginia                          |
| APS   | AP              | `poted`, `somerset_rec`, `hagerstown_muni`      | Maryland, Pennsylvania, West Virginia, Virginia, Ohio |

Utilities that share a zone get identical 8760s.

No load is scaled down to a Maryland-only or residential-only share:

1. PJM bills every kW in a zone at the same NITS rate, wherever it is.
2. The hours that drive the zone's transmission cost are the zone's peak hours, not a state subset's.
3. Load-share weights do not change when the load is multiplied by a constant, so a flat share would not change the 8760.

## 2025 result

Checked against the S3 objects on 2026-12-02. Timestamps are hour-beginning. Winter is December through March.

| Utility | Sum (`$/kW-yr`) | Nonzero hours | Peak hour        | Peak `$/kWh` | Winter hours | Winter share of cost |
| ------- | --------------- | ------------- | ---------------- | ------------ | ------------ | -------------------- |
| `bge`   | 57.738          | 150           | 2025-06-23 18:00 | 0.428        | 27           | 18%                  |
| `pepco` | 58.104          | 150           | 2025-06-24 17:00 | 0.430        | 25           | 16%                  |
| `dpl`   | 64.204          | 150           | 2025-06-24 17:00 | 0.469        | 27           | 18%                  |
| `poted` | 25.052          | 150           | 2025-01-22 07:00 | 0.188        | 98           | 66%                  |

BGE, PEPCO, and DPL peak in summer, and most of their cost lands in June and July. APS (Potomac Edison) peaks in winter, and about two-thirds of its cost lands in winter hours, where heat pump heating load sits.

## Choices not taken

| Alternative                                           | Why not                                                                                                                         |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| N = 1, the single hour that sets PJM's NITS billing   | Unknown until after the year ends, and too sensitive to one extreme hour to inform rate design.                                 |
| N = 100 (the NY and RI distribution convention)       | No PJM-territory precedent. E3 uses 150 for transmission and distribution.                                                      |
| Restrict to the season of the zone's NSPL peak        | Inconsistent with departing from PJM's single-hour billing. E3 uses the full year.                                              |
| Exceedance weighting (E3 Figure 42)                   | Concentrates far more cost on the top few hours. We follow E3's Appendix C prose.                                               |
| Scale multi-state zones (APS, PEPCO, DPL) to Maryland | Answers a jurisdictional revenue question, not what an added kW costs. Understates the marginal cost a Maryland customer faces. |

## Where it is configured

- Config: the `bulk_tx` block of `rate_design/hp_rates/md/config/marginal_costs/allocation.yaml` (`method: top_n_load_share`, `n_hours: 150`, `from: pjm_nits`, `from: pjm_hive_load`).
- Recipe: `just -f rate_design/hp_rates/md/Justfile create-bulk-tx-mc-data <utility> 2025 [--upload]`, or `create-bulk-tx-mc-data-all` for every utility.
- Scenarios: `rate_design/hp_rates/md/config/scenarios/pipeline_bge.yaml` and `scenarios_bge.yaml` point `bulk_tx` at the `utility=bge/year=2025` object.

## Open items

- **2026 rates.** The January and June 2026 rates for all four zones are in `nits_rates.csv` (`sources/nits_2026.md`), but no 8760 uses them. Whether to move the dollar year to 2026 is undecided, and no 2026 hourly load is on S3.
