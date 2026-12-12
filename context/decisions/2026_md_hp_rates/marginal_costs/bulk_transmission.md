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

**BGE and Pepco use the same method.** Each takes its own zone's published NITS rates and blends them by days in effect, so the transmission values are BGE `$57.74` and Pepco `$58.10` (2025). They are close but separate rates, not one number reused. This is the transmission half of the 2026-12-10 decision to use separate transmission and distribution values instead of EmPOWER Maryland's pooled number; distribution is documented elsewhere. Pepco's load series is the PJM `PEP` transmission-zone load (`utility=pepco` under `hourly_demand/utilities/`), the same kind of series BGE uses (its `BC` zone), decided 2026-12-11. It includes SMECO, which matches the zonal NITS rate that includes SMECO's revenue requirement. Pepco distribution uses the `PEPCO` load area instead, which drops SMECO. Both are upper bounds. The PEPCO zone rate covers Pepco and SMECO, and the zone load includes Pepco DC, which PJM does not split out.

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

## Zone-aware export (BGE, Pepco)

The canonical files above have naive timestamps on the daylight-saving clock. The same single-year allocation is also written zone-aware in local standard time (`EST`), under the `marginal_costs_v2/` prefix that holds zone-aware marginal costs. Hours and dollars are identical to the canonical file (checked 2026-12-11 on every hour present in both: same sums, 150 nonzero hours, zero difference); only the clock label differs, so the summer peak reads one hour earlier. The load is converted to standard time before the top hours are ranked (`history_years: [2025]` in `pjm_hive_load`), so the manifest records `load_tz: EST` alongside the canonical key `pjm_nits_pcaf_150h_load2025`. The alternative is pinned to 2025: run for another year it stops with an annual-sum error instead of writing a file.

- Config: `alternatives.top150_2025` under `bulk_tx` in `allocation.yaml` (`method: top_n_load_share`, `history_years: [2025]`, `output_tz: standard`).
- Recipe: `just -f rate_design/hp_rates/md/Justfile create-mc-data bulk_tx <utility> 2025 top150_2025 [--upload]`.
- Output: `s3://data.sb/switchbox/marginal_costs_v2/md/bulk_tx/utility={bge,pepco}/year=2025/data.parquet`, uploaded from tag `mc/f722ddf2bb69` (data unchanged from the first upload at `mc/e2060e0135e5`; the manifest is append-only, so both entries are there).

## Variant: 3-year top-150 by cell (BGE, Pepco)

Considered and rejected for the 2026 MD report (RDP-302). It stays in the repo as an unused alternative and no scenario points at it. It keeps the 2025 NITS blend and E3's top-150 rule, but weights hours by the top 150 of each of 2023, 2024 and 2025 instead of 2025 alone, so one year's weather sets less of the shape. Years cannot be averaged date by date (weekdays and holidays move), so each year's top-150 load shares are summed into month × day-type × hour cells, the cells are averaged with each year counting one third, and the result is spread over the 2025 calendar. Formula: [top_n_pop_allocation.md](../../../methods/marginal_costs/top_n_pop_allocation.md).

Loads are converted to local standard time before the hours are labelled. The canonical file above ranks hours on daylight-saving clock time, so its summer peak hours sit one hour later.

| Utility | File                          | `$/kW-yr` | Nonzero hours | Peak `$/kWh` | Winter (Dec–Mar) share | Largest months                     |
| ------- | ----------------------------- | --------- | ------------- | ------------ | ---------------------- | ---------------------------------- |
| `bge`   | canonical (2025, exact hours) | 57.738    | 150           | 0.428        | 18%                    | Jul 43%, Jun 33%, Jan 18%          |
| `bge`   | new method, 2025 only         | 57.738    | 892           | 0.159        | 18%                    | Jul 43%, Jun 33%, Jan 18%          |
| `bge`   | **variant, 2023–2025**        | 57.738    | 1,427         | 0.195        | 6%                     | Jul 51%, Jun 16%, Aug 16%, Sep 10% |
| `pepco` | canonical (2025, exact hours) | 58.104    | 150           | 0.430        | 16%                    | Jul 50%, Jun 33%, Jan 15%          |
| `pepco` | new method, 2025 only         | 58.104    | 798           | 0.196        | 16%                    | Jul 50%, Jun 33%, Jan 15%          |
| `pepco` | **variant, 2023–2025**        | 58.104    | 1,376         | 0.220        | 6%                     | Jul 53%, Jun 16%, Aug 15%, Sep 9%  |

The "2025 only" rows separate the two effects. Spreading top hours over their cells, together with the move to standard time, makes the cost flatter (several hundred hours instead of 150) but leaves the monthly split unchanged. Averaging years changes the split: January 2025's cold snap held about 18% of the cost; 2023 and 2024 had no winter top hours, so winter falls to about 6%.

- Config: `alternatives.top150_hist3yr` under `bulk_tx` in `rate_design/hp_rates/md/config/marginal_costs/allocation.yaml` (`method: top_n_pop`, `history_years: [2023, 2024, 2025]`, `output_tz: standard`).
- Recipe: `just -f rate_design/hp_rates/md/Justfile create-mc-data bulk_tx <utility> 2025 top150_hist3yr [--upload]`.
- Output: `s3://data.sb/switchbox/marginal_costs_v2/md/bulk_tx_top150_hist3yr/utility={bge,pepco}/year=2025/data.parquet`, column `bulk_tx_cost_enduse`, timestamps zone-aware `EST`. Manifest key `pjm_nits_top150_pop_hist2023to2025_nits2025`.

**Why rejected (decided 2026-12-10).** The report keeps the canonical single-year 2025 allocation, the E3 approach, because the report is due in the second week of January and there is no time to keep developing the method. What matters most here is the winter/summer split, which should track the share of constrained feeders that peak in winter. BGE's data puts that near 40%. The canonical files give about 16–18% winter, the closest of the options tried; the 3-year variant gives about 6%, which moves the wrong way. The canonical split is close for the wrong reasons (one cold snap in January 2025), so it is not the default for other jurisdictions.

## Choices not taken

| Alternative                                           | Why not                                                                                                                         |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| N = 1, the single hour that sets PJM's NITS billing   | Unknown until after the year ends, and too sensitive to one extreme hour to inform rate design.                                 |
| N = 100 (the NY and RI distribution convention)       | No PJM-territory precedent. E3 uses 150 for transmission and distribution.                                                      |
| Restrict to the season of the zone's NSPL peak        | Inconsistent with departing from PJM's single-hour billing. E3 uses the full year.                                              |
| Exceedance weighting (E3 Figure 42)                   | Concentrates far more cost on the top few hours. We follow E3's Appendix C prose.                                               |
| 3-year top-150 by cell (variant above)                | Cuts winter share to about 6% against roughly 40% of constrained BGE feeders peaking in winter. Wrong direction.                |
| Scale multi-state zones (APS, PEPCO, DPL) to Maryland | Answers a jurisdictional revenue question, not what an added kW costs. Understates the marginal cost a Maryland customer faces. |

## Where it is configured

- Config: the `bulk_tx` block of `rate_design/hp_rates/md/config/marginal_costs/allocation.yaml` (`method: top_n_load_share`, `n_hours: 150`, `from: pjm_nits`, `from: pjm_hive_load`).
- Recipe: `just -f rate_design/hp_rates/md/Justfile create-bulk-tx-mc-data <utility> 2025 [--upload]`, or `create-bulk-tx-mc-data-all` for every utility.
- Scenarios: `rate_design/hp_rates/md/config/scenarios/pipeline_bge.yaml` and `scenarios_bge.yaml` point `bulk_tx` at the canonical naive `utility=bge/year=2025` object. No scenario reads the `marginal_costs_v2/` files yet, and there are no Pepco scenarios yet.

## Open items

- **Weather adjustment.** Whether to weather-adjust the 2025 load, as E3 did, came up on 2026-12-10 and was not decided. The files use 2025 metered load as is.
- **Winter-peaking feeders.** The winter share is judged against the share of constrained feeders and substations that peak in winter (about 40% in BGE's data). Pepco has not been asked for this; the longer-term plan is to ask every utility for those counts and customer numbers.
- **2026 rates.** The January and June 2026 rates for all four zones are in `nits_rates.csv` (`sources/nits_2026.md`), but no 8760 uses them. Whether to move the dollar year to 2026 is undecided, and no 2026 hourly load is on S3.
