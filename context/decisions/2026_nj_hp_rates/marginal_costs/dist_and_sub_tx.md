# 2026 NJ heat pump rates: distribution and sub-transmission marginal cost

What the 2026 New Jersey heat pump rates project uses for PSE&G's distribution and sub-transmission cost (`dist_and_sub_tx`), and why. Decided 2026-12-22 (issue #698, RDP-356).

**This value is an embedded cost, not a marginal cost.** It is what PSE&G's existing bulk distribution plant costs each year, divided by the residential peak it serves. It is used as an **upper bound** on the marginal cost, because no public marginal value for PSE&G or any New Jersey utility was found.

## Decision

| Choice      | Value                                                                                                                                                                                        |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Annual cost | `$68.98/kW-yr` in 2022 dollars: PSE&G's residential System Delivery revenue requirement divided by the residential coincident peak                                                           |
| Cost type   | Embedded (average cost of existing plant), used as an upper bound on the marginal cost                                                                                                       |
| Grid levels | Distribution substations and switching stations, 78.9% of the 26 kV sub-transmission circuits, 50% of the primary circuits                                                                   |
| Dollar year | 2022 as filed. The allocator inflates it with CPI to the run year: `$75.90/kW-yr` for 2025 (factor 1.1002, CPI snapshot 20261009)                                                            |
| Table       | `rate_design/hp_rates/nj/config/marginal_costs/nj_marginal_costs_2025.csv`, row `pseg,68.98,2022`, column `sub_tx_and_dist_mc_kw_yr`                                                         |
| Allocation  | KDE probability of peak (`pop_kde`) on month × day-type × hour cells, fitted on 2021–2025 load, the same as bulk transmission                                                                |
| Load curve  | PJM metered hourly load for transmission zone `PS` (PSEG), unscaled, local standard time, the same as bulk transmission                                                                      |
| Output      | `s3://data.sb/switchbox/marginal_costs_v2/nj/dist_and_sub_tx/utility=pseg/year=2025/data.parquet`, column `mc_total_per_kwh`, timestamps zone-aware `EST`. Not uploaded yet (see Open items) |
| Utility     | `pseg` only                                                                                                                                                                                  |

## Where the number comes from

PSE&G's electric cost of service study, filed with its 2023 base rate case (NJ BPU Docket No. ER23120924) as Exhibit P-9E, the direct testimony of Stephen Swetz, December 29, 2023 [1]. The study covers calendar year 2022.

The study splits distribution costs into six segments. **System Delivery** is "the portion of the distribution system facilities that is electrically farthest from individual customers," made up of (PDF pp. 31–32):

- switching stations and substations (the distribution portions only),
- 78.9% of the 26 kV circuits, including poles, conductors and devices, and
- 50% of the primary circuits, including poles, conductors and devices.

PSE&G allocates these costs to rate classes "based on the classes' contribution to the system CP, because the CP criteria is used as the planning criteria for this type of investment" (PDF p. 32). The other half of the primary circuits, line transformers, secondary lines and services are in the Local Delivery segment, allocated on the sum of customers' individual peaks. They are not in this value.

The two inputs are printed in the residential EV cost of service study in the same exhibit:

| Input                                               | Value                                          | Where                                                                |
| --------------------------------------------------- | ---------------------------------------------- | -------------------------------------------------------------------- |
| RS System Delivery revenue requirement (2022 study) | `$300,953,037`                                 | PDF p. 53, lines 4–7; PDF p. 404; Schedule SS-E8 line 1 (PDF p. 225) |
| RS weather-normalized coincident peak               | `4,362,852 kW`                                 | PDF p. 53, line 7; PDF p. 404                                        |
| System peak used                                    | 10,147,020 kW, Tuesday, August 9, 2022, 4–5 pm | PDF p. 52, lines 19–21; PDF p. 404                                   |

`$300,953,037 / 4,362,852 kW = $68.98/kW-yr`.

Because the study allocates System Delivery on coincident peak, the classes that pay it pay roughly the same per kW of coincident peak (LPL-Secondary works out to `$65.16`). Rate Schedule RS (2,000,647 customers) is the residential class the heat pump rates are designed for, so its ratio is used.

## Why this is an embedded cost, not a marginal cost

A marginal cost is what it costs to serve one more kW of peak load: the new or upgraded equipment that kW brings forward, per year. An embedded cost is what the equipment already in service costs each year. The System Delivery revenue requirement is the second. It is the annual return on, and depreciation of, the existing substations and circuits, plus their taxes and operating costs, whenever and for whatever reason they were built. Dividing it by the peak spreads the cost of the whole existing system over every kW of peak, so it is an average cost per kW.

## Why it works as an upper bound

1. **Most existing plant cost does not change when load is added.** Substations and circuits already in service are paid for whether peak load rises or not. Much of the plant was also built for reasons other than load growth: replacing aging equipment, reliability, storm hardening and relocations. An average over all of it charges new load for costs it did not cause.
2. **Added load often needs no new equipment.** Where a substation or feeder has spare capacity, an added kW costs nothing in new capacity until the equipment is full. A marginal cost averages these zero-cost locations with the constrained ones. The embedded cost treats every kW as if it used a full share of built capacity.
3. **Every marginal value found is lower.** All are for other utilities or a narrower scope, but none comes close:

| Value                                                             | `$/kW-yr` | Dollar year | Type                               |
| ----------------------------------------------------------------- | --------- | ----------- | ---------------------------------- |
| PSE&G System Delivery per RS coincident-peak kW (this value)      | `68.98`   | 2022        | Embedded                           |
| PECO distribution deferral value, Pennsylvania study [2]          | `49.87`   | 2026        | Marginal (feeders and substations) |
| BGE, Maryland (`md_marginal_costs_2025.csv`)                      | `32.00`   | 2022        | Marginal (avoided cost)            |
| Pepco, Maryland (`md_marginal_costs_2025.csv`)                    | `26.00`   | 2022        | Marginal (avoided cost)            |
| Eversource, Connecticut (`ct_marginal_costs_2025.csv`)            | `21.22`   | 2026        | Marginal                           |
| PSE&G System Reinforcements ÷ system peak (see Choices not taken) | about `3` | 2023–24     | Diluted marginal                   |

**One caveat.** Embedded cost is on depreciated book value in historical dollars, while new equipment is bought at today's prices. On a part of the system that is full, one new kW can cost more than the book average. So the value is an upper bound for the system as a whole, not for every location. Points 1 to 3 suggest the system-wide average is well above the marginal cost.

**What it does to the Bill Alignment Test.** The value is built so that, at the 2022 residential coincident peak, it would recover all of the residential System Delivery cost. Used as a marginal cost, it moves that cost out of the residual and onto the hours that drive the peak. Load that adds to the peak, such as heat pump load, is charged more than a true marginal cost would charge. Cross-subsidy results should be read with that in mind.

## Status of the study

PSE&G's study is the company's filing, not a Board finding. The case settled, and the stipulation says the rate design "does not indicate any party's agreement to the functionalization, classification, and allocation of costs or to the Company's COSS methodology" (paragraph 38, PDF p. 34) [3]. PSE&G must file a new cost of service study with its next base rate case. Its segment definitions and the System Delivery revenue requirement are the most recent PSE&G-specific numbers for these grid levels.

## Load curve: PJM zone load, unscaled

The load is the bulk transmission load: PJM metered hourly load for zone `PS`, 2021 through 2025, at `s3://data.sb/pjm/hourly_demand/utilities/utility=pseg/` ([bulk_transmission.md](bulk_transmission.md) has the fetch, the completeness check and the peaks). Decided 2026-12-22.

**Why total zone load:**

1. **It is the peak the value is defined on.** `$68.98` divides by the residential contribution to PSE&G's all-class system peak, 10,147 MW on August 9, 2022, 4–5 pm. That is the PJM `PS` zone peak for 2022, in the same hour.
2. **Nearly every class uses the equipment.** System Delivery cost is paid by every class except the transmission-voltage one (Schedule SS-E8, PDF p. 225) [1]:

| Class                             | System Delivery cost | Share | In BGS RSCP-eligible load?  |
| --------------------------------- | -------------------- | ----- | --------------------------- |
| RS, RHS, RLM (residential) and HS | `$305.5M`            | 47.2% | Yes                         |
| GLP (small commercial)            | `$156.7M`            | 24.2% | Yes                         |
| LPL-S (secondary)                 | `$126.8M`            | 19.6% | Only customers under 500 kW |
| LPL-P (primary)                   | `$33.2M`             | 5.1%  | No                          |
| HTS-Sub (26 kV)                   | `$25.5M`             | 3.9%  | No                          |
| HTS-HV (transmission voltage)     | `$0`                 | 0%    | No                          |

HTS-HV is 26 customers and 1.7% of delivered kWh (Schedule SS-E5, PDF p. 161). "Because customers on Rate Schedule HTS-High Voltage are served directly from transmission facilities, there are no System Delivery revenue requirements" (PDF pp. 51–52).

3. **It follows cost allocation practice.** A distribution allocator includes the loads of every customer who uses the equipment and leaves out only customers served at transmission voltage (NARUC manual, p. 97 [7]; RAP manual, PDF pp. 64 and 144 [8]). California's avoided cost calculator allocates distribution capacity cost on distribution load by area and transmission cost on system load (sections 9.3 and 10.5) [9].

**It is a proxy.** PSE&G allocates substations and primary circuits on the coincident peak at primary lines (8,789 MW; HTS-Sub and HTS-HV excluded) and the 26 kV facilities on switching-station load (2,437 MW; HTS-Sub included) (Schedule SS-E5, PDF pp. 160–161). At the 2022 peak hour, total retail load (10,091 MW) is roughly 7 to 15% above the load on substations and primary circuits, and RSCP-eligible load (8,234 MW) is roughly 6 to 12% below it; the range depends on whether the study's peaks include line losses, which it does not say. So total load is not closer in size for that equipment. It is chosen for the three reasons above, and it is the closer of the two for the 26 kV facilities. Real studies use each substation's or feeder's own load, and no public PSE&G feeder or substation load data was found.

## Hourly allocation: KDE probability of peak, 2021–2025

The same method, load years and day types as bulk transmission ([bulk_transmission.md](bulk_transmission.md); formula in [probability_of_peak_kde.md](../../../methods/marginal_costs/probability_of_peak_kde.md)). The weights are therefore identical to bulk transmission's, and only the annual cost differs. PSE&G plans System Delivery on the summer coincident peak and recovers the residential System Delivery charge in summer on-peak hours only [1], which fits an allocation with no winter share.

**Result (2025), from a local run on 2026-12-22, not uploaded.** Timestamps are hour-beginning `EST`.

| Measure                   | Value                                   |
| ------------------------- | --------------------------------------- |
| Sum                       | `$75.8952/kW-yr`                        |
| Hours with a nonzero cost | 2,019                                   |
| Highest hour              | `$0.196/kWh` (July weekdays, 16:00 EST) |
| Winter (Dec–Mar) share    | 0%                                      |
| Share in 11:00–19:59 EST  | 91%                                     |

| Month      | May  | Jun   | Jul   | Aug   | Sep  |
| ---------- | ---- | ----- | ----- | ----- | ---- |
| Share      | 0.6% | 20.6% | 49.3% | 24.7% | 4.8% |
| Cost hours | 239  | 480   | 469   | 477   | 354  |

- Config: the `dist_and_sub_tx` block of `rate_design/hp_rates/nj/config/marginal_costs/allocation.yaml` (`method: pop_kde`, `from: mc_table`, `from: pjm_hive_load` with `history_years: [2021, 2022, 2023, 2024, 2025]`, `output_tz: standard`).
- Recipe: `just -f rate_design/hp_rates/nj/Justfile create-mc-data dist_and_sub_tx pseg 2025 "" --upload`. `history_years` is fixed, so run it for 2025 only.
- Manifest key `pop_kde_pjm_utility_hist2021to2025_cal2025_2025usd`, method `pop_kde`.

## Choices not taken

| Alternative                                                                                | Why not                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| PECO's distribution deferral value, `$49.87/kW-yr` (2026 dollars), Pennsylvania study [2]  | A real marginal value: summer `$39.61` plus winter `$10.26`, adopted in the Pennsylvania 2026 TRC Final Order (M-2024-3048998). Not chosen because it is another utility's system. It also covers feeders and substations only, not sub-transmission lines, and the study says its cost projections are "not recommended for rate cases." The other Pennsylvania utilities range from `$43` to `$60`.                                                                                                                                                                                |
| PSE&G System Reinforcements spending ÷ system peak, about `$3/kW-yr`                       | `$277.6M` of capital in the June 2023–May 2024 test year [4] times an assumed 11% carrying charge, over the 10,152 MW zone peak. It spreads load-growth spending over every MW of peak, not only the new MW that caused it (the dilution of New York's FLIC method). The carrying charge is assumed, and the share of that budget driven by load growth is unknown.                                                                                                                                                                                                                  |
| A New Jersey utility's own avoided distribution value                                      | None is public. ACE and JCP&L filed their Triennium 2 benefit-cost inputs as confidential. PSE&G reports only lifetime dollars from a bill-based method. BPU Staff used utility estimates in its August 2026 storage straw proposal (p. 24) without printing them [5].                                                                                                                                                                                                                                                                                                               |
| The demand part of System Delivery under BPU Staff's method, `$31.88/kW-yr` (2022 dollars) | PSE&G must also file a study on BPU Staff's method, which splits System Delivery between demand and energy (Schedule SS-E15, PDF p. 391) [1]. Its RS demand part is `$139,066,006`, over the same 4,362,852 kW. Still an embedded cost, and lower only because Staff's method assigns the other `$133,932,620` on kWh. PSE&G disputes the method (PDF pp. 80–81), and the settlement agreed to no cost allocation method [3].                                                                                                                                                        |
| BGS RSCP-eligible hourly load as the load curve                                            | Total retail load less CIEP-eligible load, from the BGS auction data room [6]. A supply-pricing group, not a grid level: it leaves out all LPL-P and HTS-Sub customers and LPL-S customers of 500 kW or more, who use and pay for System Delivery, along with HTS-HV. It is roughly 6 to 12% below the load on substations and primary circuits. It is about 82% of PSE&G load at the system peak, peaks in the same hour as total retail load in each year from 2021 to 2025, and shares 93 to 98 of the top 100 hours, so it would change the result little. Needs a new pipeline. |
| Top-100 load-share on one year (the Maryland distribution method)                          | Not chosen: it uses one year's 100 highest hours. `pop_kde` uses all five years of load and matches bulk transmission.                                                                                                                                                                                                                                                                                                                                                                                                                                                               |

## Open items

- **Upload and wiring.** The 8760 has not been uploaded. The upload needs the commit that adds the `pop_kde` manifest key for `dist_and_sub_tx` to be pushed and tagged. After that, point `dist_and_sub_tx` in `rate_design/hp_rates/nj/config/scenarios/pipeline_pseg.yaml` at the file; it is still a zero-filled placeholder.
- **A true marginal value.** PSE&G's own avoided distribution value may appear in its Triennium 3 energy efficiency filing; the BPU straw proposal lets utilities use "utility-specific distribution values." The utilities' Proactive System Upgrade Plans may give project costs and MW for a forward-looking calculation. Neither was checked.

## Sources

1. PSE&G, [Direct Testimony of Stephen Swetz (P-9E), electric cost of service and rate design](https://pub.switch.box/swetz_DocketER23120924Direct_2023), December 29, 2023, NJ BPU Docket No. ER23120924 ([BPU copy](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1324632)). Page numbers are PDF pages.
2. Demand Side Analytics for the Pennsylvania Statewide Evaluator, [Avoided Cost of Transmission and Distribution Capacity Study](https://www.puc.pa.gov/pcdocs/1855615.pdf), July 2024. PECO values in Table 1.
3. NJ BPU Docket No. ER23120924, [Stipulation of Settlement](https://pub.switch.box/pseg_DocketER23120924Stipulation_2024), 2024, paragraph 38.
4. PSE&G, [Direct Panel Testimony of Michael A. Schmid and Ricardo G. Fonseca (P-3)](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1324637), December 29, 2023, NJ BPU Docket No. ER23120924.
5. NJ BPU Staff, [Garden State Energy Storage Program Phase 2 Block 1 straw proposal](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1434747), August 2026, p. 24.
6. NERA for the New Jersey EDCs, [Description of EDC Data and Documents in the Monthly Data Portion of the BGS Auction Data Room](https://nera-content-media.s3.us-east-1.amazonaws.com/bgs/Data_20_Descriptions_20_20_Updated_20_Monthly_20_Data_17_20_FEB_202026_3f671b0e90.pdf), February 17, 2026, CIEP threshold table.
7. NARUC, Electric Utility Cost Allocation Manual, January 1992, p. 97, as reproduced in [Exhibit SJB-3, South Dakota PUC Docket EL14-026](https://puc.sd.gov/commission/dockets/electric/2014/EL14-026/sb3exhibit.pdf).
8. Regulatory Assistance Project, [Electric Cost Allocation for a New Era: A Manual](https://www.raponline.org/wp-content/uploads/2023/09/rap-lazar-chernick-marcus-lebel-electric-cost-allocation-new-era-2020-january.pdf), January 2020.
9. E3 for the California PUC, [2021 Distributed Energy Resources Avoided Cost Calculator Documentation](https://www.cpuc.ca.gov/-/media/cpuc-website/divisions/energy-division/documents/demand-side-management/acc-models-latest-version/2021-acc-documentation-v1b.pdf).
