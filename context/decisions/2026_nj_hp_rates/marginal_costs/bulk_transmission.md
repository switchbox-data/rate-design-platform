# 2026 NJ heat pump rates: bulk transmission marginal cost

What the 2026 New Jersey heat pump rates project uses for PSE&G's bulk transmission marginal cost (`bulk_tx`), and where each input comes from. It follows the Maryland method ([2026 MD bulk transmission](../../2026_md_hp_rates/marginal_costs/bulk_transmission.md)) wherever this document does not say otherwise. The hourly allocation is not decided yet (see [Open items](#open-items)).

## Decision

| Choice      | Value                                                                                                           |
| ----------- | --------------------------------------------------------------------------------------------------------------- |
| Annual cost | PJM's posted 2025 Network Integration Transmission Service (NITS) rate for the PSEG zone: `$176.709/kW-yr`      |
| Load curve  | PJM metered hourly load for transmission zone `PS` (PSEG), unscaled                                             |
| Dollar year | 2025                                                                                                            |
| Allocation  | Not decided                                                                                                     |
| Output      | Not built. No 8760 exists yet                                                                                   |
| Utility     | `pseg` only. Rockland Electric (RECO) is a separate PJM zone with its own rate and is not part of this project. |

## Annual `$/kW-yr`: posted NITS rate

PJM posts one NITS rate per transmission zone: the zone's annual transmission revenue requirement divided by its network service peak load. PSE&G is the PSEG zone's only transmission owner. PJM's January 2025 [1] and June 2025 [2] rate sheets both print an annual revenue requirement of $1,793,896,540 and a rate of `$176,708.98/MW-yr`. The rate did not change on June 1, so the day-weighted 2025 blend that the platform computes is the same`$176.709/kW-yr`.

The NITS rate is the average cost of the existing transmission system, not the cost of serving one more kW. It is used as a proxy for the marginal cost, as in Maryland.

**Why this value:**

1. **No published marginal value was found.** The search covered BPU, PSE&G, PJM and consultant sources. That means none was found, not that none exists.
2. **The BPU uses NITS rates for avoided transmission cost.** The Triennium 2 New Jersey Cost Test applies each utility's most recent NITS rate (p. 12) [3]. The proposed 2025 cost test lists PSEG at `$180.90/kW-yr`, PJM's January 2024 posted rate (Table 5, p. 17) [4]; `$176.71` is the 2025 equivalent. Both are for screening energy efficiency programs, not rate design, and the 2025 test is a proposal: in July 2026 the Board extended the current programs through June 2028 and deferred the next framework [5].
3. **It is the Maryland method.** BGE and Pepco use their zones' posted NITS rates.

**How it compares.** PSEG's rate is far above its neighbors' in the same June 2025 sheet [2]: Atlantic City Electric `$83.67`, BGE `$59.07`, Rockland Electric `$53.77`, JCP&L `$39.84`, PECO `$25.63/kW-yr`. The difference more likely reflects past transmission spending than the cost of serving new load.

## Load curve: PJM zone load, unscaled

PJM Data Miner 2 `hrl_load_metered`. Data Miner's zone code for PSEG is `PS`, and the zone has one load area, also `PS`, so the zone series and the load-area series are identical. As in Maryland, the load is not scaled to a residential share: PJM bills every kW in the zone at the same NITS rate, and the zone's own peak hours are the ones that drive its transmission cost.

Fetched for 2021 through 2025 and uploaded on 2026-12-22:

```
s3://data.sb/pjm/hourly_demand/zones/zone=PS/year={year}/month={MM}/data.parquet
s3://data.sb/pjm/hourly_demand/load_areas/load_area=PS/year={year}/month={MM}/data.parquet
s3://data.sb/pjm/hourly_demand/utilities/utility=pseg/year={year}/month={MM}/data.parquet
s3://data.sb/pjm/hourly_demand/utilities_by_load_area/utility=pseg/year={year}/month={MM}/data.parquet
```

Every year is complete (8,760 hours, 8,784 in 2024), with no gaps and no hours flagged as bad. The 2024 peak, 10,151.7 MW on July 16, 2024, hour ending 18, is exactly PJM's published network service peak load for PSEG for 2025 billing [6].

| Year | Peak (MW) | Months of the 150 highest hours | Highest winter hour (Dec–Mar) as share of peak | Rank of highest winter hour |
| ---- | --------- | ------------------------------- | ---------------------------------------------- | --------------------------- |
| 2021 | 10,064    | Jun–Aug                         | 62%                                            | 968                         |
| 2022 | 10,147    | May, Jul, Aug                   | 63%                                            | 876                         |
| 2023 | 9,561     | Jul–Sep                         | 66%                                            | 670                         |
| 2024 | 10,152    | Jun–Aug                         | 63%                                            | 832                         |
| 2025 | 10,229    | Jun–Aug                         | 66%                                            | 543                         |

The zone peaks in summer in every year. Ranked hours are on the clock time of the stored timestamps (America/New_York).

## Choices not taken

| Alternative                                                  | Why not                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| PSE&G's net NITS rate, `$155.21/kW-yr`                       | Printed in PSE&G's tariff from May 1, 2025 [7]. It removes the regional (Schedule 12) project costs in the zone's revenue requirement and adds back PSE&G customers' share of regional projects, so it better measures what PSE&G customers pay. Not used because the BPU's proposed cost test and the Maryland work use the posted rate. The 2025 derivation was not found, only the 2026 one [8]. |
| NJ 2019 Energy Master Plan interface cost, about `$78/kW-yr` | The plan's model assumed the New Jersey–PJM transfer limit could be doubled at `$1,040/kW` (Section 4.3) [9]; annualized over 40 years at 7%. The only New Jersey incremental transmission cost found, but the source gives no origin or dollar year, and it covers only the interface.                                                                                                             |

## Where it is recorded

- Rate: `data/pjm/bulk_tx/nits/sources/nits_2025.md` (PSEG rows, transcribed from [1] and [2]), generated into `data/pjm/bulk_tx/nits/nits_rates.csv`. The runner's `pjm_nits` input finds the zone through `PJM_UTILITY_ZONES` (`pseg` → `PSEG`) in `utils/data_prep/marginal_costs/supply_utils.py`.
- Zone mapping: `pseg,nj,PS,PSEG,PSEG,1.0,51301` in `data/pjm/zone_mapping/csv/pjm_utility_zone_mapping.csv` (pnode 51301 is PJM's PSEG zone node), and `pseg,PS,PS` in `pjm_utility_load_area_mapping.csv`.
- Load fetch: `just -f data/pjm/hourly_demand/Justfile fetch-zone-data <year> PS`.

## Open items

- **Hourly allocation.** Not chosen. Maryland's top-150 load-share would put all of the cost in summer in every year above; the Maryland decision doc notes its own split is not a default for other jurisdictions.
- **2026 rate.** `sources/nits_2026.md` has no PSEG rows yet.
- **A true marginal value.** PSE&G could be asked in discovery for its load-driven transmission projects and the MW they serve. Its 2023 energy efficiency filing reports avoided transmission costs but no `$/kW-yr` input was found [10]. BPU staff recommend studying transmission and distribution avoided costs before Triennium 4 (p. 10) [4].

## Sources

1. PJM, [NITS rates, January 2025](https://www.pjm.com/-/media/DotCom/markets-ops/settlements/network-integration-trans-service-jan-2025.pdf)
2. PJM, [NITS rates, June 2025](https://www.pjm.com/-/media/DotCom/markets-ops/settlements/network-integration-trans-service-june-2025.pdf)
3. NJ BPU, [New Jersey Cost Test, Triennium 2, Attachment F](https://www.njcleanenergy.com/files/file/BPU/2023/Market%20Analysis%20Baseline%20Studies/QO23030150-%20Tri2%20EE1%20+%20EE2-%20Order%20Attch%20F-%20NJCT.pdf), Docket QO23030150
4. NJ BPU, [Proposed New Jersey Cost Test, Triennium 3 (2025)](https://njcepfiles.s3.us-east-1.amazonaws.com/Energy+Efficiency+Triennium+3+NJ+Cost+Test+Proposed+%282025%29.pdf)
5. NJ BPU, [Order on Program Year 7](https://www.nj.gov/bpu/pdf/boardorders/2026/20260715/8D%20ORDER%20PY7.pdf), July 15, 2026
6. PJM, [Network service peak loads, 2025](https://www.pjm.com/-/media/DotCom/markets-ops/settlements/network-service-peak-loads-2025.pdf)
7. PSE&G, [Electric tariff B.P.U.N.J. No. 17, effective May 1, 2025](https://pub.switch.box/pseg_ElectricTariffBPUNJ_2025)
8. PSE&G and other NJ utilities, [2026 joint NITS and TEC filing, part 1](https://nj.pseg.com/-/media/pseg/public-site/documents/regulatory-filings-webpage/2026-03-19---2026-edc-bgs-nits-tec-joint-filing---part-1-of-2.ashx), Attachment 1a
9. State of New Jersey, [2019 Integrated Energy Plan Technical Appendix](https://nj.gov/emp/pdf/New_Jersey_2019_IEP_Technical_Appendix.pdf), Section 4.3
10. PSE&G, [Clean Energy Future Energy Efficiency II filing](https://s24.q4cdn.com/601515617/files/doc_downloads/regulatory_activity/2023/12/2023-12-01-PSE-G-CEF-EE-II-Filing.pdf), December 2023
