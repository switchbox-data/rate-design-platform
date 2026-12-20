# MD HP report: BGE and Pepco rate inputs

Rate inputs for the 2026 Maryland heat pump report for legislators, which compares BGE and Pepco. This is a parallel track to the BGE rate-case analysis (filed testimony, Docket 331766). That analysis, its files (`bge_monthly_rates_2025.yaml`, `bge_charge_decisions.json`) and its research doc ([md_residential_charges_in_bat.md](../../../methods/bat_mc_residual/md_residential_charges_in_bat.md)) are unchanged. The filed testimony also pins its platform commit (`RDP_REF` in reports2 `reports/md_hp_rates/batch_config.yaml`).

Files for this track, under `rate_design/hp_rates/md/config/rev_requirement/top-ups/`:

- `monthly_rates/bge_monthly_rates_cy2025.yaml`: BGE Schedule R, Jan–Dec 2025, from the existing `bge_charge_decisions.json`
- `monthly_rates/pepco_monthly_rates_cy2025.yaml`: Pepco Schedule R, Jan–Dec 2025
- `charge_decisions/pepco_charge_decisions.json` and `pepco_discovered.json`: Pepco charge classification

```bash
cd rate_design/hp_rates
UTILITY=pepco just -f md/Justfile discover-charges 2026-03-31   # then hand-classify
UTILITY=bge   MONTHLY_RATES_YEAR=cy2025 just -f md/Justfile fetch-monthly-rates 2025-01 2025-12
UTILITY=pepco MONTHLY_RATES_YEAR=cy2025 just -f md/Justfile fetch-monthly-rates 2025-01 2025-12
```

Pass explicit start and end months as above. `MONTHLY_RATES_YEAR=cy2025` fails with the tariff-builder recipes (`create-flat-tariffs`, `create-default-structure-tariffs`), which read it as an integer year. Recipes that only use it in the monthly-rates file name accept it. The report's tariffs are made by hand instead (below).

## Which rates the report uses: calendar 2025

The BGE rate-case analysis (filed testimony, Docket 331766) uses, and keeps, the test-year file `bge_monthly_rates_2025.yaml` (Apr 2025–Mar 2026). That window straddles BGE's MYRP Rate Years 2 and 3: $9.65 and $0.04751/kWh through Dec 2025, then $10.00 and $0.04859/kWh from Jan 2026. Reordered to calendar months 1–12 for an 8760 tariff, that boundary looks like a Jan–Mar rate step, which is not real rate structure.

The legislative report comparing BGE and Pepco instead uses **calendar 2025** rates: `bge_monthly_rates_cy2025.yaml` and `pepco_monthly_rates_cy2025.yaml` (`MONTHLY_RATES_YEAR=cy2025`). This matches the dollar and load year of every MD marginal cost, which are all 2025.

- **Base rates:** one rate year per utility. BGE is Rate Year 2, $9.65 and $0.04751/kWh flat. Pepco is Case 9702 Rate Year 1, $8.44, $0.08760 summer (Jun–Oct) and $0.04328 winter.
- **EmPOWER:** resets each January, so it is flat across the year (BGE $0.01028, Pepco $0.01379).
- **Steps that remain within the year** are real billed changes:
  - transmission: BGE $0.01682 → $0.02322 on Jun 1; Pepco $0.01951 → $0.02101 on Sep 1
  - SOS generation procurement periods
- **Calendar 2026 was not used.** Pepco's Case 9820 base rates took effect Aug 10, 2026 ($8.67, $0.08931 / $0.04667), a mid-year rate-year change, and Arcadia does not have them. It returns $0 base rates with Rider RDM values for Sep–Dec 2026.

## Report default tariffs (made by hand)

The report's starting tariffs were **written by hand** from the two calendar-2025 rate files. They are not the output of `create_default_structure_tariffs.py` or a `custom_rates/` config, and no recipe regenerates them. They live in `rate_design/hp_rates/md/config/tariffs/electric/`. Report scenarios will use them with `tariff_base: default_cy2025`.

- `bge_default_cy2025.json` / `bge_default_cy2025_supply.json`
- `pepco_default_cy2025.json` / `pepco_default_cy2025_supply.json`

The testimony's `bge_default*.json` files are unchanged.

| Tariff                            | Fixed ($/mo) | Periods                                       | Rates ($/kWh)                                             |
| --------------------------------- | ------------ | --------------------------------------------- | --------------------------------------------------------- |
| `bge_default_cy2025` (delivery)   | 9.80         | Jan–May / Jun–Dec                             | 0.0734734 / 0.0797454                                     |
| `bge_default_cy2025_supply`       | 9.80         | Jan / Feb–May / Jun–Aug / Sep / Oct–Nov / Dec | 0.17881 / 0.17873 / 0.18363 / 0.21612 / 0.22437 / 0.19187 |
| `pepco_default_cy2025` (delivery) | 8.76         | Jan–May / Jun–Aug / Sep–Oct / Nov–Dec         | 0.07673 / 0.12105 / 0.12255 / 0.07823                     |
| `pepco_default_cy2025_supply`     | 8.76         | Jan / Feb–May / Jun–Aug / Sep / Oct / Nov–Dec | 0.18179 / 0.18377 / 0.22502 / 0.22652 / 0.23400 / 0.18968 |

How they were built:

- **Included:** `already_in_drr` and `add_to_drr` charges. The fixed charge is the customer charge plus the Universal Service Charge ($0.32). Delivery is core delivery plus transmission, EmPOWER and the environmental surcharge. The other included charges (RGGI credit, BGE RSP Misc) are $0 in 2025. Taxes, true-ups and eligibility-based charges (including Pepco DRS and GRC) are excluded, per the charge decisions.
- **Transmission is never averaged.** Each transmission step gets its own period (BGE Jun 1, Pepco Sep 1). Pepco's other breaks are its summer distribution season (Jun–Oct).
- **Supply is the posted monthly SOS generation rate,** the same approach as the testimony's `bge_default_supply.json`. It is not averaged: SOS prices change by procurement period, and the high months (BGE Sep–Nov at 13.5–14.3¢/kWh) fall in the heating and shoulder seasons, so an annual average would understate heat pump supply bills. The BGE values match BGE's published Schedule R generation rates (e.g. 10.397¢ Feb–May, 10.247¢ Jun–Aug). BGE's published "price to compare" also includes transmission, which these tariffs carry in delivery. Each supply tariff has one period per distinct monthly delivery + supply total.
- **BGE fixed charge is set to a flat $9.80,** matching `bge_default.json` and the R-HP config: the $10.00 customer charge less the 2% gross receipts tax inside it. It was a flat $10.00, rather than $9.65 + $0.32 = $9.97, until December 2026.
- **BGE's rates are before the 2% gross receipts tax.** The customer charge, the core delivery rate and the transmission rate in `bge_monthly_rates_cy2025.yaml` are the tariff's figures × 0.98, so the delivery rates above are lower than the earlier 0.07476 / 0.08116. Sources and how to add the tax back: [md_taxes_left_out.md](md_taxes_left_out.md).
- **Pepco's environmental surcharge is held at $0.00015.** The 0.000151 in the file from July is rounding and does not get its own period.

## Pepco Schedule R charges

Potomac Electric Power Co (Pepco), Maryland Schedule R (Arcadia `masterTariffId=832`; Arcadia's tariff API is Genability). Same taxonomy and decision rules as BGE in [md_residential_charges_in_bat.md](../../../methods/bat_mc_residual/md_residential_charges_in_bat.md); each Pepco charge is mapped to its BGE analog so the two utilities are treated consistently.

**Data sources:**

- Charge decisions: `charge_decisions/pepco_charge_decisions.json` (28 Arcadia rates, discovered effective 2026-03-31)
- Monthly rates (calendar 2025): `monthly_rates/pepco_monthly_rates_cy2025.yaml`
- Tariff book P.S.C. Md. No. 1: [Aug 26, 2025 edition](https://www.pepco.com/cdn/assets/v3/assets/bltbb7c204688a1a6a8/blte8a580e4cc79e2c4/68b197de1030ec18d9f574de/2025-08-26_MASTER_MD_Pepco_Tariff_Book.pdf) (Schedule R p. 3–3.1, Summary Rider p. 2.3) and the current edition on [pepco.com Current Tariffs (MD)](https://www.pepco.com/my-account/my-dashboard/rates-tariffs/maryland/current-tariffs), along with its off-rider sheets (PCA, Administrative Credit, Other Non-tariff Surcharges)

**Regulatory context:** Pepco's distribution rates come from the Case 9702 MYP (Rate Year 1 effective Apr 1, 2024; Order No. 91181 rejected the later rate years). For all of calendar 2025, Schedule R distribution rates are the RY1 rates: **$8.44/month** customer charge, plus **$0.08760/kWh** summer and **$0.04328/kWh** winter. Summer means billing months Jun–Oct. New Case 9820 rates took effect Aug 10, 2026, after the year modeled. Default supply is Rider SOS.

| Master charge                      | Arcadia name(s)                                | Rider        | Unit    | 2025 rate                                                                  | Decision              | BGE analog                                |
| ---------------------------------- | ---------------------------------------------- | ------------ | ------- | -------------------------------------------------------------------------- | --------------------- | ----------------------------------------- |
| Customer Charge                    | Customer Charge                                | Sch. R       | $/mo    | $8.44                                                                      | `already_in_drr`      | Customer Charge                           |
| Core Delivery Rate                 | Energy Charge - Summer / Winter                | Sch. R       | $/kWh   | $0.08760 (Jun–Oct) / $0.04328                                              | `already_in_drr`      | Delivery Service Charge                   |
| Transmission Rate Adjustment       | Transmission Charge                            | SOS          | $/kWh   | $0.01951 → $0.02101 (Sep 1, 2025)                                          | `add_to_drr`          | Transmission Rate Adjustments             |
| EmPOWER Maryland Charge            | Empower MD Charge                              | E-MD         | $/kWh   | $0.01379                                                                   | `add_to_drr`          | EmPOWER (Rider 2)                         |
| Environmental Surcharge            | Maryland Environmental Surcharge               | MES          | $/kWh   | $0.00015                                                                   | `add_to_drr`          | Envir Srchg                               |
| Universal Service Charge           | Universal Service Charge Recovery              | USC          | $/mo    | $0.32                                                                      | `add_to_drr`          | Universal Service Charge                  |
| RGGI Rate Credit (Residential)     | Regional Greenhouse Gas Initiative Rate Credit | RRC          | $/mo    | $0                                                                         | `add_to_drr`          | RGGI Rate Credit                          |
| Demand Response                    | Demand Resource Surcharge                      | DRS          | $/kWh   | $0                                                                         | `exclude_eligibility` | Dmd Res Chg/Cr                            |
| Electric Reliability Initiative    | Grid Resiliency Charge                         | GRC          | $/kWh   | $0                                                                         | `exclude_eligibility` | Electric Reliability Initiative Surcharge |
| Supply commodity (bundled)         | Generation Service Charge                      | SOS          | $/kWh   | $0.10506 (Jan) / 0.10704 (Feb–May) / 0.10397 (Jun–Sep) / 0.11145 (Oct–Dec) | `add_to_srr`          | Generation Charge                         |
| Procurement Cost Adjustment        | Procurement Cost Adjustment                    | SOS (PCA)    | $/kWh   | monthly                                                                    | `exclude_trueup`      | Energy Cost Adjustment (Rider 8)          |
| Administrative Credit              | Administrative Credit                          | AC           | $/kWh   | monthly                                                                    | `exclude_trueup`      | Administrative Cost Adjustment (10)       |
| Bill Stabilization Adjustment      | Bill Stabilization Adjustment                  | BSA          | $/kWh   | monthly                                                                    | `exclude_trueup`      | Monthly Rate Adjustment (25)              |
| Multi-Year Plan Adjustment         | Multi-Year Plan Adjustment                     | MYP ADJ.     | $/kWh   | $0.00020 → $0.00091 (Apr 2025)                                             | `exclude_trueup`      | Multi-Year Plan Adjustment (16)           |
| Revenue Deferral Mechanism         | Customer / Energy Charge (rider 3488636)       | RDM          | mixed   | recovery Sep 2024 – Mar 31, 2025                                           | `exclude_trueup`      | —                                         |
| Economic Relief and Recovery Rider | Customer / Energy Charge (rider 3481408)       | ERR          | mixed   | $0 ("Pepco Federal Tax Credit")                                            | `exclude_trueup`      | Base Distribution Revenue Offset (34)     |
| Gross Receipts Tax                 | ... Component - Gross Receipts Tax (4 rates)   | Sch. R (GRT) | 2.0408% | applied to T&D                                                             | `exclude_tax`         | Franchise Tax (Rider 3)                   |
| Delivery Tax Surcharge             | Delivery Tax Surcharge                         | DT           | $/kWh   | $0.00062                                                                   | `exclude_tax`         | Franchise Tax (Rider 3)                   |
| Montgomery County Surcharge        | Montgomery County Surcharge                    | MCS          | $/kWh   | ~$0.0113 (Montgomery County only)                                          | `exclude_tax`         | Local Tax                                 |
| Prince George's County Tax         | Prince George County Tax                       | —            | $/kWh   | ~$0.0137–0.0164 (PG County only)                                           | `exclude_tax`         | Local Tax                                 |

**Notes:**

- **Transmission** is a fixed FERC/PJM pool recovered volumetrically. It follows the BGE choice (`add_to_drr`) and shares the BGE open question on delivery vs supply RR.
- **PCA** trues up SOS revenue against actual SOS cost by month. **Administrative Credit** returns SOS administrative-charge revenue to all distribution customers. Both are cost reconciliations with no fixed pool, like BGE Riders 8 and 10.
- **BSA** is Pepco's revenue decoupling: actual vs test-year revenue per customer. It is a revenue true-up (`exclude_trueup`), like BGE Rider 25.
- **ERR/RDM:** Rider ERR offsets base-rate increases. It is $0 for Schedule R throughout 2025 and is classified `exclude_trueup`, like its BGE analog (Rider 34). Rider RDM recovered the Case 9702 deferral (Apr–Jul 2024) from Sep 2024 to Mar 2025, so it was still billed in Jan–Mar of the modeled year. It recovers a revenue deferral, so it is excluded as a true-up (`exclude_trueup`), not as expired. Arcadia still reports the stale RDM recovery rates. Both riders reuse the base-tariff rate names ("Customer Charge", "Energy Charge - Summer/Winter"). `fetch_monthly_rates.py` therefore never name-matches an excluded tariffRateId onto an active charge (`_match_charge_slug`).
- **GRT (2.0408%)** is the DC/MD gross-receipts gross-up on T&D charges. Arcadia models it as four companion rates with a calculation factor. It is excluded as a tax; the platform does not model taxes. **Note:** the older `config/tariffs/electric/pepco_default*.json` (the URDB fetch, not used by this report) is not comparable to these rates. Its delivery rate runs about 1.7–3.5¢/kWh (roughly 15–40%) above `pepco_default_cy2025` depending on the month, and its fixed charge is $8.98 instead of $8.76. The gap comes from charges this analysis excludes, not GRT alone: the GRT gross-up and true-ups such as BSA, PCA and RDM (the fixed charge is $8.44 × 1.020408 + $0.32 USC + $0.05 RDM). It also covers a different 12-month window.
- **DRS / GRC** are $0 throughout 2025. They follow their BGE analogs, Dmd Res Chg/Cr and the Electric Reliability Initiative Surcharge, which BGE classifies `exclude_eligibility`. They are $0 in 2025, so this does not affect the tariffs.
- **Schedule R riders not in Arcadia:** the tariff book's list of applicable Schedule R riders (p. 3.1) also includes Residential Direct Load Control, the Peak Energy Savings Credit, the $0.61 consolidated-billing credit and the smart-meter opt-out fees. Arcadia's 28 Schedule R rates leave them out. They apply only to customers who enroll, opt out or choose consolidated billing, and their BGE analogs (Competitive Billing, Smart Meter Opt-Out) are `exclude_eligibility`, so leaving them out matches BGE. The calendar-2025 fetch flagged no unrecognized rates.
- **Summer season:** the tariff defines summer by billing month (Jun–Oct). The YAML and tariffs apply the summer rate to calendar months, as for BGE.
- **Supply** for Oct–Dec 2025 ($0.11145) comes from Arcadia and is checked only in part. Pepco's total SOS kWh charge is a generation price plus an SOS administrative charge that resets each February, June and October. The generation price for the Oct 2025–May 2026 winter period is $0.10620/kWh: it is the "current rate" in Pepco's Oct 2025 summer-2026 filing as reported by EnergyChoiceMatters, and the Feb–May 2026 column of the current tariff book. That leaves an implied admin charge of $0.00525/kWh, within the range of the adjacent periods ($0.00391–0.00589). No tariff-book edition or price-to-compare snapshot covering 10/01/25–01/31/26 was found, so the admin charge itself is unconfirmed. The Jun–Sep 2025 generation price matches the published Jun–Aug price to compare ($0.10397 + $0.01951 transmission = 12.35¢; transmission steps to $0.02101 on Sep 1). Every other generation, transmission, EmPOWER and distribution value matches the tariff book.
