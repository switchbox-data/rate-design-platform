# 2026 NJ heat pump rates: PSE&G delivery revenue requirement

What the 2026 New Jersey heat pump rates project uses for PSE&G's residential delivery revenue requirement, and where each number comes from. This covers the values reported in the rate case only. The top-ups (riders and supply) are not built yet. How a rate case test year YAML is seeded and completed is in [utils/pre/rev_requirement/README.md](../../../../utils/pre/rev_requirement/README.md) (Track 2).

## Decision

| Choice                       | Value                                                                                                                                     |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Rate case                    | NJ BPU Docket No. ER23120924, PSE&G's 2023 base rate case, settled and decided by the Board's order of October 9, 2024                    |
| Source document              | Stipulation of Settlement filed October 2, 2024, Attachment E, "Settlement" electric proof of revenue                                     |
| Test year                    | The 12 months ended May 31, 2024 (historic), weather-normalized and annualized                                                            |
| Rates                        | Settled rates, effective October 15, 2024, before Sales and Use Tax                                                                       |
| Customer class               | Rate Schedules RS, RHS and RLM                                                                                                            |
| Delivery revenue requirement | $923,435,000 (service charge and distribution charge revenue, no riders)                                                                  |
| Test-year kWh                | 13,543,671,000                                                                                                                            |
| Test-year customers          | 2,001,980 (24,023,760 bills / 12)                                                                                                         |
| Fixed charge reference       | $5.63 per month (Schedule RS)                                                                                                             |
| Config                       | `rate_design/hp_rates/nj/config/rev_requirement/pseg_rate_case_test_year.yaml` (hand-seeded partial, top-ups and ResStock scaling absent) |

This is PSE&G's most recent base rate case. As of December 21, 2026 the Board's docket list holds no newer PSE&G base rate case: every electric rate docket (prefix ER) opened from October 2024 through December 2026 was checked, and PSE&G's are rider and roll-in filings. On November 6, 2026 PSE&G asked for deferral accounting "in lieu of filing a base rate case" and said it will file the next case in June 2027; the Board granted the deferral on December 16, 2026 ([order, Docket Nos. ER26110807 and GR26110808](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1453932)).

## Sources

The first three are in the Switchbox source library, with extracts in the reports2 repo under `context/sources/nj_hp_rates/`. The fourth is not in the library yet.

- **Stipulation of Settlement** ([pseg_DocketER23120924Stipulation_2024](https://pub.switch.box/pseg_DocketER23120924Stipulation_2024), extract `njbpu_er23120924_stipulation.md`, [DocumentCloud copy](https://www.documentcloud.org/documents/28990626-docket-er23120924-stipulation-of-settlement/)). Attachment E holds the proof of revenue: for each rate schedule, the test-year bills and kWh priced at the rates in effect July 1, 2024 and at the settled rates. Every number in the config comes from it. Page numbers are PDF pages. The proof prints units and revenue in thousands.
- **Board order** ([njbpu_DocketER23120924Order_2024](https://pub.switch.box/njbpu_DocketER23120924Order_2024), extract `njbpu_er23120924_final_order.md`). The authority for the numbers: the Board adopted the initial decision and the stipulation "in their entirety" and ordered compliance tariffs for rates effective October 15, 2024.
- **Compliance tariff** ([pseg_DocketER23120924Electric_2024](https://pub.switch.box/pseg_DocketER23120924Electric_2024), extract `pseg_electric_tariff_17_rate_case.md`). B.P.U.N.J. No. 17 Electric, effective October 15, 2024. Its RS, RHS and RLM rates are the proof's settled rates, and its Sheet No. 66C prints the baseline revenue per customer used in the check below.
- **Infrastructure Advancement Program rate design, Schedule SS-IAP-5E Update Revised** (Docket No. ER24110838, filed February 2025, [BPU original](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1374375), PDF pp. 9-17). PSE&G's own restatement of the 2024 rate case by rate schedule, made to design the first rate adjustment after it. It gives the two alternative figures under "Choices not taken" and the residential share of the adjustment.

## Values by schedule

At the settled rates, from Attachment E, column 4 (units) and column 6 (revenue) of the "Annualized Weather Normalized / Proposed" page for each schedule: [RS, p. 77](https://www.documentcloud.org/documents/28990626-docket-er23120924-stipulation-of-settlement/#document/p77), [RHS, p. 79](https://www.documentcloud.org/documents/28990626-docket-er23120924-stipulation-of-settlement/#document/p79), [RLM, p. 81](https://www.documentcloud.org/documents/28990626-docket-er23120924-stipulation-of-settlement/#document/p81).

| Value                                      | RS             | RHS        | RLM         | Residential total |
| ------------------------------------------ | -------------- | ---------- | ----------- | ----------------- |
| Service charge revenue (line 1)            | $134,052,000   | $432,000   | $1,787,000  | $136,271,000      |
| Distribution charge revenue (lines 2-5)    | $776,668,000   | $3,917,000 | $6,579,000  | $787,164,000      |
| **Base distribution revenue (lines 1-5)**  | $910,720,000   | $4,349,000 | $8,366,000  | **$923,435,000**  |
| Annual bills                               | 23,810,250     | 76,780     | 136,730     | 24,023,760        |
| Customers (bills / 12)                     | 1,984,187.5    | 6,398.3    | 11,394.2    | 2,001,980         |
| Annual kWh                                 | 13,277,528,000 | 82,831,000 | 183,312,000 | 13,543,671,000    |
| June-September kWh                         | 5,398,923,000  | 18,376,000 | 77,365,000  | 5,494,664,000     |
| October-May kWh                            | 7,878,605,000  | 64,455,000 | 105,947,000 | 8,049,007,000     |
| Monthly service charge                     | $5.63          | $5.63      | $13.07      |                   |
| Increase over rates in effect July 1, 2024 | $272,771,000   | $1,279,000 | $1,231,000  | $275,281,000      |

The RS distribution charges are tiered and seasonal. Its kWh and settled rates by block:

| RS block                      | kWh           | Settled rate (`$/kWh`) | Revenue      |
| ----------------------------- | ------------- | ---------------------- | ------------ |
| June-September, first 600 kWh | 3,482,175,000 | 0.077116               | $268,531,000 |
| June-September, over 600 kWh  | 1,916,748,000 | 0.080937               | $155,136,000 |
| October-May, first 600 kWh    | 6,093,220,000 | 0.044805               | $273,007,000 |
| October-May, over 600 kWh     | 1,785,385,000 | 0.044805               | $79,994,000  |

The settlement raised electric base rates by $440.5 million in total (stipulation paragraph 2, PDF p. 15; proof summary, PDF p. 75), of which $275.3 million is on these three schedules. The increase column includes the change in the unbilled line.

## Why these values

**The most recent rate case.** No PSE&G base rate case has been filed since this one (see the paragraph under the Decision table). The base rates it set are still in force, changed only by the two infrastructure roll-ins under "What is not in the number".

**Settled revenue, not revenue at the old rates.** The case is decided, so the figure is the test-year bills and kWh priced at the settled rates. The Board adopted the stipulation unchanged, and the compliance tariff prints the same rates.

**Service charge and distribution charge revenue, lines 1-5.** These are the charges set in the base rate case and classified `already_in_drr` ([pseg_residential_charges.md](../tariffs/pseg_residential_charges.md)). They equal settled rates times test-year bills and kWh, so a revenue requirement of this size, the test-year kWh and the test-year customer count describe one consistent set of rates.

**Checked against the approved tariff.** The Conservation Incentive Program (PSE&G's revenue decoupling) holds PSE&G to a baseline distribution revenue per customer, printed on Sheet No. 66C of the compliance tariff: $392.14 a year for RS and RHS, $577.40 for RLM, service charge excluded. Distribution charge revenue divided by customers gives the same: ($776,668,000 + $3,917,000) / 1,990,585.8 = $392.14, and $6,579,000 / 11,394.2 = $577.40. So lines 2-5 and bills / 12 are the revenue and customer count the Board's tariff itself is built on.

**What PSE&G recovers from residential customers.** The same mechanism makes this figure the settled amount PSE&G recovers, not just what the rates would bill. Each June-to-May year, PSE&G compares actual distribution revenue per customer with that baseline and surcharges or credits the difference (Sheet Nos. 66-66D). The service charge is a fixed amount per customer. So on the test-year customer count, residential customers pay $923,435,000 whatever their usage: a mild year is surcharged up to it and a hot year credited down to it. Two limits apply only to shortfalls that are not weather-related: recovery is capped by a BGS savings test and at 6.5% of variable margins, with the excess deferred, and is barred in a year PSE&G earns 50 basis points or more above its allowed return (Sheet No. 66D). Unbilled revenue and the proof's Miscellaneous line are not in the baseline, so decoupling does not recover them.

**RS, RHS and RLM.** These are PSE&G's residential schedules with their own meters and service charges. Every `pseg` ResStock building is billed on RS ([pseg_residential_charges.md](../tariffs/pseg_residential_charges.md)), and the revenue requirement covers the class those buildings stand for, as it does for Pepco (Schedules R and R-TM) and BGE (R and RL). RS is 99.1% of the bills and 98.0% of the kWh.

**A historic, weather-normalized test year.** The proof prices 12 months of actual bills through May 31, 2024, with kWh adjusted to normal weather (13,269,547,000 kWh actual, 13,543,671,000 normalized). No forecast rate year exists for this case.

**Before tax.** The platform holds every rate and revenue requirement before the taxes passed through on the bill. This figure is before tax as filed, so nothing was taken out of it. See [Taxes](#taxes).

## Taxes

The convention is in [with_tax_values.md](../../../methods/data_prep/tariffs/with_tax_values.md) and [tax_inventory.md](../../../methods/data_prep/tariffs/tax_inventory.md).

| Version    | Value                           | What it is                                                                                               |
| ---------- | ------------------------------- | -------------------------------------------------------------------------------------------------------- |
| As filed   | $923,435,000 (15 printed parts) | Attachment E, column 6, lines 1-5 of RS, RHS and RLM. No tax passed through on the bill is inside it     |
| Before tax | $923,435,000                    | `delivery_revenue_requirement_from_rate_case`, the figure CAIRO uses. The same as filed                  |
| With tax   | $984,612,568.75                 | Before tax x 1.06625: what residential customers pay toward it including Sales and Use Tax. Not held yet |

**The one tax on the bill: New Jersey Sales and Use Tax, 6.625%** ([tax_inventory.md](../../../methods/data_prep/tariffs/tax_inventory.md), row 14: a state sales tax on the whole bill, inside every PSE&G rate). The tariff builds it into each charge "by multiplying the charges that would apply before application of the SUT by the factor 1.06625" (Standard Terms and Conditions 16.1, Sheet No. 40, PDF p. 41 of the [compliance tariff](https://pub.switch.box/pseg_DocketER23120924Electric_2024)).

**It is not inside the filed figure, so nothing is removed.** The proof prices the bills and kWh at the rates without the tax:

- The settled rates in column 5 are the "w/out SUT" column of the stipulation's own rate table, which prints each charge both ways (Attachment E, page 54 of 66, PDF p. 114). For RS: service charge $5.63 ($6.00 with SUT), distribution 0.077116, 0.080937 and 0.044805 $/kWh (0.082225, 0.086299 and 0.047773 with SUT).
- Each pair is the tariff's before-tax and with-tax figure on Sheet No. 93 (RS), and the with-tax figure is the before-tax one x 1.06625 to the printed precision.
- The proof's actual-revenue pages say so in their notes: "Rates are annual averages derived from actual, excluding SUT" (PDF pp. 76, 78, 80).

So the removal operation is none. Had the figure been revenue at the with-tax rates, it would have been divided by 1.06625, as the monthly-rate fetch does for Arcadia's rates ([pseg_residential_charges.md](../tariffs/pseg_residential_charges.md#sales-and-use-tax)).

**Taxes that stay inside the figure.** They are costs of service, not taxes passed through on the bill ([tax_inventory.md, Not taxes, and taxes that stay](../../../methods/data_prep/tariffs/tax_inventory.md#not-taxes-and-taxes-that-stay)):

- New Jersey Corporation Business Tax, which the tariff includes in the service, distribution and demand charges (Standard Terms 16.2, Sheet No. 41, PDF p. 42).
- Federal income tax, at 21%, and the BPU and Rate Counsel annual assessments, which are inside PSE&G's revenue factor (stipulation, Attachment D, PDF p. 56).

The Tax Adjustment Credit is not a tax; it is excluded as a true-up (see [What is not in the number](#what-is-not-in-the-number)).

**Adding the tax back.** With tax = before tax x 1.06625, here $923,435,000 x 1.06625 = $984,612,568.75. The same factor applies to every residential charge and every PSE&G customer, so with-tax bills add up to the with-tax revenue requirement ([with_tax_values.md, Decisions](../../../methods/data_prep/tariffs/with_tax_values.md#decisions), 2 and 6). A with-tax figure is not comparable to a rate case figure, which never holds the sales tax. The service charge reference goes back the same way: $5.63 x 1.06625 = $6.003, printed $6.00.

**Validation.** Two entries in `rate_design/hp_rates/nj/config/taxes/source_values.yaml`, run by `just s nj validate-tax-removal` (and after `build-rate-case-test-year`):

- The 15 printed parts of the revenue (RS, RHS, RLM; service charge and each distribution block), x 1,000, with no tax inside. Their sum must equal `delivery_revenue_requirement_from_rate_case` exactly, so the value cannot drift from the document.
- The RS service charge as the stipulation prints it with SUT, $6.00. The check multiplies `test_year_fixed_charge_from_rate_case` (5.63) by 1.06625 and must get $6.00 at the printed precision. This ties the proof's rates to the without-tax column.

Both pass. The kWh and customer counts carry no tax.

## Checks against other data

| Check                                    | Rate case                              | Other source                                                                      |
| ---------------------------------------- | -------------------------------------- | --------------------------------------------------------------------------------- |
| Residential sales                        | 13.27 TWh actual, 13.54 TWh normalized | EIA-861: 13.08 TWh (2023), 13.91 TWh (2024), 13.89 TWh (2025)                     |
| Residential customers                    | 2,001,980                              | EIA-861: 2,034,936 (2023), 2,056,231 (2024). The rate case is 1.6% to 2.6% lower. |
| Use per RS customer                      | 6,692 kWh a year                       | The stipulation's typical customer: 6,700 kWh a year (paragraph 2)                |
| Service charge at 2025 rates x customers | $136,271,000                           | $135,253,769 from the monthly-rates file (all customers at RS's $5.63)            |
| Distribution revenue per customer        | $392.14 (RS, RHS), $577.40 (RLM)       | Tariff Sheet No. 66C, the same figures                                            |

EIA-861 is `s3://data.sb/eia/861/electric_utility_stats/`, utility 15477. ResStock's `pseg` buildings sum to 16,079,490,601 kWh and 2,043,896 customers, so matching the test year means a customer scale factor of 0.979 and a kWh scale factor of 0.860.

## What is not in the number

- **Riders.** Societal Benefits Charge, Green Programs Recovery Charge, transmission and the rest belong in the top-ups.
- **The Infrastructure Advancement Program adder.** From May 1, 2025 the distribution rates include this roll-in (Docket No. ER24110838), and from October 1, 2026 a second one and the Clean Energy Future-EV roll-in ([pseg_residential_charges.md](../tariffs/pseg_residential_charges.md#infrastructure-riders-inside-the-distribution-rate)). The first adds $3,538,000 a year to RS, RHS and RLM on the same test-year kWh (Schedule SS-IAP-5E Update Revised, PDF pp. 15-17, lines 2-5): 0.38% of the revenue requirement. In calendar 2025 it is in force for all four summer months and four of the eight winter months, about $2.7 million. It is left out so that the figure stays the rate case's own. A calendar-2025 run that should collect exactly what the 2025 tariff collects adds it.
- **The proof's Miscellaneous and Unbilled Delivery lines.** For RS, -$1,627,000 and $7,902,000, and they cover every delivery charge, riders included. Unbilled revenue has no kWh in the proof's units, so including it would put revenue in the figure without the sales that earn it.
- **Water heating schedules WH and WHS.** About $39,000 a year of distribution revenue and no service charge on WH.
- **Tax Adjustment Credit.** The settlement paired the $440.5 million base increase with a $99.5 million change in this credit across all classes, for a net electric increase of $341 million (stipulation paragraph 2). It is a separate rider, excluded as a true-up in the charge decisions.

## Choices not taken

| Alternative                                                                                | Value                      | Why not                                                                                                                                                                                                                                                                                            |
| ------------------------------------------------------------------------------------------ | -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| PSE&G's "Present Distribution Revenue" by schedule (SS-IAP-5E Update Revised, PDF p. 12)   | $928,089,000 (0.5% higher) | It is lines 1-5 plus the Miscellaneous line and a share of the Unbilled Delivery line. It is the figure PSE&G carries forward to allocate later roll-ins, but the decoupling baseline excludes both lines, so PSE&G does not recover them from residential customers. See the unbilled item above. |
| The cost of service study's allocation to each schedule (same schedule, PDF pp. 10 and 12) | $991,456,000 (7.4% higher) | It is what the cost study says the residential schedules should pay, scaled to the settled total. The settled rates do not collect it: RS pays $64.5 million less than its allocated cost. CAIRO calibrates to what the class's rates collect.                                                     |
| Revenue at the rates in effect July 1, 2024                                                | $650,033,000 (lines 1-5)   | Superseded by the order.                                                                                                                                                                                                                                                                           |
| PSE&G's requested revenue (petition of December 29, 2023 and its updates)                  |                            | The case settled at $440.5 million of base rate increase, below the request.                                                                                                                                                                                                                       |
| Schedule RS alone                                                                          | $910,720,000               | RHS and RLM are residential customers too, 1.4% of the revenue.                                                                                                                                                                                                                                    |
| EIA-861 kWh and customers (Track 1)                                                        |                            | The rate case gives bills and kWh by schedule and block for the same year the revenue is priced on.                                                                                                                                                                                                |

## Open items

- **Top-ups and ResStock scaling.** `build_rate_case_test_year.py` skips any charge whose monthly rates are tiered, without stopping. For PSE&G that drops the distribution charge from the base-rate breakdown and, more seriously, the whole Basic Generation Service supply charge from the supply top-ups, so the total with supply would be short by more than $1 billion (the proof prices RS supply alone at $1,163,976,000 at June 2024 rates). The file therefore stays a hand-seeded partial, and `pipeline_pseg.yaml` keeps the large-number file for its default-mode scenario. Completing the file and wiring it into the pipeline is RDP-352. The flat delivery top-ups do compute: $1,058,323,602 on the test-year kWh at calendar-2025 rates, of which transmission is $807,005,907.
- **Calendar-2025 adjustment.** Whether to add the Infrastructure Advancement Program revenue (above) when a calibrated calendar-2025 scenario is set up.
- **Next rate case.** PSE&G plans to file in June 2027; new base rates would follow in 2028. The two roll-ins are provisional and subject to refund in that case.
