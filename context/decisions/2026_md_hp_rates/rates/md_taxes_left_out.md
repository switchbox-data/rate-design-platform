# Maryland: taxes left out of the electric and gas tariffs

Every tariff the platform builds holds before-tax rates ([charge_decisions.md, Taxes](../../../methods/data_prep/tariffs/charge_decisions.md#taxes)). This file records, for Maryland, each tax that was found inside a tariff, how it was taken out, the source, and how to add it back. Tracked in Linear RDP-319 (December 2026).

Three kinds of tax were found:

1. **A tax with a row or rate of its own** that the fetch had summed into the tariff. Removed by leaving the row out.
2. **Maryland's franchise tax of 2% of gross receipts, built into BGE's rates** with no row of its own. Removed by multiplying the rates that carry it by 0.98.
3. **The same 2% inside other utilities' rates**, where no filed document was found that says which rates carry it. Not removed; listed under [Still inside the rates](#still-inside-the-rates).

## The Maryland taxes

Md. Code, Tax-General Title 8, Subtitle 4 (current text, mgaleg.maryland.gov):

- **Franchise tax on gross receipts, 2%.** §8-402(a)(2), §8-403(a): 2% of gross receipts of a public service company "engaged in the transmission, distribution, or delivery of electricity or natural gas". §8-401(c)(5): gross receipts include delivery charges and surcharges for conservation, universal service and similar programs, and do not include "gross charges from the sale of electricity or natural gas". §8-402(b): counties, municipal utilities and nonprofit electric cooperatives are exempt.
- **Franchise tax per unit delivered.** §8-403(b): $0.00062/kWh and $0.00402/therm. Municipal gas utilities are exempt (§8-402.1(b)); cooperatives and municipal electric utilities are not.
- **County energy taxes.** Baltimore City, Montgomery County (County Code §52-14) and Prince George's County (County Code Subtitle 10, Subdivision 1B) tax residential electricity and gas per unit. They depend on the customer's county, which the platform does not model, so a with-tax value uses an average weighted by residential use: [County energy taxes](#county-energy-taxes).

Only Pepco bills the 2% as a line: 2.0408% of transmission and distribution charges, which is 0.02 / 0.98 (Pepco Md. tariff, Schedule R, p. 3.1). Every other investor-owned utility recovers it inside its rates.

## Taxes that had their own row (removed)

### Gas (`config/tariffs/gas/tax_rows.yaml`)

| Tariff                                                                 | Row left out                                                                   | Rate                                   | Source                                                                             |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------ | -------------------------------------- | ---------------------------------------------------------------------------------- |
| `bge_residential`                                                      | County energy tax (Prince George's), county fuel-energy surcharge (Montgomery) | $0.090 to $0.092/therm, the two summed | County codes above; Rate Acuity lists one row per county and the fetch summed both |
| `washington_gas_heating`, `_nonheating`                                | Franchise fee                                                                  | $0.0041/therm                          | WGL P.S.C. Md. No. 6, GSP 27, Second Revised Page 95 ($0.00402 / 0.98)             |
| `columbia_gas_md_residential`                                          | Volumetric franchise tax rider                                                 | $0.00402/therm                         | Columbia P.S.C. Md. No. 12, Fifth Revised Sheet 135                                |
| `chesapeake_utilities_res1`, `res2`, phase 2, and the six county files | Maryland franchise tax rider                                                   | $0.00402/therm                         | Chesapeake P.S.C. Md. No. 1, Original Sheet 7.400 (from April 19, 2025)            |

The calendar-2025 report files in `tariffs/gas/cy2025/` never had these rows. Easton and UGI have no tax row.

### Electric (Arcadia to URDB route)

| File                      | Left out                                                                         | Change                                                    |
| ------------------------- | -------------------------------------------------------------------------------- | --------------------------------------------------------- |
| `hagerstown_muni_default` | Franchise tax surcharge, $0.00062/kWh                                            | −$0.00062/kWh                                             |
| `easton_muni_default`     | Franchise tax, $0.00062/kWh                                                      | −$0.00062/kWh                                             |
| `pepco_default`           | Four gross receipts tax components and the Delivery Tax Surcharge ($0.00062/kWh) | −$0.021/kWh in January; fixed $8.98 to $8.81              |
| `dpl_default`             | Was Delaware's tariff. Rebuilt from the Maryland tariff, franchise tax left out  | Fixed $15.08 to $9.67; delivery $0.062 to about $0.10/kWh |

Details, including why Pepco's old file double-counted transmission, are in [md_tariff_fetch.md](../../../code/data/md_tariff_fetch.md#taxes-are-left-out). BGE's and Pepco's monthly-rate files already excluded these lines (`exclude_tax` in the charge decisions). SMECO, Choptank, Potomac Edison, Berlin and Somerset had no tax line in their files.

## The 2% inside BGE's rates (removed)

### Evidence

| Charge                                                                     | Carries the 2%? | Source                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| -------------------------------------------------------------------------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Electric customer charge and distribution                                  | Yes             | Case 9888 (Docket 331766), Frain Direct, Exhibit JCF-4E: the revenue conversion factor lists "Gross Receipts Tax 2.0000%", "PSC Assessment Rate 0.3205%", "Uncollectible Factor 0.6424%", factor 1.42177. Case 9692, which set today's rates, does the same: Frain Direct (ML 301409), Exhibit JCF-4E (PDF pp. 77–80) lists "Gross Receipts Tax 2.0000%" for every rate-plan year, with factors 1.41608 (2021–2023) and 1.41677 (2024–2026) |
| Electric transmission (Rider 1)                                            | Yes             | Rider 1, sheet 77-A: the only transmission column is "Transm. Rate incl. GRT, PSC Assess."; note "Gross Receipts Tax (GRT) = 2% (Transmission only)"                                                                                                                                                                                                                                                                                        |
| Electric supply (SOS)                                                      | No              | Same note: "(Transmission only)". The statute excludes the sale of electricity                                                                                                                                                                                                                                                                                                                                                              |
| EmPOWER, universal service, environmental surcharge, other electric riders | Not stated      | Rider text is silent. Left as fetched                                                                                                                                                                                                                                                                                                                                                                                                       |
| Gas customer charge and delivery                                           | Yes             | Case 9692, Frain Direct (ML 301409), Exhibit JCF-4G (PDF pp. 118–119): "Gross Receipts Tax 2.0000%", factor 1.41722 for 2024–2026                                                                                                                                                                                                                                                                                                           |
| Gas choice and reliability (Rider 7)                                       | Yes             | BGE gas tariff P.S.C. Md. G-9, Rider 7: "adjusted for Gross Receipt Taxes and PSC Assessment"                                                                                                                                                                                                                                                                                                                                               |
| Gas commodity                                                              | No              | Statute excludes the sale of gas. Rider 12 grosses up for the PSC assessment only                                                                                                                                                                                                                                                                                                                                                           |
| Gas efficiency (EmPOWER), STRIDE                                           | Not stated      | Left as fetched                                                                                                                                                                                                                                                                                                                                                                                                                             |

The PSC assessment (about 0.32%) is a regulatory fee, not a tax. It stays in the rates.

### What changed

The before-tax value is the filed value times 0.98. No BGE document prints it.

| Input                                                       | Filed                                                                       | Before tax                                                             | How                                                                                                                    |
| ----------------------------------------------------------- | --------------------------------------------------------------------------- | ---------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `bge_monthly_rates_2025.yaml`, `_cy2025.yaml`               | $9.65 and $10.00; $0.04751 and $0.04859; transmission $0.01682 and $0.02322 | $9.457 and $9.80; $0.0465598 and $0.0476182; $0.0164836 and $0.0227556 | `UTILITY_EMBEDDED_REVENUE_TAXES` in `fetch_monthly_rates.py`; the file records `embedded_revenue_tax_removed`          |
| `bge_rate_case_test_year.yaml` delivery revenue requirement | $780,357,582                                                                | $764,750,430.36                                                        | Seeded value × 0.98. Customer, distribution and transmission budgets follow the rates                                  |
| `bge_default`, `bge_default_cy2025` (and `_supply`)         | Fixed $10.00                                                                | Fixed $9.80; each rate is the sum of the monthly-rate charges          | Edited by hand, as these files always were. `tests/test_md_bge_default_tariffs.py` ties them to the monthly-rate files |
| `bge_rd_default` (Schedule RD)                              | Fixed $10.32                                                                | Fixed $10.12; delivery and transmission rates × 0.98                   | `EMBEDDED_REVENUE_TAXES` in `fetch_electric_tariffs_genability.py`, refetched                                          |
| `bge_rhp_flat`, `bge_rhp_flat_scaled` (proposed R-HP)       | $10.00; 3.1¢ + 1.5¢ + 0.7¢                                                  | $9.80; $0.05208/kWh                                                    | `embedded_revenue_tax` in the `custom_rates/` config; the config keeps the proposed figures                            |
| Gas `bge_residential`                                       | $15.85; delivery $0.8963                                                    | $15.533; $0.878374                                                     | `config/tariffs/gas/embedded_revenue_taxes.yaml`                                                                       |
| Gas `cy2025/bge_residential` (report)                       | Same                                                                        | Same                                                                   | CSV rows and JSON edited by hand; the CSV still sums to the JSON                                                       |

The refetch of `bge_rd_default` also picked up Arcadia's current Schedule RD rider values for September to December 2026, which were placeholders when the file was first fetched in July 2026. October's off-peak delivery rate went from $0.0629 to $0.0488 for that reason, not because of the tax.

A rate designed on the platform for BGE is now in before-tax terms. To put it in the terms of BGE's tariff book, divide its customer charge, distribution and transmission components by 0.98.

## The 2% inside Potomac Edison's and Delmarva's rates (removed)

The same rule as for BGE: a charge loses the 2% only where a filed document shows it carries the tax, and the bill has no gross receipts tax line of its own. Both are taken out in the Arcadia-to-URDB fetch (`EMBEDDED_REVENUE_TAXES` in `fetch_electric_tariffs_genability.py`). Refetched 2026-12-20 for 2025-01-01.

| Tariff          | Charge                                                                                           | Evidence                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| --------------- | ------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `poted_default` | Fixed Distribution Charge ($6.00) and Energy Charge (distribution, $0.02287/kWh in January 2025) | Case 9695, the 2023 base rate case (ML 301935): Soltis Direct, Exhibit JAS-4 (PDF p. 79), "Conversion to Revenue Requirement Factor Development" lists "Maryland Gross Receipt Tax 2.0000%" (factor 1.4241); Valdes Direct (p. 14) grosses up a Schedule R distribution kWh increment "for Maryland gross receipts tax and the Commission assessment factor". The 2026 base rate application, Exhibit CLS-4, does the same (factor 1.4285). The bill has only the per-kWh franchise tax line |
| `poted_default` | EmPower MD Charge                                                                                | Retail tariff, EmPOWER MD Surcharge: "an adjustment for gross receipts tax and the Commission assessment factor". The November 2026 filing's revenue excluding the tax and assessment is 0.976987 of billed revenue ($1,097,322.36 of $1,123,169.87): a gross-up by 1 / (1 − 0.02 − 0.003013), so the tax is 2% of the billed rate                                                                                                                                                           |
| `poted_default` | Cogeneration PURPA Surcharge (AES Warrior Run termination)                                       | November 2026 filing: "Maryland State Gross Receipts Tax and the Maryland PSC Assessment Factor are then applied to the balance" ($1,253,748.96 on $52,486,026, a gross-up by 1 / (1 − 0.02333))                                                                                                                                                                                                                                                                                             |
| `dpl_default`   | Transmission Rate                                                                                | Case 8890 transmission filing (July 2026), Attachment F: revenue conversion factor 1 / (1 − 0.02 − 0.00333) = 1.023887                                                                                                                                                                                                                                                                                                                                                                       |
| `dpl_default`   | Demand Resource Surcharge (Rider DRS)                                                            | Rider DRS: the surcharge multiplies costs by a "Gross Receipts and PSC Assessment Gross-up Factor"                                                                                                                                                                                                                                                                                                                                                                                           |

What changed: Potomac Edison's fixed charge $6.32 → $6.20 ($6.00 × 0.98 plus the $0.32 universal service charge, which carries no tax), and its volumetric rate falls by $0.000826/kWh in every period. Delmarva's fixed charge is unchanged, and its volumetric rate falls by $0.00039 to $0.00041/kWh (2% of transmission and Rider DRS). The same applies to each `_supply` file.

Delmarva's distribution rates are not changed. Its Maryland tariff says only the Negotiated Contract Rate is "increased by the applicable Maryland Gross Receipts Tax", and no Delmarva rate case exhibit that breaks down the conversion factor was found (Case 9424's is a single 1.71455).

## Still inside the rates

The 2% is owed on delivery revenue by every investor-owned utility. It was not removed from these rates because no filed document was found that shows which rates carry it and at what effective rate. They are known departures from the before-tax rule. A with-tax value of these rates is the same as the before-tax value: no tax is added back to them.

| Tariff                                                               | What is known                                                                                                                                                                                                                                                                                                                                                                                           | What would settle it                                          |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| BGE electric riders (EmPOWER and others), BGE gas EmPOWER and STRIDE | Statute puts these surcharges in the tax base. Rider text does not say whether each rate is grossed up                                                                                                                                                                                                                                                                                                  | BGE's surcharge workpapers                                    |
| Washington Gas                                                       | Base rates carry the tax at the rate in effect when they were set (the effective rate is not stated; Case 9704's conversion factor, 1.4277, is not broken down); a "Gross Receipts Tax Surcharge" covers later changes (Rate Schedule 1, Sixth Revised Page 5). The bill shows that surcharge on the distribution and system charges. Its rate is not published and it is not in the Rate Acuity report | The conversion factor in WGL's last rate case                 |
| Columbia Gas of Maryland                                             | IRIS surcharge factor "represents the gross-up factor for bad debt expense, regulatory fees and gross receipts", and is reset to the base rate case's factor (tariff sheet 109). The gross-up applies to the return and depreciation parts of the surcharge only, so the tax's share of the billed rate is not known                                                                                    | Columbia's rate case conversion factor and the IRIS workpaper |
| Chesapeake Utilities                                                 | The energy efficiency rider is "adjusted for applicable Gross Receipts Tax" (sheets 7.402 to 7.403), but it is not a row in the Rate Acuity report, so no tariff holds it. Base rates not stated; Case 9722 exhibits not found                                                                                                                                                                          | Case 9722 rate case exhibit                                   |
| Potomac Edison (`poted_default`)                                     | Transmission Charge: no source. The rest is removed (above)                                                                                                                                                                                                                                                                                                                                             | A transmission rate filing                                    |
| Delmarva (`dpl_default`)                                             | Customer and distribution charges, EmPOWER and other riders: no source. Transmission and Rider DRS are removed (above)                                                                                                                                                                                                                                                                                  | Rate case exhibit                                             |
| Pepco                                                                | Nothing to remove: the tax is a line, and Pepco's conversion factor excludes it (Case 9820, Nelson Rebuttal p. 45; Order 92607)                                                                                                                                                                                                                                                                         | None                                                          |
| SMECO, Choptank, Somerset, municipals                                | Exempt from the 2% by statute                                                                                                                                                                                                                                                                                                                                                                           | None                                                          |
| UGI (Maryland)                                                       | No Maryland tariff or filing found                                                                                                                                                                                                                                                                                                                                                                      | The tariff                                                    |

The itemized exhibits most likely sit in the PSC's document viewer, which blocks automated access (see the `mdpuc-documents` skill).

## County energy taxes

Three jurisdictions tax residential electricity and gas. The tax is a rate per kWh or per therm, billed by whichever utility delivers there. The rates below are the fiscal 2026 ones, in effect from July 1, 2025.

| Jurisdiction           | Electric       | Gas              | Where the rate comes from                                                                                                                                                                       |
| ---------------------- | -------------- | ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Baltimore City         | $0.003470/kWh  | $0.041180/therm  | The city's fiscal 2026 rates. BGE electric's "Local Tax" line is the same $0.00347/kWh; BGE's Rider 3 names no jurisdiction or rate                                                             |
| Montgomery County      | $0.0113227/kWh | $0.0974104/therm | As billed: Pepco's "Montgomery County Surcharge" and BGE's gas row from July 2025. The county's own residential rates are $0.01106 and $0.09515; both utilities bill them multiplied by 1.02376 |
| Prince George's County | $0.013663/kWh  | $0.082737/therm  | Pepco's "Prince George County Tax" line and BGE's gas row from July 2025                                                                                                                        |

No other county adds to a residential bill:

- **Anne Arundel County and Baltimore County** have an energy tax that exempts residential use (Anne Arundel County Code §4-6-104; Baltimore County Code §11-4-101).
- **St. Mary's County** set its energy and fuel tax to 0% in its fiscal 2026 budget (May 2025) and repealed it on December 8, 2026. A 2019 table lists it at 1.25%, which no longer applies.
- **Garrett County** budgets $74,500 of energy tax revenue for fiscal 2027. The legislative guide lists no energy tax for it, and the amount is a few dollars a household a year, so it is counted as zero. What it taxes was not looked into.
- The other 17 counties have no energy tax in the Department of Legislative Services' guide to local taxing authority (August 2026) or its table of fiscal 2027 budgeted local taxes.

The weighted tax for each utility is the sum over counties of the county's share of the utility's residential use times the county's rate:

| Utility                                                  | Share of residential use in a taxing jurisdiction              | Weighted county tax | Weighted by homes |
| -------------------------------------------------------- | -------------------------------------------------------------- | ------------------- | ----------------- |
| BGE electric                                             | Baltimore City 17.37%, Prince George's 6.60%, Montgomery 1.41% | $0.001663/kWh       | $0.001890/kWh     |
| Pepco                                                    | Montgomery 58.95%, Prince George's 41.05%                      | $0.012283/kWh       | $0.012290/kWh     |
| Potomac Edison                                           | Montgomery 12.77%                                              | $0.001446/kWh       | $0.001484/kWh     |
| SMECO                                                    | Prince George's 14.34%                                         | $0.001959/kWh       | $0.002039/kWh     |
| Delmarva, Choptank, Somerset, Berlin, Easton, Hagerstown | None                                                           | 0                   | 0                 |
| BGE gas                                                  | Baltimore City 31.83%, Montgomery 0.09%, Prince George's 0.03% | $0.013212/therm     | $0.013586/therm   |
| Washington Gas                                           | Montgomery 45.95%, Prince George's 42.92%                      | $0.080272/therm     | $0.076928/therm   |
| Columbia, Chesapeake, Sandpiper, Elkton, UGI             | None                                                           | 0                   | 0                 |

How the weights were made: from the ResStock release the runs use (`res_2024_amy2018_2_sb`, upgrade 0), each building's weight times its annual electricity or gas use, summed by assigned utility (`utility_assignment.parquet`) and county (`in.county_name`). Maryland has no public table of residential use by community like New York's Utility Energy Registry, so the shares come from the model's own buildings. "Weighted by homes" replaces use with the building weight alone; it is a bound on the other side, as in [ny_taxes_left_out.md](../../2026_ny_hp_rates/rates/ny_taxes_left_out.md#how-the-weights-were-made).

What is not confirmed:

- **Washington Gas, Potomac Edison and SMECO.** The county laws put the tax on every company that delivers energy in the county, but the line was not read on one of their tariffs or bills. Montgomery's billed rate for them is assumed to be the one Pepco and BGE bill.
- **BGE electric in Prince George's and Montgomery.** BGE's Arcadia file has one "Local Tax" line, at Baltimore City's rate. The weights assume BGE's customers in the two counties pay those counties' rates.
- **Baltimore City's fiscal 2026 rates** come from a search result for the city's budget, not a page read in full. The city's rate page lists fiscal 2027 ($0.003588/kWh and $0.042583/therm), which is 3.4% above the figures used, and the city indexes the tax to inflation.
- **Small samples.** Potomac Edison's Montgomery share rests on 141 buildings and BGE gas's on 3.
- **The 1.02376** on Montgomery's rates was not traced to a source.

## Adding the taxes back

For a bill column that includes tax, such as one that reproduces figures in filed testimony:

- **BGE electric:** divide the customer charge, distribution and transmission revenue by 0.98, then add $0.00062/kWh franchise tax and $0.001663/kWh county tax (weighted).
- **BGE gas:** divide the customer charge, delivery and Rider 7 revenue by 0.98, then add $0.00402/therm franchise tax and $0.013212/therm county tax (weighted).
- **Pepco:** add 2.0408% of delivery charges (base distribution, transmission, EmPOWER, universal service, environmental surcharge), then $0.00062/kWh and $0.012283/kWh county tax (weighted).
- **Washington Gas, Columbia, Chesapeake:** add the franchise rider from the table above. For Washington Gas, also add $0.080272/therm county tax (weighted).
- **Potomac Edison:** divide the fixed distribution charge, the distribution energy charge, EmPOWER and the PURPA surcharge by 0.98, then add $0.00062/kWh and $0.001446/kWh county tax (weighted).
- **Delmarva:** divide transmission and Rider DRS by 0.98, then add $0.00062/kWh.
- **Hagerstown, Easton:** add $0.00062/kWh.
- **SMECO:** add $0.001959/kWh county tax (weighted).

The county figures are per unit, so they are added after the division by 0.98 and are not divided themselves.

## Results that used the old inputs

Nothing was re-run for this change. Until a batch is re-run:

- Every derived BGE tariff in `config/tariffs/electric/` (`*_calibrated`, `bge_hp_*`, `bge_non-hp_*`, `bge_icos_*`) and `bge_hp_vs_non-hp.yaml` came from the with-tax inputs.
- Testimony batches billed gas from the old `tariffs/gas/` files: 2,568 buildings on `bge_residential` and 258 on Washington Gas, with the county taxes and franchise fee in the gas bill.
- Report batches (`md_20261217_report_a`, `md_20261218_report_a`) used BGE electric and gas rates that include the 2%, next to Pepco rates that do not.

## Sources

- Md. Code, Tax-General §§8-401 to 8-409; COMAR 18.08.01 (reprinted in SDAT's 2024 Franchise Tax Booklet).
- BGE: Case 9888 Frain Direct (Exhibit JCF-4E) and Karas Direct (Exhibit JAK-2, Sheet E-16: the bill lists only the per-kWh franchise tax); electric Rider 1; gas Riders 7 and 12; Case 9692 Frain Direct (MailLog 301409, Exhibits JCF-4E and JCF-4G) and Staff DR03-01 Attachment 3.
- Pepco: Md. tariff Schedule R and Rider SOS; Case 9820 Nelson Rebuttal and Order 92607.
- Washington Gas P.S.C. Md. No. 6; Columbia Gas P.S.C. Md. No. 12; Chesapeake Utilities P.S.C. Md. No. 1; Potomac Edison retail tariff, Case 9695 Soltis Direct (MailLog 301935, Exhibit JAS-4) and Valdes Direct, 2026 base rate application (Exhibit CLS-4) and November 2026 EmPOWER and Cogeneration PURPA surcharge filings; Delmarva P.S.C. Md. No. 12 (Rider DRS) and Case 8890 transmission filing (Attachment F); Case 9704 Appendix A (Washington Gas); Case 9424 Order 88033 (Delmarva).
- County energy taxes: Department of Legislative Services, "Guide to Local Government Taxing Authority" (August 2026), entries for Anne Arundel, Baltimore City, Baltimore County, Montgomery, Prince George's and St. Mary's; DLS, "Factors Affecting Local Fiscal Capacity" (October 30, 2026), p. 26, "Other Local Taxes - FY 2027 Budgeted"; Baltimore City Bureau of the Budget and Management Research, city tax rates, <https://baltimorecity.gov/bbmr/city-tax-rates>; BGE electric Rider 3; Maryland Association of Counties, FY2020 budget and tax rate survey, Table 8.6 (the 2019 St. Mary's rate); "St. Mary's Wipes Energy Tax Off the Books", Southern Maryland Chronicle, December 9, 2026, <https://southernmarylandchronicle.com/2026/12/09/st-marys-repeals-energy-and-fuel-tax/>.
