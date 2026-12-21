# Rhode Island: the gross earnings tax is left out of the tariffs, and how to add it back

Every Rhode Island tariff, monthly-rate file, revenue requirement and bill in the platform is before tax ([charge_decisions.md, Taxes](../../../methods/data_prep/tariffs/charge_decisions.md#taxes)). The one tax a Rhode Island Energy residential customer pays on the bill is the Gross Earnings Tax. The formulas for with-tax values are in [with_tax_values.md](../../../methods/data_prep/tariffs/with_tax_values.md).

Nothing here is applied by any code yet. Issue #656 adds the with-tax values.

## The tax

Rhode Island taxes a public service corporation's gross earnings (R.I. Gen. Laws §44-13-4): 4% for an electric company and 3% for a gas company. Rhode Island Energy bills it as a line on top of its rates.

| Fuel     | Statutory rate | Billed as (rate ÷ (1 − rate)) | Base                                | Source for the billed percentage                                                                             |
| -------- | -------------- | ----------------------------- | ----------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Electric | 4%             | 4.166667%                     | The whole bill, delivery and supply | Arcadia's "Gross Earnings Tax" line on tariff A-16 (`exclude_tax` in `rie_charge_decisions.json`)            |
| Gas      | 3%             | 3.0928%                       | The whole bill                      | Derived from the statute. The gas tariff says the tax is billed as a separate line but prints no percentage. |

The tax is the same everywhere in the state, so there is no weighting.

## What is before tax

- **Electric tariff and monthly rates.** The Gross Earnings Tax line is excluded; every other rate is the tariff rate.
- **Electric delivery revenue requirement.** $159,405,721 (`ri/config/rev_requirement/rie_rate_case_test_year.yaml`), read in the rate case's Book 21, Exhibit PRB-1-ELEC. The exhibit shows the Gross Earnings Tax as a line of its own ($52,672,291 for the whole company), outside the residential figure.
- **Gas tariffs.** The gas tariff says so itself: "Unless otherwise indicated, all rates exclude an amount necessary for the payment of Rhode Island Gross Earnings Tax. An amount necessary for the payment of Rhode Island Gross Earnings Tax will be separately identified on bills rendered to customers" (RIPUC RIE-GAS No. 101, Section 1, Schedule C, Sheet 1). Each residential rate sheet makes its rates subject to that schedule. The RateAcuity reports for the heating and non-heating schedules have no tax or percentage row, and the fetch applies none.

## Adding the tax back

- **Electric bill, rate or revenue requirement:** multiply by 1.04166667 (the same as dividing by 0.96). Delivery and supply both carry it.
- **Gas bill or rate:** multiply by 1.030928 (divide by 0.97).

Apply it after any low-income discount, because the tax is on what is billed.

## Gaps

- The gas percentage, 3.0928%, is the 3% statutory rate grossed up the way the electric 4% becomes 4.166667%. The tariff prints no percentage, so a gas bill is the only place to see it.
- Rhode Island exempts residential electricity and gas from sales tax (R.I. Gen. Laws §44-18-30(21); regulation 280-RICR-20-70-57.6). This comes from search results; the statute was not read in full.

## Sources

- R.I. Gen. Laws §44-13-4, rate of taxation: <https://webserver.rilegislature.gov/Statutes/TITLE44/44-13/44-13-4.htm>
- Rhode Island Energy gas tariff, RIPUC RIE-GAS No. 101, effective September 1, 2026: <https://ripuc.ri.gov/sites/g/files/xkgbur841/files/2026-08/Gas%20Service%20Tariff%20No.%20101_Effective%2009-01-2026.pdf>
- Rhode Island Energy rate case, Book 21, Exhibit PRB-1-ELEC (page references are in `rie_rate_case_test_year.yaml`)
- [ri_residential_charges_in_bat.md](../../../methods/bat_mc_residual/ri_residential_charges_in_bat.md), Gross Earnings Tax
