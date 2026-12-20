# With-tax values: how a before-tax rate, bill or revenue requirement becomes a with-tax one

The platform holds every tariff, monthly-rate file, revenue requirement and bill before tax ([charge_decisions.md, Taxes](charge_decisions.md#taxes)). Issue #656 adds a with-tax version of each next to it. This file is the specification for that work: the kinds of tax, the formulas, the factor for every state, utility and fuel, what is still unknown, and the choices that have to be made before any code is written.

**Status (December 2026): nothing here is implemented.** No code adds a tax back. The choices already made are under [Decisions](#decisions); where the tax is applied in the pipeline is still open (see [Still open](#still-open)).

## The three kinds of tax

Every tax a residential customer pays on an energy bill in the five states is one of these. The kind decides the arithmetic.

| Kind             | What it is                                                                                                                                    | Before tax → with tax                               | Examples                                                                                                                                      |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| **Revenue tax**  | A share $t$ of what the utility bills, the tax itself included. The utility owes it; it is part of the utility's revenue.                     | Divide by $1 - t$, the same as adding $t / (1 - t)$ | Maryland franchise tax 2%; Connecticut gross earnings tax 6.8%; Rhode Island gross earnings tax 4%; New York gross income and municipal taxes |
| **Per-unit tax** | A fixed amount per kWh or therm, whatever the bill.                                                                                           | Add rate × quantity                                 | Maryland franchise tax $0.00062/kWh and $0.00402/therm; Montgomery and Prince George's county energy taxes                                    |
| **Sales tax**    | A share $s$ of the bill, added on top of it. The customer owes it; the utility collects it as an agent and it is never the utility's revenue. | Multiply by $1 + s$                                 | New Jersey Sales and Use Tax 6.625%; New York local sales tax on residential energy                                                           |

A revenue tax applies only to the charges that carry it, and that differs by state: delivery only in Maryland, the customer and distribution charges only in Connecticut, the whole bill in Rhode Island, delivery and commodity at different rates in New York.

## The formula

For one customer, or one utility's customers in total, over any period:

$$\text{with tax} = \left[ \sum_{c} \frac{B_c}{1 - t_c} + \sum_{q} u_q \, Q_q \right] \times (1 + s)$$

- $B_c$ is the before-tax amount of charge group $c$ (for example delivery, supply), after any low-income discount.
- $t_c$ is the revenue tax rate on that group, zero if it carries none.
- $u_q$ is a per-unit tax and $Q_q$ the quantity it is charged on (kWh or therms).
- $s$ is the sales tax rate, zero if residential energy is exempt.

The order matters and is fixed: revenue taxes first, each on its own base; per-unit taxes next; sales tax last, on the total. New York's sales tax is charged on a subtotal that includes the gross receipts tax (ConEd's sample bill: "Subtotal Charges before Sales tax: Sum of Total kWh Charges, Total Fuel Adjustments, Total GRT").

Each kind of value uses the same formula:

- **A rate.** A $/kWh, $/month or $/day charge is divided by $1 - t_c$ for its group and multiplied by $1 + s$. A per-unit tax is a charge of its own.
- **A bill.** The formula as written, on the bill's delivery and supply parts.
- **A revenue requirement.** The delivery revenue requirement is $B_{\text{delivery}}$, the supply revenue requirement $B_{\text{supply}}$. The same factors apply, so with-tax bills still add up to the with-tax revenue requirement. The sales tax is included (see [Decisions](#decisions)).
- **A cross-subsidy or any other dollar output of the Bill Alignment Test.** A tax is not a cost of service, and the test itself stays before tax. Where one percentage applies to a whole bill component, a with-tax cross-subsidy is the before-tax one times the same factor.

Two properties follow and are worth testing:

1. With every tax rate set to zero, the with-tax value equals the before-tax value.
2. If every customer of a utility has the same factors, the sum of with-tax bills equals the with-tax revenue requirement whenever the before-tax ones match.

## The factors, by state

Every tax behind these factors, classified by kind, base, how it shows up in our data and how it was removed, is in [tax_inventory.md](tax_inventory.md).

Percentages are "billed as" figures, $t / (1 - t)$, unless the row says "divide by". The linked file has the sources and the charge lists.

### Electric

| State | Utility                                        | Revenue tax                                                                                              | Per-unit tax                                      | Sales tax              | Detail                                                                                                                   |
| ----- | ---------------------------------------------- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------- | ---------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| CT    | Eversource                                     | Divide the customer charge and distribution (and Electric System Improvements at current rates) by 0.932 | None                                              | Exempt                 | [ct_taxes_left_out.md](../../../decisions/2026_ct_hp_rates/rates/ct_taxes_left_out.md)                                   |
| MD    | BGE                                            | Divide the customer charge, distribution and transmission by 0.98                                        | $0.00062/kWh; county tax $0.001663/kWh (weighted) | Exempt                 | [md_taxes_left_out.md](../../../decisions/2026_md_hp_rates/rates/md_taxes_left_out.md)                                   |
| MD    | Pepco                                          | 2.0408% of delivery charges                                                                              | $0.00062/kWh; county tax $0.012283/kWh (weighted) | Exempt                 | Same                                                                                                                     |
| MD    | Potomac Edison                                 | Divide the fixed distribution charge, distribution energy, EmPOWER and the PURPA surcharge by 0.98       | $0.00062/kWh; county tax $0.001446/kWh (weighted) | Exempt                 | Same                                                                                                                     |
| MD    | Delmarva                                       | Divide transmission and Rider DRS by 0.98                                                                | $0.00062/kWh                                      | Exempt                 | Same                                                                                                                     |
| MD    | SMECO                                          | None                                                                                                     | $0.00062/kWh; county tax $0.001959/kWh (weighted) | Exempt                 | Same                                                                                                                     |
| MD    | Hagerstown, Easton, Berlin, Choptank, Somerset | None                                                                                                     | $0.00062/kWh                                      | Exempt                 | Same                                                                                                                     |
| NJ    | PSE&G                                          | None                                                                                                     | None                                              | 6.625% on every charge | [pseg_residential_charges.md](../../../decisions/2026_nj_hp_rates/tariffs/pseg_residential_charges.md#sales-and-use-tax) |
| NY    | Central Hudson                                 | 2.258% of delivery, 0.208% of supply                                                                     | None                                              | 0.27% (weighted)       | [ny_taxes_left_out.md](../../../decisions/2026_ny_hp_rates/rates/ny_taxes_left_out.md)                                   |
| NY    | ConEd                                          | 4.564% of delivery, 2.187% of supply                                                                     | None                                              | 4.51% (weighted)       | Same                                                                                                                     |
| NY    | National Grid                                  | 2.488% of delivery, 0.429% of supply                                                                     | None                                              | 1.66% (weighted)       | Same                                                                                                                     |
| NY    | NYSEG                                          | 2.244% of delivery, 0.195% of supply                                                                     | None                                              | 1.37% (weighted)       | Same                                                                                                                     |
| NY    | O&R                                            | 2.586% of delivery, 0.527% of supply                                                                     | None                                              | 0.15% (weighted)       | Same                                                                                                                     |
| NY    | PSEG Long Island                               | 2.765% of delivery, 0.352% of supply                                                                     | None                                              | 1.50% (weighted)       | Same                                                                                                                     |
| NY    | RG&E                                           | 2.708% of delivery, 0.640% of supply                                                                     | None                                              | 0.12% (weighted)       | Same                                                                                                                     |
| RI    | Rhode Island Energy                            | 4.166667% of the whole bill                                                                              | None                                              | Exempt                 | [ri_taxes_left_out.md](../../../decisions/2026_ri_hp_rates/rates/ri_taxes_left_out.md)                                   |

New York's percentages are averages over each utility's municipalities, weighted by residential kWh, because the tax depends on the city, village or town and the platform does not model that. Maryland's county tax is the same kind of average over each utility's counties (Baltimore City, Montgomery and Prince George's tax residential energy), weighted by ResStock residential use.

### Gas

| State | Utilities                                | With tax                                                                                                               | Status                                                                                                                       |
| ----- | ---------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| CT    | CNG, SCG, Yankee, Norwich                | Same as before tax                                                                                                     | The 4% gross earnings tax is inside the rates and no source gives the share per charge                                       |
| MD    | BGE                                      | Divide the customer charge, delivery and Rider 7 by 0.98; add $0.00402/therm and $0.013212/therm county tax (weighted) | Documented                                                                                                                   |
| MD    | Washington Gas, Columbia, Chesapeake     | Add the franchise rider; for Washington Gas, also $0.080272/therm county tax (weighted)                                | Documented; base rates are left as fetched; Washington Gas county rates assumed equal to Pepco's and BGE's                   |
| NJ    | PSE&G, NJNG, South Jersey, Elizabethtown | Multiply by 1.06625                                                                                                    | Documented ([gas_tariffs.md](../../../decisions/2026_nj_hp_rates/tariffs/gas_tariffs.md#sales-and-use-tax))                  |
| NY    | Nine utilities                           | Weighted revenue tax on delivery and on supply, then weighted local sales tax (table below)                            | Documented ([ny_taxes_left_out.md](../../../decisions/2026_ny_hp_rates/rates/ny_taxes_left_out.md#weighted-gas-percentages)) |
| RI    | Rhode Island Energy                      | Multiply by 1.030928                                                                                                   | The tariff bills the tax as a separate line; the percentage is derived from the 3% statute                                   |

New York gas, weighted by residential therms:

| Utility                        | Of delivery | Of supply | Sales tax |
| ------------------------------ | ----------- | --------- | --------- |
| Central Hudson                 | 2.611%      | 0.548%    | 0.86%     |
| ConEd                          | 3.370%      | 2.162%    | 4.52%     |
| KEDLI                          | 2.645%      | 0.587%    | 1.24%     |
| KEDNY                          | 4.780%      | 2.639%    | 4.50%     |
| National Fuel                  | 3.058%      | 0.977%    | 4.22%     |
| National Grid (Niagara Mohawk) | 2.553%      | 0.492%    | 1.11%     |
| NYSEG                          | 2.595%      | 0.532%    | 1.20%     |
| O&R                            | 1.967%      | -0.081%   | 0.25%     |
| RG&E                           | 2.966%      | 0.888%    | 0.00%     |

Sales tax exemptions for residential electricity and gas: Maryland Tax-General §11-207(a), Conn. Gen. Stat. §12-412(3)(A), R.I. Gen. Laws §44-18-30(21), New York Tax Law §1105-A (state tax only). These come from search results; the statutes were not read in full.

## What is known and what is not

For each group: do we hold the before-tax value, do we know how much tax to add, and is the add-back written down?

| Group                                 | Before-tax value held                                                                                                                   | Amount to add back known                                                            | Add-back documented |
| ------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- | ------------------- |
| CT Eversource electric                | Yes                                                                                                                                     | Yes, except transmission (left as fetched)                                          | Yes                 |
| CT gas                                | No. Rates are as fetched, tax inside                                                                                                    | No                                                                                  | Yes, as a departure |
| CT United Illuminating                | No tariff in the library                                                                                                                | No                                                                                  | Yes, as a gap       |
| MD electric                           | Yes, for the sourced charges; some riders are left as fetched                                                                           | Yes; county taxes as a weighted average                                             | Yes                 |
| MD gas                                | Yes for BGE; Washington Gas, Chesapeake and UGI base rates are left as fetched                                                          | Yes for the rows and riders removed; county taxes as a weighted average             | Yes                 |
| NJ electric and gas                   | Yes                                                                                                                                     | Yes                                                                                 | Yes                 |
| NY electric tariffs and monthly rates | Yes                                                                                                                                     | Yes, as a weighted average for each utility; sales tax too                          | Yes (new)           |
| NY electric revenue requirements      | Yes for six utilities read at source or matched; RG&E's value corrected ($1,000,000 too high, RDP-329); PSEG Long Island is an estimate | Yes, the delivery percentage                                                        | Yes (new)           |
| NY gas                                | Yes                                                                                                                                     | Yes, as a weighted average for each utility                                         | Yes (new)           |
| RI electric                           | Yes                                                                                                                                     | Yes                                                                                 | Yes (new)           |
| RI gas                                | Yes; the gas tariff says its rates exclude the tax                                                                                      | Yes, derived from the statute; no tariff prints the percentage                      | Yes (new)           |
| Heating oil, propane, wood            | Not in this repo                                                                                                                        | New York's local rates are in Publication 718-R, Part 2; other states not looked at | No                  |

A rate "left as fetched" has the same value before and after tax, so both versions overstate the before-tax figure by the tax inside. These are the Known departures in [charge_decisions.md](charge_decisions.md#taxes).

## Decisions

Made by Alex Lee, December 2026:

1. **"With tax" in New York includes the local sales tax**, as New Jersey's with-tax figure includes the Sales and Use Tax.
2. **A with-tax revenue requirement includes the sales tax.** It is what residential customers pay in total toward that revenue requirement, so with-tax bills add up to it. It is not comparable to a rate-case figure, which never contains sales tax; a with-tax revenue requirement must say so where it is reported.
3. **Maryland's county energy taxes are included, weighted by county**, the way New York's municipal taxes are weighted: each utility gets one per-unit figure, the counties' rates averaged by residential use. The rates, shares and weighted figures are in [md_taxes_left_out.md](../../../decisions/2026_md_hp_rates/rates/md_taxes_left_out.md#county-energy-taxes).
4. **One statement per utility per run year.** A run year uses the percentages of one filed statement for each utility, not monthly values. The statement and its effective date are recorded with the factor.
5. **A rate left as fetched has the same value with tax as before tax.** Connecticut's gas rates and the Maryland riders listed under Known departures carry a tax that no source lets us separate. This is a limit of the data. Any with-tax figure built from them says so where it is reported.

## Still open

1. **Where the tax is applied.** Not decided. Two facts bear on it. First, every factor above is constant within a utility for a bill component, so with-tax bills and revenue requirements can be computed from before-tax outputs without another CAIRO run. Second, CAIRO's `utility_tax_rate` argument is not a route as it stands: it takes one rate for the whole bill, nothing in the platform passes it, and its call to `_apply_utility_tax` omits an argument the function needs, so a non-zero rate fails ([cairo_utility_tax_rate.md](../../../code/cairo/cairo_utility_tax_rate.md) describes the intended behavior, not the working one).

## What an implementation needs

- One machine-readable record of the factors for each state, utility and fuel, with the source of each number. Today they are only in these documents and in constants in the fetch scripts (`UTILITY_EMBEDDED_SALES_TAX_RATES`, `UTILITY_EMBEDDED_REVENUE_TAXES`, `EMBEDDED_REVENUE_TAXES`, `tax_rows.yaml`, `embedded_revenue_taxes.yaml`).
- The mapping from each state's charge lists above to the platform's bill components. New York, Rhode Island and New Jersey need only delivery and supply. Maryland and Connecticut tax some delivery charges and not others, so a with-tax delivery bill there needs the taxed charges' share of the delivery bill, or the charge-level revenue.
- The weighting scripts and statement lists under version control: New York electric and gas ([ny_taxes_left_out.md](../../../decisions/2026_ny_hp_rates/rates/ny_taxes_left_out.md#how-the-weights-were-made)) and Maryland's counties ([md_taxes_left_out.md](../../../decisions/2026_md_hp_rates/rates/md_taxes_left_out.md#county-energy-taxes)). They were run from outside the repo.
- Tests for the two properties under [The formula](#the-formula), and one worked bill per state checked against a real or filed bill. Filed figures to check against: Pepco's 2.0408% line; Eversource's "Proposed + GET" column (11.52 ÷ 0.932 = 12.36); PSE&G's "including SUT" column; Central Hudson's typical-bill appendix; ConEd's sample bill.
