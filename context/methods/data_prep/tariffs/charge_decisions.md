# Charge decisions: delivery or supply, and taxes

Every charge on a utility's default residential tariff gets one decision in `{utility}_charge_decisions.json`. The state taxonomy docs in `context/methods/bat_mc_residual/` (`ny_`, `ri_`, `ct_`, `md_residential_charges_in_bat.md`) say whether a charge is included at all: base rates are `already_in_drr`, true-ups, taxes, eligibility-gated and redundant lines are `exclude_*`, and everything else is a top-up.

This document gives two rules that hold in every state. The first decides which revenue requirement a top-up goes to: delivery (`add_to_drr`) or supply (`add_to_srr`). The second says that taxes passed through on the bill are left out ([Taxes](#taxes)). State and utility decision docs cite the rule that decided each charge instead of restating the reasoning.

The decisions apply to the rates Arcadia returns. Where Arcadia's rate for a month differs from the utility's tariff, the rate is corrected separately: see [rate_corrections.md](rate_corrections.md).

## Delivery or supply: the rule

Apply the steps in order. The first one that applies decides.

1. **Transmission is delivery.** A charge that recovers FERC-regulated transmission service (PJM Network Integration Transmission Service, ISO-NE Regional Network Service, transmission enhancement charges, and their adjustments) is `add_to_drr`, whichever part of the bill carries it.
2. **Every other charge follows who pays it.** Ask: does a customer who switches to a competitive supplier stop paying this charge to the utility?
   - No, every customer on the schedule pays it whoever supplies their energy: `add_to_drr`.
   - Yes, only customers on the utility's default supply pay it: `add_to_srr`.

Default supply is the utility's own supply service: Basic Generation Service in New Jersey, Standard Offer Service in Maryland, Standard Service in Connecticut, Last Resort Service in Rhode Island, and full service (the Market Supply Charge or its equivalent) in New York.

## Why this rule

The two revenue requirements feed two kinds of run. A delivery run sets delivery revenue against delivery marginal costs: distribution, sub-transmission and bulk transmission. A run with `run_includes_supply` adds supply revenue and the supply marginal costs: energy, capacity and ancillary services (`rate_design/hp_rates/run_scenario.py`). A charge has to sit on the side where its payers and its marginal costs are.

- **Step 2.** The delivery tariff has to equal the delivery bill of a customer who shops for supply, and the supply revenue requirement has to equal what default-supply customers pay the utility for supply. A charge every customer pays, placed on the supply side, would drop out of delivery-only runs although no customer can avoid it.
- **Step 1.** States put transmission in different parts of the bill. Maryland and New Jersey bill it inside default supply, so a shopping customer pays it through their supplier. Connecticut and Rhode Island bill it as a delivery charge. New York recovers it in base delivery rates. Step 2 alone would make the side depend on that layout. The platform models transmission the same way everywhere: the bulk transmission marginal cost is a delivery marginal cost. Transmission revenue therefore goes on the delivery side in every state, so the delivery residual is revenue minus marginal cost for the same set of costs.

## What does not decide the side

- **What the charge pays for.** Generation-related costs that all customers pay are delivery: stranded generation costs (Connecticut's Competitive Transition Assessment, PSE&G's Non-utility Generation Charge), mandated contracts and credits (Rhode Island's Long Term Contracting charge, Connecticut's non-bypassable FMCC, PSE&G's Zero Emission Certificate charge), and solar and efficiency programs.
- **The policy behind it.** The same policy lands on different sides when states collect it differently. New York's Clean Energy Standard obligation falls on each load-serving entity per MWh, so the utility charges it only to its own supply customers: supply. New Jersey's ZEC charge is collected by the distribution utility from all customers: delivery. Rhode Island's Renewable Energy Standard charge is supply; Connecticut's Renewable Energy Investment charge is delivery.
- **The charge's name.** `classify_charges.py` once sent Connecticut's Renewable Energy charge to supply because a Rhode Island name rule matched it (`ct_residential_charges_in_bat.md`).
- **Arcadia's `chargeClass`.** It is Arcadia's label, and it disagrees with this rule in both directions: Arcadia labels PSE&G's transmission charge `SUPPLY` (delivery by step 1) and Rhode Island Energy's Last Resort Adjustment Factor `DISTRIBUTION` (supply by step 2).

## Evidence for step 2

Use the first source that answers the question:

1. **The tariff's applicability language.** For example "not applicable to customers taking Third-Party Service" (Connecticut, FMCC Generation), or "non-bypassable ... for all customers" (PSE&G, ZEC, Sheet 61).
2. **Where the tariff or bill lists the charge.** Under the delivery charges of the rate schedule, or on the default supply sheets.
3. **The regulator's or consumer advocate's description**, such as the Connecticut Office of Consumer Counsel's bill guide.

Where no retail choice exists, use source 2: charges the tariff lists as part of the power supply charge are supply.

## How earlier decisions map to the rule

From the `add_to_drr` and `add_to_srr` entries in each state's `charge_decisions/*.json`.

| State | Charge                                                                                                                                               | Step | Who pays                                | Side     |
| ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ---- | --------------------------------------- | -------- |
| NY    | Transmission                                                                                                                                         | 1    | In base delivery rates                  | Delivery |
| NY    | System Benefits Charge, CES Delivery, DLM, EV Make Ready, Energy Storage, §18-a surcharge, VDER cost recovery, arrears and late-payment recovery     | 2    | All delivery customers                  | Delivery |
| NY    | Supply commodity, Merchant Function Charge, CES Supply                                                                                               | 2    | Full-service customers only             | Supply   |
| RI    | Transmission Charge                                                                                                                                  | 1    | All customers, billed as delivery       | Delivery |
| RI    | Energy Efficiency, RE Growth, Long Term Contracting, LIHEAP Enhancement, Net Metering, Storm Fund, Arrearage, O&M, CapEx and Pension factors         | 2    | All delivery customers                  | Delivery |
| RI    | Last Resort Service, Last Resort Adjustment Factor, Renewable Energy Standard charge                                                                 | 2    | Last Resort Service customers only      | Supply   |
| CT    | Transmission Charge                                                                                                                                  | 1    | All customers, billed as delivery       | Delivery |
| CT    | Conservation Adjustment Mechanism, Renewable Energy Investment, non-bypassable FMCC, Competitive Transition Assessment, Electric System Improvements | 2    | All delivery customers                  | Delivery |
| CT    | Generation Service Charge, bypassable FMCC                                                                                                           | 2    | Standard Service customers only         | Supply   |
| MD    | Transmission Rate Adjustment                                                                                                                         | 1    | Billed with Standard Offer Service      | Delivery |
| MD    | EmPOWER Maryland, Universal Service, Environmental Surcharge, RGGI Rate Credit, RSP charge                                                           | 2    | All delivery customers                  | Delivery |
| MD    | Standard Offer Service generation                                                                                                                    | 2    | Standard Offer Service customers only   | Supply   |
| NJ    | BGS transmission                                                                                                                                     | 1    | Billed with Basic Generation Service    | Delivery |
| NJ    | Societal Benefits, Green Programs Recovery, Solar Pilot Recovery, ZEC, Non-utility Generation, COVID-19 recovery                                     | 2    | All delivery customers                  | Delivery |
| NJ    | BGS energy                                                                                                                                           | 2    | Basic Generation Service customers only | Supply   |

Step 1 settles the question the Maryland doc left open (whether transmission top-ups should follow the bill, where it is supply, or the marginal-cost pipeline, where it is delivery).

## Known departure

PSEG-LI's Securitization Charge and Securitization Offset are `add_to_srr` in `psegli_charge_decisions.json`. That decision followed Arcadia's `SUPPLY` label. The Utility Debt Securitization Authority's bond offering statements describe the charge as non-bypassable and tied to transmission and distribution service, so step 2 would make it `add_to_drr`. The decision has not been changed. Check it against LIPA's tariff before the next PSEG-LI run.

## Taxes

**Rule.** Every charge value in every tariff the platform builds is the **before-tax** value: electric and gas, every state, every project. A tax that is charged on the customer's bill and passed through to a government is left out of every tariff JSON, monthly-rate file and revenue requirement. Bills from platform runs, CAIRO's and the master bills, are before tax in every state.

The sources do not follow this on their own. Arcadia, RateAcuity and utility price tables often give a rate with tax included, or list a tax as a row of its own. Whoever fetches a tariff has to find out which, for each utility and sometimes for each row, and check the result against the before-tax figure the tariff prints.

A before-tax value must give its source figure back when the taxes taken out of it are put back. `just s <state> validate-tax-removal` checks this for every raw gas report and for every figure in the state's `config/taxes/source_values.yaml`, and the gas and monthly-rate fetches check what they fetch. When a value is read from a filed document, add it to `source_values.yaml` with the taxes inside it, even when there are none. See [with_tax_values.md](with_tax_values.md#the-tax-removal-check).

Why:

- **It is not a cost of serving customers.** The utility collects the tax and remits it. It is not in the rate-case revenue requirement and it has no marginal cost, so the Bill Alignment Test has nothing to allocate.
- **It would inflate the top-ups.** Top-up revenue is rate times load. A tax left inside a top-up rate adds the tax to the delivery or supply revenue requirement.
- **Bills are compared with each other.** A heat pump's savings are a home's gas bill against its added electric bill. If the gas tariff includes tax and the electric tariff does not, the switch looks better than it is. Leaving taxes out of both keeps bills comparable across fuels, utilities, states and rate-case figures.
- **Many taxes depend on where the customer lives.** County and municipal taxes (BGE's county energy taxes, for example) vary within one utility, and the platform does not model where in a utility a building is.

How the tax appears decides how it is removed:

| How the tax appears                                                   | Examples                                                                                                                                                                                                                                                                                                                                                                | What we do                                                                                                                                                                                              |
| --------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Its own line, in any unit: a percentage of the bill, $/kWh or $/month | ConEd Gross Receipts Tax (a percentage that depends on the municipality); Rhode Island Gross Earnings Tax (4.166667%); PSEG Long Island's increase in rates to recover gross receipts tax PILOTs in cities and incorporated villages (a percentage); BGE Franchise Tax and Local Tax; Pepco Gross Receipts Tax components, Delivery Tax Surcharge and county surcharges | `exclude_tax`, master type "Tax pass-through"                                                                                                                                                           |
| Inside every rate, with no line                                       | New Jersey Sales and Use Tax: PSE&G's tariff multiplies each charge by 1.06625                                                                                                                                                                                                                                                                                          | No decision can exclude it. `fetch_monthly_rates.py` divides every rate by one plus the tax rate (`UTILITY_EMBEDDED_SALES_TAX_RATES`) and writes `embedded_sales_tax_removed` in the monthly-rate file. |
| Inside some rates, with no line, as a share of what is billed         | Maryland's 2% gross receipts tax in BGE's customer, delivery and transmission charges; Connecticut's 6.8% gross earnings tax in Eversource's customer and distribution charges                                                                                                                                                                                          | No decision can exclude it. Each rate that carries it is multiplied by one minus the tax rate (see "For a revenue tax inside a rate" below).                                                            |

`exclude_tax` names the reason, not the unit, so the `exclude_tax` entries of a utility's `charge_decisions.json` are the tax lines Arcadia carries. They are not always the amount to add back: New York's lines are one municipality's percentages, and five New York utilities have no line at all. How to turn any before-tax value into a with-tax one, with the factor for every state and utility, is in [with_tax_values.md](with_tax_values.md); every tax item, classified, is in [tax_inventory.md](tax_inventory.md). Two things to know when reading the decisions:

- **`exclude_percentage` is not a tax decision.** It marks a charge that would be kept if the pipeline could apply a percentage of the bill (`fetch_monthly_rates.py` handles $/kWh, $/month and $/day only). `classify_charges.py` gives a percentage charge its own reason first: a tax is `exclude_tax`, a reconciliation is `exclude_trueup`, an eligibility-gated line is `exclude_eligibility`. What is left is `exclude_percentage`, with `_exclude_reason` saying what it would have been. Two PSEG Long Island charges are in that group and are **not taxes**: the Shoreham Property Tax Settlement Factor (2.3534% in Suffolk County, zero elsewhere), which repays the bonds that funded a property-tax settlement (LIPA Tariff, Leaf 172), and the New York State Assessment Factor (0.212%), which recovers the Public Service Law §18-a assessment (Leaf 182H). Neither is in the before-tax bills, and neither is added back with the taxes.
- **`sample_rate` is what the line charges per unit.** Arcadia bills `rateAmount × calculationFactor × quantity`. Pepco's four Gross Receipts Tax components carry the charge they tax as `rateAmount` ($8.44 for the customer charge) and 0.020408 as the factor, so discovery records `sample_rate` as the product ($0.17224352) and keeps `calculation_factor` next to it.

For a tax inside every rate:

1. Find the tariff's own statement that the tax is in every charge and at what rate, and record it in the utility's decision doc.
2. Add the utility to `UTILITY_EMBEDDED_SALES_TAX_RATES`. The fetch divides each tariff rate by one plus the tax rate and rounds to the precision the tariff prints (six decimals for $/kWh, cents for $/month), which recovers the tariff's printed pre-tax figure.
3. Check the fetched rates against the pre-tax column of the tariff.

For a revenue tax inside a rate (a gross receipts or gross earnings tax the utility owes on what it bills, recovered inside the rate instead of on a line):

1. Find a filed source for the tax rate and for each charge that carries it: a rate exhibit that prints the rate with and without the tax, a tariff sheet that says the rate includes it, or a revenue conversion factor in a rate case. A statute that taxes the utility's revenue is not enough on its own to say which rates carry the tax. Record the sources in the project's decision doc.
2. List only the sourced charges. The tax is a share of the billed amount, so the before-tax rate is the billed rate × (1 − tax rate). Where it is listed depends on how the tariff is built:

   | Build route                                                     | Where the tax is listed                                                                    |
   | --------------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
   | Monthly-rate file (`fetch_monthly_rates.py`)                    | `UTILITY_EMBEDDED_REVENUE_TAXES`; the file records it under `embedded_revenue_tax_removed` |
   | Arcadia to URDB (`fetch_electric_tariffs_genability.py --urdb`) | `EMBEDDED_REVENUE_TAXES`, by tariff key and rate name                                      |
   | Custom flat tariff (`create_custom_flat_tariff.py`)             | `embedded_revenue_tax` block in the `custom_rates/*.yaml` config                           |
   | Gas, RateAcuity (`fetch_gas_tariffs_rateacuity.py`)             | `embedded_revenue_taxes.yaml` next to `rateacuity_tariffs.yaml`                            |
   | Hand-written tariff JSON or monthly-rate file                   | Restate the values by hand and say so in the file's header or description                  |

   Each route stops with an error if a listed charge is missing from the fetched tariff.
3. Take the tax out of the rate-case revenue requirement too. Billing determinants times with-tax rates give with-tax revenue, so a revenue requirement built that way is multiplied by one minus the tax rate, or replaced with the before-tax figure the filing prints.
4. Record in the decision doc how to add the tax back.

The rates are not rounded to the tariff's printed precision, because no tariff prints the before-tax figure. They keep eight decimals.

The `{utility}_discovered.json` and `{utility}_charge_decisions.json` files keep Arcadia's `sample_rate` as returned, tax included. Only the monthly-rate file, and everything built from it, is before tax.

Gas tariffs follow the same rule. How the RateAcuity fetch removes each kind of tax is in [gas_tariff_fetch.md, Rates are before tax](gas_tariff_fetch.md#rates-are-before-tax).

**Known departures.** A revenue tax is removed only where a filed source shows which rates carry it and at what share. Where the tax is known or likely to be inside a rate but no source settles it, the rate is left as fetched, and its with-tax value is the same as its before-tax value. These rates:

- **Maryland.** BGE's riders other than the sourced charges; Washington Gas and Chesapeake base rates; Columbia's IRIS surcharge; Potomac Edison's transmission charge; Delmarva's distribution rates and riders other than transmission and Rider DRS; UGI. What was checked for each is in [md_taxes_left_out.md](../../../decisions/2026_md_hp_rates/rates/md_taxes_left_out.md).
- **Connecticut.** The gas utilities' rates and Eversource's transmission charge. United Illuminating has no tariff in the library ([ct_taxes_left_out.md](../../../decisions/2026_ct_hp_rates/rates/ct_taxes_left_out.md)).

Checked and clean (December 2026):

- **New York.** The utilities add the Tax Law §186-a gross revenue tax and the municipal taxes as a surcharge on top of the tariff rates, and Arcadia's rates are the tariff rates. Only ConEd's surcharge appears in Arcadia, and it is excluded (`exclude_tax`). PSEG Long Island recovers its gross receipts tax PILOTs as a percentage increase in cities and incorporated villages (LIPA Tariff, Leaf 170), also `exclude_tax`. Evidence, by utility:
  - National Grid: "Rates shown above are exclusive of gross receipts taxes" (PSC 220 statements, e.g. Statement of Other Delivery Surcharges, October 2025); Rule 32 adds the tax as a factor.
  - O&R: Statement of Increase in Rates and Charges (PSC 4 Gas, Statement 72) increases the rates by dividing them by surcharge factors.
  - NYSEG and RG&E: General Information §6 (RG&E §4.5) increases the rates by the percentages on the Tax Surcharge Percentages statement. The Arcadia rates match the published tariff figures ($19.00 customer charge and $0.09507/kWh for NYSEG SC1, as in Case 25-E testimony).
  - ConEd: General Rule 30 and the annual Statement of Percentage Increase.
  - Central Hudson: PSC No. 15 Electricity, General Information Section 30 ("Increase in Rates Applicable in Municipality Where Service is Supplied"): rates "shall be increased to reflect the aggregate percentage rate of taxes imposed on the Company's revenues" under Tax Law §186-a, General City Law §20-b and Village Law §5-530, by factors set out in statements filed with the Commission. Service Classification No. 1 applies it ("Increase in Rates and Charges"). The library's $22.50 and $0.13860/kWh are the tariff's printed rates (leaf 165). Tariff from the IEDR public bucket (`rate-tariffs/central-hudson/electric/15/`), since cenhud.com does not load from this machine.
  - Gas, all nine utilities in the library: KEDLI's tariff (PSC 1 Gas, "Increase in Rates and Charges Applicable in Municipality Where Service is Supplied") increases the rates by the revenue taxes; ConEd's gas GRT statement (PSC 9, Statement 68) applies percentage increases to the rates; the Rate Acuity reports for Central Hudson, KEDNY, National Fuel, National Grid, NYSEG, O&R and RG&E list the revenue tax surcharge as its own percentage row, which the fetch does not apply (no `--apply-percentages` for New York).
  - The percentages to add back for each utility, weighted over its municipalities, and the local sales tax on residential energy are in [ny_taxes_left_out.md](../../../decisions/2026_ny_hp_rates/rates/ny_taxes_left_out.md).
- **Rhode Island.** The Gross Earnings Tax is a line, excluded (`exclude_tax`). See [ri_taxes_left_out.md](../../../decisions/2026_ri_hp_rates/rates/ri_taxes_left_out.md).
- **New Jersey.** The gross receipts tax was replaced by the Sales and Use Tax and the Corporation Business Tax in 1998; the sales tax is divided out.

Not covered by this rule:

- **Taxes that are the utility's own cost and do not depend on what a customer is billed.** Income, property and corporation business taxes recovered through base rates are part of the cost of service and stay in the rates. A gross receipts or gross earnings tax is different: it is a fixed share of every bill, a utility in the same state may show it as a line (Pepco) or put it inside the rate (BGE), and it is removed either way. PSE&G's tariff, for example, includes New Jersey Corporation Business Tax in its service and distribution charges (Standard Terms 16.2).
- **Credits that return tax savings.** PSE&G's Tax Adjustment Credit and Pepco's Rider ERR are revenue offsets, not taxes. The state taxonomy classifies them.
- **Taxes inside a single supply price that cannot be separated.** Maryland's Standard Offer Service generation rate includes applicable taxes, and Arcadia gives one rate for it (`md_residential_charges_in_bat.md`). That rate is used as it is.
