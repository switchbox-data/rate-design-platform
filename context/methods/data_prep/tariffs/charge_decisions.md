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

Why:

- **It is not a cost of serving customers.** The utility collects the tax and remits it. It is not in the rate-case revenue requirement and it has no marginal cost, so the Bill Alignment Test has nothing to allocate.
- **It would inflate the top-ups.** Top-up revenue is rate times load. A tax left inside a top-up rate adds the tax to the delivery or supply revenue requirement.
- **Bills are compared with each other.** A heat pump's savings are a home's gas bill against its added electric bill. If the gas tariff includes tax and the electric tariff does not, the switch looks better than it is. Leaving taxes out of both keeps bills comparable across fuels, utilities, states and rate-case figures.
- **Many taxes depend on where the customer lives.** County and municipal taxes (BGE's county energy taxes, for example) vary within one utility, and the platform does not model where in a utility a building is.

How the tax appears decides how it is removed:

| How the tax appears                    | Examples                                                                                                                                       | What we do                                                                                                                                                                                              |
| -------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Its own line, a percentage of the bill | ConEd Gross Receipts Tax; Rhode Island Gross Earnings Tax                                                                                      | `exclude_percentage`                                                                                                                                                                                    |
| Its own line, $/kWh or $/month         | BGE Franchise Tax and Local Tax; Pepco Gross Receipts Tax, Delivery Tax Surcharge and county surcharges; ConEd GRT $/kWh lines; PSEG-LI PILOTs | `exclude_tax` (New York's files use `exclude_trueup`, labelled tax)                                                                                                                                     |
| Inside every rate, with no line        | New Jersey Sales and Use Tax: PSE&G's tariff multiplies each charge by 1.06625                                                                 | No decision can exclude it. `fetch_monthly_rates.py` divides every rate by one plus the tax rate (`UTILITY_EMBEDDED_SALES_TAX_RATES`) and writes `embedded_sales_tax_removed` in the monthly-rate file. |

For a tax inside every rate:

1. Find the tariff's own statement that the tax is in every charge and at what rate, and record it in the utility's decision doc.
2. Add the utility to `UTILITY_EMBEDDED_SALES_TAX_RATES`. The fetch divides each tariff rate by one plus the tax rate and rounds to the precision the tariff prints (six decimals for $/kWh, cents for $/month), which recovers the tariff's printed pre-tax figure.
3. Check the fetched rates against the pre-tax column of the tariff.

The `{utility}_discovered.json` and `{utility}_charge_decisions.json` files keep Arcadia's `sample_rate` as returned, tax included. Only the monthly-rate file, and everything built from it, is before tax.

Gas tariffs follow the same rule. How the RateAcuity fetch removes each kind of tax is in [gas_tariff_fetch.md, Rates are before tax](gas_tariff_fetch.md#rates-are-before-tax).

**Known departure.** The Maryland gas tariffs still include $/therm tax rows: BGE's county energy taxes, and the franchise tax riders of Chesapeake Utilities and Columbia Gas of Maryland. RDP-319 removes them.

Not covered by this rule:

- **Taxes that are the utility's own cost.** Income, property and corporation business taxes recovered through base rates are part of the cost of service and stay in the rates. PSE&G's tariff, for example, includes New Jersey Corporation Business Tax in its service and distribution charges (Standard Terms 16.2).
- **Credits that return tax savings.** PSE&G's Tax Adjustment Credit and Pepco's Rider ERR are revenue offsets, not taxes. The state taxonomy classifies them.
- **Taxes inside a single supply price that cannot be separated.** Maryland's Standard Offer Service generation rate includes applicable taxes, and Arcadia gives one rate for it (`md_residential_charges_in_bat.md`). That rate is used as it is.
