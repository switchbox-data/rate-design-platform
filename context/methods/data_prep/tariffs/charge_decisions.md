# Charge decisions: delivery or supply

Every charge on a utility's default residential tariff gets one decision in `{utility}_charge_decisions.json`. The state taxonomy docs in `context/methods/bat_mc_residual/` (`ny_`, `ri_`, `ct_`, `md_residential_charges_in_bat.md`) say whether a charge is included at all: base rates are `already_in_drr`, true-ups, taxes, eligibility-gated and redundant lines are `exclude_*`, and everything else is a top-up.

This document gives the one rule, for every state, for which revenue requirement a top-up goes to: delivery (`add_to_drr`) or supply (`add_to_srr`). State and utility decision docs cite the step that decided each charge instead of restating the reasoning.

## The rule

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
