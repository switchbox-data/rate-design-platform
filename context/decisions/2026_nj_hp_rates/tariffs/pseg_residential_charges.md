# 2026 NJ heat pump rates: PSE&G residential electric charges

Which PSE&G residential schedule the NJ project models, how each Arcadia charge on it is classified, what the monthly-rate files hold, how the default tariffs are built for calendar year 2025, and which buildings are billed on them. The taxonomy and decision rules are the ones in [md_residential_charges_in_bat.md](../../../methods/bat_mc_residual/md_residential_charges_in_bat.md) and [ny_residential_charges_in_bat.md](../../../methods/bat_mc_residual/ny_residential_charges_in_bat.md); each PSE&G charge is mapped to its MD or NY analog. Whether a top-up is delivery or supply follows [charge_decisions.md](../../../methods/data_prep/tariffs/charge_decisions.md). The tariff-building pipeline is [tariff_generation_pipeline.md](../../../code/data/tariff_generation_pipeline.md).

## Decision

| Item                | Choice                                                                                                                                                                                                                                                                                     |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Utility key         | `pseg` (the `std_name` in `utils/utility_codes.py`, EIA 15477). Not `psegli`.                                                                                                                                                                                                              |
| Schedule            | Rate Schedule RS only. Arcadia `masterTariffId` 577, LSE 918.                                                                                                                                                                                                                              |
| Default supply      | BGS-RSCP (Basic Generation Service, Residential Small Commercial Pricing), the RS rows of Sheet 75                                                                                                                                                                                         |
| Tariff window       | Calendar year 2025, `monthly_rates/pseg_monthly_rates_2025.yaml` (`MONTHLY_RATES_YEAR=2025` in `nj/state.env`). See [Tariff build](#tariff-build).                                                                                                                                         |
| Wider fetch         | Jan 2025 – Dec 2026, `monthly_rates/pseg_monthly_rates_2025-2026.yaml`, kept so another window can be cut without a new charge list.                                                                                                                                                       |
| Sales and Use Tax   | Removed. Arcadia's rates include the 6.625% tax; the monthly-rate file is before tax (`embedded_sales_tax_removed: 0.06625`).                                                                                                                                                              |
| Charge decisions    | `charge_decisions/pseg_charge_decisions.json`, 59 tariffRateIds under 19 rate names, from a union of discovery runs on the 1st of each month                                                                                                                                               |
| Default tariffs     | `config/tariffs/electric/pseg_default.json` (delivery) and `pseg_default_supply.json` (delivery plus BGS), month-by-month rates, before tax                                                                                                                                                |
| Distribution riders | The RS distribution rate includes the Infrastructure Advancement Program from May 1, 2025 and the Clean Energy Future–EV program from Oct 1, 2026. Neither is in the 2024 rate case revenue requirement. See [Infrastructure riders](#infrastructure-riders-inside-the-distribution-rate). |
| Tariff maps         | `config/tariff_maps/electric/pseg_default.csv` and `pseg_default_supply.csv`: every building assigned to `pseg` as its electric utility. The other 13 NJ electric utilities are not modeled and get no map. See [Tariff maps](#tariff-maps).                                               |
| Rate corrections    | May and September 2025 and July 2026 BGS transmission replaced with the tariff's rates, `rate_corrections/pseg_rate_corrections.yaml`. See [Corrections](#corrections-to-arcadias-transmission-dates).                                                                                     |

```bash
cd rate_design/hp_rates
just s nj discover-charges 2026-10-01          # one date; see "Charge list" for the 24-month union
just s nj fetch-monthly-rates                  # calendar 2025 -> pseg_monthly_rates_2025.yaml
just s nj create-default-structure-tariffs     # -> pseg_default.json, pseg_default_supply.json
just s nj create-electric-tariff-maps          # -> tariff_maps/electric/pseg_default.csv, pseg_default_supply.csv
```

## Schedule choice: RS only

| Schedule  | Arcadia ID    | Status                                                                             | Modeled? | Why                                                                                                                                                                                                                    |
| --------- | ------------- | ---------------------------------------------------------------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| RS        | 577           | Default residential schedule                                                       | Yes      | Covers every residential customer not on a closed or optional schedule.                                                                                                                                                |
| RS-TOU 3P | 3574473       | Optional, opt-in. Rates in place since Dec 8, 2025; approved in the 2023 rate case | No       | Opt-in, so ResStock cannot say who is on it. Our own HP TOU designs are built from marginal costs, not from this rate. Fetch later only if a scenario compares against it.                                             |
| RHS       | 578           | Closed since 1993 (Arcadia `closedDate` 1993-01-01), being eliminated              | No       | Grandfathered electric-heat premises only; ResStock cannot identify them. Its lower BGS rates (Sheet 75: 10.49¢ winter vs 12.11¢ for RS) are a precedent for a heating discount worth citing, not a baseline schedule. |
| RLM       | 580           | Closed to new customers once RS-TOU 3P became available (Swetz P-9E, 2023 case)    | No       | Legacy TOU; same reason as RHS.                                                                                                                                                                                        |
| WH / WHS  | 80666 / 80669 | WH closed; WHS open                                                                | No       | Separately metered controlled water-heating circuits, billed alongside RS. ResStock loads are whole-home.                                                                                                              |
| HS        | none          | Closed                                                                             | No       | Separately metered space-heating equipment; not in Arcadia's residential list.                                                                                                                                         |

## Charge decisions

**Delivery or supply.** Each top-up's side follows the cross-state rule in [charge_decisions.md](../../../methods/data_prep/tariffs/charge_decisions.md). Step 1 (transmission is delivery) decides the BGS transmission charge, which PSE&G bills inside Basic Generation Service on Sheet 76. Step 2 (who pays) decides the rest. The Societal Benefits, Green Programs Recovery, Solar Pilot Recovery, Zero Emission Certificate, Non-utility Generation and COVID-19 charges are `add_to_drr`: Sheets 93–94 list them under "Delivery Charges", combined with distribution for billing, and every RS customer pays them whoever supplies their energy. Several of them fund generation-related costs; that does not decide the side. The BGS energy charge is `add_to_srr`: Sheet 75 applies it to "Default electric supply service", so a customer of a third-party supplier does not pay it. Arcadia's `charge_class` field is not used.

Rates are before New Jersey Sales and Use Tax, as in the monthly-rate file (see [Sales and Use Tax](#sales-and-use-tax)); Arcadia's rate names still say "including SUT". Oct 2026 values; "2025" gives the calendar-2025 range.

| Master charge                              | Arcadia name                                            | Unit  | 2025                                                                       | Oct 2026                                               | Decision            | Type                 | Analog                              |
| ------------------------------------------ | ------------------------------------------------------- | ----- | -------------------------------------------------------------------------- | ------------------------------------------------------ | ------------------- | -------------------- | ----------------------------------- |
| Customer Charge                            | Service Charge                                          | $/mo  | 5.63                                                                       | 5.63                                                   | `already_in_drr`    | Base delivery        | BGE/Pepco Customer Charge           |
| Core Delivery Rate                         | Distribution Charges (including SUT), Oct–May / Jun–Sep | $/kWh | 0.044805→0.045007 (May); summer 0.077116/0.080937→0.077470/0.081291        | 0.045680; summer 0.078649 (≤600 kWh) / 0.082470        | `already_in_drr`    | Base delivery        | Pepco Energy Charge Summer/Winter   |
| Minimum Charge                             | Minimum Charge                                          | $/mo  | 5.63                                                                       | 5.63                                                   | `exclude_redundant` | Bill floor           | BGE/Pepco Minimum Charge            |
| Societal Benefits Charge                   | Societal Benefits Charge including SUT (Secondary)      | $/kWh | 0.009295→0.009212 (Feb 15)→0.010655 (Oct)                                  | 0.009794                                               | `add_to_drr`        | Program surcharge    | NY SBC; BGE Universal Service       |
| Green Programs Recovery Charge             | Green Programs Recovery Charge                          | $/kWh | 0.006189→0.007549 (Jun)                                                    | 0.007549                                               | `add_to_drr`        | Program surcharge    | EmPOWER Maryland                    |
| Solar Pilot Recovery Charge                | Solar Pilot Recovery Charge including SUT               | $/kWh | 0.000057→0.000002 (May)                                                    | 0                                                      | `add_to_drr`        | Program surcharge    | NY program surcharges               |
| Zero Emission Certificate Recovery Charge  | Zero Emission Certificate Recovery Charge               | $/kWh | 0.004000 to May, then 0                                                    | −0.004000 (refund, from Jun 2026)                      | `add_to_drr`        | Program surcharge    | CT non-bypassable FMCC              |
| Non-Utility Generation Charge              | Non-Utility Generation Charge                           | $/kWh | 0.000024                                                                   | −0.000061 (from Jun 2026)                              | `add_to_drr`        | Sunk-cost recovery   | NY sunk-cost recovery               |
| COVID-19 Cost Recovery Charge              | COVID-19 Cost Recovery charge including SUT             | $/kWh | 0.000486 (from Jun)                                                        | 0.000402 (from Jun 2026)                               | `add_to_drr`        | Sunk-cost recovery   | NY Arrears / COVID forgiveness      |
| Transmission Rate Adjustment               | Transmission Rate (2026: - Summer / - Winter)           | $/kWh | 0.056688→0.061784 (May 1)→0.060016 (Sep 15)                                | 0.064531                                               | `add_to_drr`        | Transmission service | Pepco Transmission Charge           |
| Supply commodity (bundled)                 | Summer / Winter (BGS-RSCP rider)                        | $/kWh | winter 0.087604→0.126236 (Jun); summer 0.084582/0.093518→0.123611/0.132378 | winter 0.121097; summer 0.118868 (≤600 kWh) / 0.127774 | `add_to_srr`        | Supply commodity     | Pepco Generation Service Charge     |
| BGS Reconciliation Charge                  | BGS-RSCP Reconciliation Charge                          | $/kWh | −0.004492 to 0.005072, −0.019248 (Oct)                                     | 0                                                      | `exclude_trueup`    | Cost recon           | Pepco Procurement Cost Adjustment   |
| Conservation Incentive Program             | Conservation Incentive Program                          | $/kWh | 0.001450→−0.000215 (Jun)                                                   | −0.000215                                              | `exclude_trueup`    | Revenue true-up      | Pepco Bill Stabilization Adjustment |
| Tax Adjustment Credit                      | Tax Adjustment Credit                                   | $/kWh | −0.007281                                                                  | −0.007281                                              | `exclude_trueup`    | Revenue offset       | Pepco Rider ERR; BGE Revenue Offset |
| Electric Generation/Capacity Cost Deferral | Electric Generation/Capacity Cost Deferral              | $/mo  | −28.14 (Jul–Aug 2025), +9.38 (Sep 2025–Feb 2026)                           | none                                                   | `exclude_trueup`    | Cost recon           | Pepco Revenue Deferral Mechanism    |

### Why each charge has its decision

Each charge answers two questions.

1. **Is it a top-up?** A top-up recovers its own cost pool, set outside the base rate case, and spreads it over kWh: a program surcharge or a sunk-cost recovery in the [taxonomy](../../../methods/bat_mc_residual/ny_residential_charges_in_bat.md#charge-type-taxonomy). That spreading is a cross-subsidy the Bill Alignment Test should see. A true-up only corrects the error on a cost or revenue that another charge already recovers, or passes a temporary balance back and forth. It moves every bill by the same amount per kWh and is reset toward zero, so it is excluded (`exclude_trueup`). Most PSE&G riders reconcile their own balance with interest (SBC, NGC, GPRC, COVID-19). That does not make them true-ups: the test is whether the charge recovers its own cost pool.
2. **If it is a top-up, delivery or supply?** Step 1 or 2 of [charge_decisions.md](../../../methods/data_prep/tariffs/charge_decisions.md).

Sheet numbers are in Tariff No. 17 (see [Checks against the tariff book](#checks-against-the-tariff-book)). Rates are before tax.

#### Base rates (`already_in_drr`)

- **Service Charge.** Set in PSE&G's 2024 base rate case (ER23120924; Sheet 93). It is part of the delivery revenue requirement that CAIRO calibrates, so it is already in, not topped up.
- **Distribution Charges.** Same reason. One caution for the revenue requirement: the distribution rate on Sheet 93 also includes two infrastructure riders approved after the rate case, which a revenue requirement taken from the 2024 rate case leaves out. See [Infrastructure riders inside the distribution rate](#infrastructure-riders-inside-the-distribution-rate).

#### Excluded as redundant

- **Minimum Charge.** Equal to the Service Charge (Sheet 95). Every customer already pays the Service Charge, so the floor never adds to a bill.

#### Delivery top-ups (`add_to_drr`)

All of these are step 2: Sheets 93–94 list them under "Delivery Charges", combined with distribution for billing, and every RS customer pays them whoever supplies their energy.

- **Societal Benefits Charge** (program surcharge). Recovers state-mandated public-policy programs: social programs, the Universal Service Fund and Lifeline, energy efficiency and renewable energy programs, and manufactured gas plant remediation (Sheet 57). The costs are set by the Board outside the base rate case. Analogs: NY System Benefits Charge, BGE Universal Service Charge.
- **Green Programs Recovery Charge** (program surcharge). Recovers the revenue requirements of PSE&G's Board-approved solar, energy efficiency and Clean Energy Future programs, listed by component on Sheet 65. Analog: EmPOWER Maryland.
- **Solar Pilot Recovery Charge** (program surcharge). Recovers the revenue requirement of PSE&G's Solar Pilot Program, net of the proceeds from its solar renewable energy certificates (Sheet 93). It has been about zero since May 2025 and is zero from Apr 2026, so the decision does not change any bill.
- **Zero Emission Certificate Recovery Charge** (program surcharge). The ZEC Law (L. 2018, c. 16) set a "non-bypassable, irrevocable ZEC Charge of $0.004000 per kWh for all customers" to buy zero emission certificates from selected nuclear plants (Sheet 61; Dockets EO18091004 and EO18080899). The proceeds go to a separate account, and what is not spent is refunded to each rate schedule. In the window the line is $0.004000 for January–May 2025, $0 from June 2025, and from June 2026 the "Return of Excess Collections" of −$0.004000 under the Board order of May 21, 2026 in EO18080899. Arcadia carries the charge and the refund on one tariffRateId (18349414). Decision (Dec 15, 2026): `add_to_drr` in every month, the charge and the refund both. Customers saw both on their bills, and the refund is the second half of the same collect-and-return mechanism. This replaces the Dec 14 decision to exclude the line. Effect: the delivery top-up is $0.004/kWh higher in January–May 2025 and $0.004/kWh lower from June 2026. Analog: Connecticut's non-bypassable FMCC.
- **Non-utility Generation Charge** (sunk-cost recovery). Recovers the above-market cost of long-term power purchase contracts that the Board approved or that PURPA required, net of the St. Lawrence NYPA credit (Sheet 60). These are legacy contract costs, not the cost of today's default supply. Analog: Connecticut's Competitive Transition Assessment.
- **COVID-19 Cost Recovery Charge** (sunk-cost recovery). Recovers Board-approved costs from the COVID-19 cost recovery proceeding (GR23070448), a fixed pool spread over kWh (Sheet 67). Analog: NY arrears recovery.
- **Transmission Rate** (transmission service, step 1). Recovers PSE&G's share of PJM transmission costs for the Public Service zone (Sheet 76). It is the full transmission cost, not a correction to one, so it is a top-up. PSE&G bills it inside Basic Generation Service and Arcadia labels it `SUPPLY`. Step 1 makes it delivery anyway, as for Pepco and BGE, because the bulk transmission marginal cost is a delivery marginal cost.

#### Supply top-up (`add_to_srr`)

- **BGS energy, Summer and Winter** (supply commodity, step 2). The price of PSE&G's default supply, set by the annual BGS auction (Sheet 75, which applies it to "Default electric supply service"). A customer of a third-party supplier "will not be charged for electric supply by Public Service" (Sheet 94). Analog: Pepco Standard Offer Service generation.

#### Excluded true-ups and temporary balances (`exclude_trueup`)

- **BGS-RSCP Reconciliation Charge** (cost reconciliation). Reconciles what PSE&G pays BGS suppliers against what BGS energy charges collected (Sheet 81 points to a monthly schedule). The cost itself is already in the BGS energy rate, and the charge swings between surcharge and credit. Analog: Pepco Procurement Cost Adjustment.
- **Conservation Incentive Program** (revenue true-up). Excluded.
  - **What it is.** PSE&G's revenue decoupling mechanism. The most recent base rate case fixes a baseline distribution revenue per customer (Sheet 66A). Each year (June to May) PSE&G compares what the distribution rates collected per customer with that baseline, and surcharges or credits the difference over the following year (Sheet 66: "based on the differences between actual and allowed revenue per customer"; the calculation is on Sheets 66A–66D). Rate Schedule RS describes it as "recovery of lost revenues associated with various energy efficiency programs" (Sheet 94). It covers the kWh and kW distribution charges, including the infrastructure riders inside them, and not the Service Charge or the other riders.
  - **Why it is excluded.** The charge exists because actual sales differ from the sales the rates were designed on: a mild year or more efficiency leaves PSE&G short, a hot year leaves it over. The model has no such gap. CAIRO sets the distribution rates so that they collect the revenue requirement exactly from the modeled loads. Adding the charge would collect, or refund, a second time the revenue that the modeled base rates already collect in full.
  - **It has no cost of its own.** The money it moves is the distribution revenue requirement, which is already in `already_in_drr`. The Bill Alignment Test allocates costs, and this line adds none.
  - **It is a lagged correction around zero.** The rate reflects the weather and sales of an earlier year, and its sign changes: $0.001450/kWh through May 2025, −$0.000215/kWh from June 2025. Neither value says anything about how the rate design shares costs.
  - **What exclusion costs.** Almost nothing: the charge is at most about 3% of the winter distribution rate in the window, and it is the same per kWh for every RS customer.
  - **Rule and analogs.** Revenue decoupling is `exclude_trueup` in every state's taxonomy ([NY](../../../methods/bat_mc_residual/ny_residential_charges_in_bat.md#charge-type-taxonomy), [MD](../../../methods/bat_mc_residual/md_residential_charges_in_bat.md)). Analogs: Pepco Bill Stabilization Adjustment and the NY Revenue Decoupling Mechanisms. Rhode Island's methods doc also excludes its decoupling factor, but `rie_charge_decisions.json` has it as `add_to_drr`; the two disagree.
- **Tax Adjustment Credit** (revenue offset). Excluded.
  - **What it is.** A credit that "return[s] net tax benefits from the Tax Cuts and Jobs Act of 2017, and other income tax related adjustments to customers", reset each year with interest on the balance (Sheet 69). The 2017 act cut the federal corporate income tax rate from 35% to 21%. Utilities had collected deferred income taxes from customers at the old rate and will pay them at the new one, so they hold a balance that belongs to customers. The credit pays that balance back. It is −$0.007281/kWh for RS in every month of the window.
  - **It is not decoupling and not a tax.** Decoupling corrects revenue for a sales forecast error. This returns a balance of past tax collections. It is also not a tax passed through on the bill, so the tax rule in charge_decisions.md does not apply.
  - **Why it is excluded.** The credit returns money that customers paid in earlier years. It does not lower what it costs PSE&G to serve them today: the current cost of service, with income tax at the current rate, is in the base rates. The Bill Alignment Test asks how the current cost of service is shared among customers. A repayment of an old balance is a financing flow between the utility and its customers, not a cost to share.
  - **It keeps the revenue requirement and the tariff consistent.** The delivery revenue requirement will come from the rate case's base revenue, which the credit does not reduce. If the credit were a negative top-up, the delivery revenue in the model would fall below the cost of service, and the residual the test allocates would shrink for a reason that has nothing to do with costs.
  - **It is not part of the rate design.** The balance being returned is finite and the rate is reset each year. A rate designed on today's credit would be wrong when the balance runs out.
  - **What exclusion costs.** This is the largest excluded line: about 16% of the winter distribution rate and about 6% of the whole winter delivery rate. Modeled delivery bills are higher than actual bills by $0.007281/kWh, about $4.40 a month at 600 kWh. Because the credit is per kWh, customers who use more get more of it, so actual bills in the window have slightly less volumetric recovery than the model shows. A study that must reproduce actual bills in a given year should include it as a negative delivery top-up; a study of the rate design should not.
  - **Rule and analogs.** The MD taxonomy excludes base-revenue offsets as `exclude_trueup`. Analogs: Pepco's Economic Relief and Recovery Rider and BGE's Base Distribution Revenue Offset.
- **Electric Generation/Capacity Cost Deferral** (temporary balance). Excluded.
  - **What it is.** Default supply prices rose sharply on June 1, 2025 (the RS winter BGS energy rate went from $0.087604 to $0.126236/kWh). The Board ordered a bill credit of $28.14 a month for July and August 2025, collected back at $9.38 a month from September 2025 to February 2026 (Sheet 68; Dockets EX25040210 and ER25050282). It applies to Rate Schedules RS, RHS and RLM, and Rate Schedule RS lists it with the delivery charges, not the supply charges. Sheet 94 says it is "designed to mitigate the impacts of higher supply costs", and Sheet 68 that it is "a temporary measure" that does "not increase rates, charges, or fees for providing service", with no interest.
  - **Why it is excluded.** It is an interest-free loan to each customer, not a charge for anything. Each customer receives $56.28 in the summer and repays $56.28 by February (2 × $28.14 = 6 × $9.38). Over its life it changes no customer's total bill and recovers no cost, so the Bill Alignment Test has nothing to allocate.
  - **It cannot shift costs between customers.** The amount is the same number of dollars for every customer, whatever they use. Including it would move every bill by the same amount and leave the differences between customers unchanged.
  - **A calendar-year window would cut it in half.** Calendar 2025 holds both credits but only four of the six repayments, a net credit of $18.76 per customer that reverses in January and February 2026. Including it would make 2025 bills look lower for a reason that is only timing. Excluding it gives the same result as modeling its whole life.
  - **It is over.** The line ends after February 2026, and any remaining balance moved into the Green Programs Recovery Charge.
  - **What exclusion costs.** Actual 2025 bills were $18.76 lower per customer than modeled bills.

Notes:

- **Tiers.** Both the summer distribution charge and the summer BGS energy charge step up above 600 kWh. Winter has two bands at the same rate. The fetch keeps the tiers, so `already_in_drr` and `add_to_srr` are both `seasonal_tiered`.
- **Seasons** are billing months: summer is June–September, winter is October–May.
- **All 13 RS charges are in Arcadia.** Sheets 93–95 list Service, Distribution, SBC, NGC, Solar Pilot, GPRC, TAC, ZEC, CIP, COVID-19, the Capacity Cost Deferral, BGS energy and the BGS reconciliation charge; BGS transmission is on Sheet 76. Every one of them has an Arcadia rate.

## Infrastructure riders inside the distribution rate

The RS distribution rate on Sheet 93 is the base rate from the 2024 rate case (ER23120924) plus two riders that the Board approved afterwards. Sheet 70, "Infrastructure Improvement Program Charges", splits each distribution rate into the three parts. Sheet 93 says "Distribution charges include Infrastructure Improvement Program Charges (IIP)".

- **Infrastructure Advancement Program (IAP).** Reliability and resilience investments in the electric and gas systems: outside-plant cable replacement, voltage optimization and substation modernization. The Board approved up to $511 million of investment through Dec 31, 2023, of which $351 million is eligible for accelerated recovery through rate adjustments between rate cases (order of June 29, 2022, Dockets EO21111211 and GO21111212).
- **Clean Energy Future–Electric Vehicle program (CEF-EV).** Utility investment in EV charging: residential smart charging, Level 2 mixed-use charging and DC fast charging, up to $166.2 million of facilities and $39 million of operating expense (order of Jan 27, 2021, Docket EO18101111). The 2024 rate case order left the case open so that investment placed in service after Nov 30, 2024 goes into rates through annual roll-in filings.

**In Arcadia.** There is no separate Arcadia rate for either rider, so neither has an entry in `pseg_charge_decisions.json`. Arcadia's two "Distribution Charges" rates are the Sheet 93 totals, riders included, and they are `already_in_drr`. Arcadia's rates step up on the tariff's dates: May 1, 2025 and Oct 1, 2026.

| Rate change | Rider  | Oct–May adder ($/kWh) | Jun–Sep adder ($/kWh) | Annual electric revenue requirement | Board order                     |
| ----------- | ------ | --------------------- | --------------------- | ----------------------------------- | ------------------------------- |
| May 1, 2025 | IAP    | 0.000202              | 0.000354              | $5.65 million                       | Apr 23, 2025, Docket ER24110838 |
| Oct 1, 2026 | IAP    | 0.000578 (cumulative) | 0.001013 (cumulative) | $10.31 million more                 | Sep 24, 2026, Docket ER25100554 |
| Oct 1, 2026 | CEF-EV | 0.000297              | 0.000520              | $8.147 million                      | Sep 24, 2026, Docket ER25100568 |

- **Adders** are before Sales and Use Tax and are the same on both usage blocks; the Service Charge has no adder. The May 2025 adders are printed before tax on Sheet 70 of the May 1, 2025 edition. The Oct 2026 adders are Sheet 70's with-tax figures divided by 1.06625.
- **Check.** The adders equal the steps in the Sheet 93 and Arcadia rates. Winter: 0.044805 (rate case) + 0.000202 = 0.045007 (May 2025), and 0.044805 + 0.000578 + 0.000297 = 0.045680 (Oct 2026). Before May 1, 2025 both adders are zero (Original Sheet 70, Oct 15, 2024).
- **Revenue requirements** are for all electric rate schedules, not RS alone, and are annual. They are from the stipulations the orders approve (Schedules SS-IAP-2E and SS-CEF-EV-2). The orders give no split by rate schedule. The rates are provisional and subject to refund after a prudence review in the next base rate case.
- **Orders.** In the source library, with extracts in reports2 under `context/sources/nj_hp_rates/`: [njbpu_DocketER24110838Order_2025](https://pub.switch.box/njbpu_DocketER24110838Order_2025) (Apr 23, 2025, IAP; [BPU original](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1381265)), [njbpu_DocketER25100554Order_2026](https://pub.switch.box/njbpu_DocketER25100554Order_2026) (Sep 24, 2026, IAP; [BPU original](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1440987)) and [njbpu_DocketER25100568Decision_2026](https://pub.switch.box/njbpu_DocketER25100568Decision_2026) (Sep 24, 2026, CEF-EV; [BPU original](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1440985)). The revenue requirements are in each order's Stipulation paragraph 1 and Schedule SS-IAP-2E or SS-CEF-EV-2; the rate adders are in Attachment 2.

**Effect on the revenue requirement.** A delivery revenue requirement taken from the 2024 rate case does not include these riders, but the tariff's distribution rates do. To make the two agree, add the riders' revenue requirement for the months they are in force:

| Window              | Riders in force | Add to the rate case's electric revenue requirement                     |
| ------------------- | --------------- | ----------------------------------------------------------------------- |
| Jan–Apr 2025        | none            | nothing                                                                 |
| May 2025 – Sep 2026 | IAP             | $5.65 million a year (calendar 2025 has it for 8 of 12 months)          |
| From Oct 2026       | IAP and CEF-EV  | $24.10 million a year ($5.65 million + $10.31 million + $8.147 million) |

These are system totals. The residential share has to come from the adders times RS sales by season, or from the Company's rate design workpapers (Schedules SS-IAP-5E and SS-CEF-EV-5E), which are not in the orders. If the revenue requirement is left at the rate case figure, it is lower than what the tariff's 2025 rates collect by the IAP revenue, about 0.45% of each RS distribution rate from May on (the order's Attachment 2). The revenue requirement file, `pseg_rate_case_test_year.yaml`, leaves the IAP revenue out and keeps the rate case figure ([pseg.md](../rev_requirement/pseg.md#what-is-not-in-the-number)).

## Charge list across tariff versions

Arcadia gives each tariff or rider version new tariffRateIds. A charge list discovered on one date misses the IDs of other versions, and rate names change between versions too (2025 "Transmission Rate", 2026 "Transmission Rate - Summer/Winter"). The fetch would then drop or misreport those months. `pseg_discovered.json` is therefore the union of 24 discovery runs, one on the 1st of each month from Jan 2025 to Dec 2026, and every ID gets the decision of its rate name.

RS base versions in the window: 3486912 (from Oct 15, 2024), 3508968 (May 1, 2025), 3514901 (Jul 1, 2025), 3571736 (Oct 1, 2026). Riders (BGS, SBC, COVID-19, CIP) version on their own dates.

The fetch sums all IDs that share a master charge in a month. That is correct only when each ID has values in its own months. The rider fallback in `fetch_monthly_rates.py` broke this: once the base tariff resolved the new COVID-19 rider (Jun 2026), the old version's rider was still "unresolved", so the fallback fetched it, got the current rate, and the month came out doubled (0.000858). The fallback now skips a master charge that the base response already filled that month (test: `TestRiderFallbackAcrossVersions`).

## Tariff build

Decisions for turning the monthly rates into `pseg_default.json` and `pseg_default_supply.json`, in the order they were made (Dec 14, 2026).

### Window: calendar year 2025

- **Choice.** January–December 2025, for now. It matches `YEAR=2025` in `nj/state.env`. Revisit when the marginal-cost year and the revenue requirement are set.
- **File.** `pseg_monthly_rates_2025.yaml`, fetched with `MONTHLY_RATES_YEAR=2025`. Its values equal the 2025 months of the Jan 2025 – Dec 2026 file. That wider file stays in the repo as `pseg_monthly_rates_2025-2026.yaml`; refresh it by calling the script directly, because `nj/state.env` sets `MONTHLY_RATES_YEAR=2025` over any value given on the command line:

  ```bash
  T=rate_design/hp_rates/nj/config/rev_requirement/top-ups
  uv run python utils/data_prep/tariffs/electric/fetch_monthly_rates.py --utility pseg --start 2025-01 --end 2026-12 \
    --path-charge-list $T/charge_decisions/pseg_charge_decisions.json \
    --path-rate-corrections $T/rate_corrections/pseg_rate_corrections.yaml \
    --output $T/monthly_rates/pseg_monthly_rates_2025-2026.yaml
  ```

- **What 2025 contains.** The 2024 rate case rates through April and the May 1, 2025 distribution change; the June 1, 2025 BGS increase (winter energy 0.087604 → 0.126236 $/kWh); the COVID-19 charge from June; transmission changes on May 1 and September 15. The ZEC charge of $0.004/kWh in January–May 2025 is included as a delivery top-up, and the Capacity Cost Deferral credit and recovery of July–December 2025 are excluded as a temporary balance.
- **Transmission dates.** Arcadia puts both 2025 transmission changes in the wrong month. The two months are corrected by hand, as is July 2026 in the wider file (see [Corrections](#corrections-to-arcadias-transmission-dates)).

### Tiered supply

- **Problem.** PSE&G's BGS energy charge has a 600 kWh summer block, so `add_to_srr` is `seasonal_tiered`. `create_default_structure_tariffs.py` read supply only as flat $/kWh charges, skipped the tiered charge, and would have written a "supply" tariff equal to the delivery tariff without an error.
- **Choice.** Supply tiers are handled the way delivery tiers are. For each month the supply tiers of the season that month is in are added to the delivery tiers, and consecutive months with identical tiers form one period.
- **Different breakpoints.** Delivery and supply tiers are summed on the union of their breakpoints. PSE&G uses 600 kWh for both, so the tariff keeps two tiers; a utility whose supply block differed from its delivery block would get three.
- **Winter.** Winter has one rate, carried on both tiers, so every period has the same tier limits (the same shape ConEd's tariffs have).
- **Unsupported cases fail.** Tiered supply with flat or time-of-use delivery raises an error instead of being dropped.
- **Other utilities.** The tariffs the builder produces for NY, RI, MD and CT are byte-identical before and after this change.

### Month-by-month rates

- **Problem.** The builder made one delivery period per season. It averaged each base tier rate over all twelve months of the file and averaged the `add_to_drr` riders over the season. PSE&G's winter season runs October–May, so in calendar 2025 it joins January–May with October–December, and the season average (0.122716 $/kWh) matches no month: January–April is about 0.1210, May is 0.126218 and October–December is 0.123739.
- **Choice.** Every charge keeps each month's own rate: base distribution tiers, delivery riders and supply. Consecutive months with identical rates form one period.
- **How.** `create_default_structure_tariffs.py --periods month`, set for NJ by `DEFAULT_TARIFF_PERIODS=month` in `nj/state.env`. The default stays `season`, so the tariffs of NY, RI, MD and CT are byte-identical before and after this change.
- **Result for 2025.** Seven periods in each tariff: January, February, March–April, May, June–August, September, October–December. September is its own period because the transmission charge changed on September 15 (see [Corrections](#corrections-to-arcadias-transmission-dates)).
- **Fixed charge.** A URDB tariff has one fixed charge, so it is still the average over the months. PSE&G's is 5.63 $/month in every month of 2025.
- **Not covered.** `--periods month` raises an error for time-of-use (`seasonal_tou`) tariffs. Flat tariffs were already built month by month.

### Month keys

- **Choice.** Leave the builder keying rates by month number (1–12), not by year and month.
- **Why this is safe now.** The window is one calendar year, so each month number appears once.
- **What it rules out.** A file longer than twelve months (the 2025–2026 file) cannot be passed to the builder: a later year's month would overwrite the earlier one. `--year` also takes an integer, so only `*_monthly_rates_<year>.yaml` files are picked up. Revisit if the window changes to something other than one calendar year.

### Corrections to Arcadia's transmission dates

- **Problem.** PSE&G changed the RS BGS transmission charge (Sheet 76) twice in 2025 and again on July 15, 2026, and Arcadia puts all three changes in the wrong month. Every other 2025 rate change in Arcadia's data falls on the tariff's date, as does the October 1, 2026 transmission change.

  | Change              | Tariff date        | Arcadia's date  | Month Arcadia gets wrong | Arcadia's rate | Tariff's rate | Error         |
  | ------------------- | ------------------ | --------------- | ------------------------ | -------------- | ------------- | ------------- |
  | 0.056688 → 0.061784 | May 1, 2025        | June 1, 2025    | May 2025                 | 0.056688       | 0.061784      | 0.005096 low  |
  | 0.061784 → 0.060016 | September 15, 2025 | October 1, 2025 | September 2025           | 0.061784       | 0.060841      | 0.000943 high |
  | 0.060016 → 0.064507 | July 15, 2026      | August 1, 2026  | July 2026                | 0.060016       | 0.062479      | 0.002463 low  |

  Rates are $/kWh before Sales and Use Tax. September's tariff rate weights 0.061784 by 14 days (September 1–14) and 0.060016 by 16 days (September 15–30), and July 2026's weights 0.060016 by 14 days and 0.064507 by 17, the way the fetch weights any change inside a month.

- **Sources.** PSE&G Tariff for Electric Service, B.P.U.N.J. No. 17, Sheet 76, RS row. Each edition is in the source library; the citation key links to the library copy, and the extract is in reports2 under `context/sources/nj_hp_rates/`.

  | Edition (effective) | Sheet                                  | RS rate before tax (incl. SUT) | Issued, order and docket                                                       | Source                                                                                                                                                                                                                                                                                                      |
  | ------------------- | -------------------------------------- | ------------------------------ | ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | October 15, 2024    | Original Sheet No. 76                  | 0.056688 (0.060444)            | Rate case compliance tariff, Docket No. ER23120924                             | [pseg_DocketER23120924Electric_2024](https://pub.switch.box/pseg_DocketER23120924Electric_2024), extract `pseg_electric_tariff_17_rate_case.md`; [PSE&G original](https://nj.pseg.com/-/media/pseg/public-site/documents/electric-prior-tariffs/electric-tariff-17-20241015.ashx)                           |
  | May 1, 2025         | First Revised Sheet No. 76, PDF p. 72  | 0.061784 (0.065877)            | Issued April 28, 2025; BPU Order April 23, 2025, Docket No. ER25010024         | [pseg_ElectricTariffBPUNJ_2025](https://pub.switch.box/pseg_ElectricTariffBPUNJ_2025), extract `pseg_electric_tariff_17_20250501.md`; [PSE&G original](https://nj.pseg.com/-/media/pseg/public-site/documents/current-electric-tariff/electric-tariff-17-sprc-iap-nits-effective-20250501.ashx)             |
  | June 1, 2025        | Second Revised Sheet No. 76, PDF p. 73 | 0.061784 (0.065877)            | Issued May 23, 2025; Docket No. ER24030191                                     | [pseg_ElectricTariffBPUNJ_2025a](https://pub.switch.box/pseg_ElectricTariffBPUNJ_2025a), extract `pseg_electric_tariff_17_20250601.md`; [PSE&G original](https://nj.pseg.com/-/media/pseg/public-site/documents/current-electric-tariff/electric-tariff-17-bgs-zec-ecip-gprc-covid-effective-20250601.ashx) |
  | September 15, 2025  | Third Revised Sheet No. 76, PDF p. 73  | 0.060016 (0.063992)            | Issued September 11, 2025; BPU Order September 10, 2025, Docket No. ER25070380 | [pseg_ElectricTariffBPUNJ_2025b](https://pub.switch.box/pseg_ElectricTariffBPUNJ_2025b), extract `pseg_electric_tariff_17_20250915.md`; [PSE&G original](https://nj.pseg.com/-/media/pseg/public-site/documents/current-electric-tariff/electric-tariff-17-nitstec-effective-20250915.ashx)                 |
  | June 1, 2026        | Fifth Revised Sheet No. 76, PDF p. 73  | 0.060016 (0.063992)            | Issued May 27, 2026; BPU Order May 21, 2026, Docket No. ER25040190             | [pseg_ElectricTariffBPUNJ_2026b](https://pub.switch.box/pseg_ElectricTariffBPUNJ_2026b), extract `pseg_electric_tariff_17_20260601.md`; [PSE&G original](https://nj.pseg.com/-/media/pseg/public-site/documents/current-electric-tariff/electric-tariff-17-sbc-ngc-zec-covid-bgs-effective-20260601.ashx)   |
  | July 15, 2026       | Sixth Revised Sheet No. 76, PDF p. 73  | 0.064507 (0.068781)            | Issued July 13, 2026; BPU Order July 7, 2026, Docket No. ER26030090            | [pseg_ElectricTariffBPUNJ_2026c](https://pub.switch.box/pseg_ElectricTariffBPUNJ_2026c), extract `pseg_electric_tariff_17_20260715.md`; [PSE&G original](https://nj.pseg.com/-/media/pseg/public-site/documents/current-electric-tariff/electric-tariff-17-transmission-effective-20260715.ashx)            |

  The first page of the May 1, 2025, September 15, 2025 and July 15, 2026 editions lists the sheets changed on that date, and Sheet 76 is on each list.

- **Choice.** Replace Arcadia's rate for those months with the tariff's rate. The procedure for any utility is in [rate_corrections.md](../../../methods/data_prep/tariffs/rate_corrections.md); the PSE&G evidence is recorded here and in the corrections file.
- **How.** `rate_corrections/pseg_rate_corrections.yaml` lists each correction with the charge, the month, the rate segments in force during the month, the reason and the sources above. `fetch_monthly_rates.py --path-rate-corrections` applies it after removing Sales and Use Tax, and the `fetch-monthly-rates` recipe passes the file when `<utility>_rate_corrections.yaml` exists. The fetched file lists what was replaced under `rate_corrections`.
- **Guard.** Each correction records the rate Arcadia gave (`arcadia_rate`). If Arcadia later returns a different rate for that month, for example because it fixed its data, the fetch stops instead of overwriting it.
- **Effect.** Only the corrected values change: May and September 2025 in `pseg_monthly_rates_2025.yaml`, and those two plus July 2026 (0.060016 → 0.062479) in `pseg_monthly_rates_2025-2026.yaml`. In the tariffs, May rises by 0.005096 $/kWh, about $3 on a 600 kWh bill, and September falls by 0.000943 $/kWh. July 2026 is outside the tariff window, so the tariffs do not change with it.

### Built tariffs

`just s nj create-default-structure-tariffs` writes `nj/config/tariffs/electric/pseg_default.json` and `pseg_default_supply.json`. Both have a 5.63 $/month fixed charge, a 600 kWh tier limit and seven periods. Rates are $/kWh before Sales and Use Tax.

| Months           | Delivery, first 600 kWh | Delivery, above 600 kWh | Delivery + supply, first 600 kWh | Delivery + supply, above 600 kWh |
| ---------------- | ----------------------- | ----------------------- | -------------------------------- | -------------------------------- |
| January          | 0.121058                | 0.121058                | 0.208662                         | 0.208662                         |
| February         | 0.121016                | 0.121016                | 0.208620                         | 0.208620                         |
| March–April      | 0.120975                | 0.120975                | 0.208579                         | 0.208579                         |
| May              | 0.126218                | 0.126218                | 0.213822                         | 0.213822                         |
| June–August      | 0.156527                | 0.160348                | 0.280138                         | 0.292726                         |
| September        | 0.155584                | 0.159405                | 0.279195                         | 0.291783                         |
| October–December | 0.123739                | 0.123739                | 0.249975                         | 0.249975                         |

- **Delivery** is the distribution charge plus the seven delivery riders: SBC, GPRC, NGC, Solar Pilot, ZEC (January–May only; $0 from June), COVID-19 and BGS transmission.
- **Delivery + supply** adds the BGS-RSCP energy charge.
- **Winter months** have one rate, written on both tiers.

Checks run on the two files:

- **Against the monthly-rate file.** All 48 rates (12 months, 2 tiers, 2 tariffs) were recomputed from `pseg_monthly_rates_2025.yaml` with separate code and equal the tariffs' rates.
- **Against the tariff book, every month of 2025.** Each charge's rate was taken from the edition in force on each day of 2025 and weighted by days into monthly rates. The editions used are October 15, 2024, February 15, 2025, March 1, 2025, May 1, 2025, June 1, 2025, July 1, 2025, September 15, 2025 and December 8, 2025. The October 15, 2024, May 1, June 1 and September 15, 2025 editions are in the source library (see [Corrections](#corrections-to-arcadias-transmission-dates)); the others are on [PSE&G's Tariff No. 17 page](https://nj.pseg.com/aboutpseg/regulatorypage/electrictariffs/bpunjno17). All 144 monthly rates in `pseg_monthly_rates_2025.yaml` (12 charges and tiers, 12 months; ZEC is $0.004000 on Sheet 61 through May and $0 from the June 1, 2025 edition) and all 48 tariff rates match to within 0.000001 $/kWh. The one rounding difference is February, where the tariff's SBC weighting gives 0.0092535 and Arcadia's gives 0.009253.
- **Against the tariff book, December 2025.** Every component is the before-tax figure printed in the Dec 8, 2025 edition of Tariff No. 17: Service Charge 5.63 and distribution 0.045007 (Sheet 93), SBC 0.010655 (Sheet 57), NGC 0.000024 (Sheet 60), Solar Pilot 0.000002 (Sheet 64), GPRC 0.007549 (Sheet 65), COVID-19 0.000486 (Sheet 67), ZEC 0 (Sheet 61), BGS energy 0.126236 (Sheet 75) and BGS transmission 0.060016 (Sheet 76). They sum to 0.123739 for delivery and 0.249975 with supply.
- **Against the tariff book, January 2025.** Every component matches the Oct 15, 2024 edition (see [Checks against the tariff book](#checks-against-the-tariff-book)).
- **Format.** Same fields and tier layout as `ny/config/tariffs/electric/coned_default.json`.

## Tariff maps

A tariff map is a CSV with one row per building and the key of the tariff that bills it. PSE&G has two, in `config/tariff_maps/electric/`:

| Map                       | Tariff key            | Runs that use it     | Buildings |
| ------------------------- | --------------------- | -------------------- | --------- |
| `pseg_default.csv`        | `pseg_default`        | Delivery only        | 8,101     |
| `pseg_default_supply.csv` | `pseg_default_supply` | Supply plus delivery | 8,101     |

- **Who is mapped.** Every building the [utility assignment](../resstock/utility_assignment.md) gives to `pseg` as its electric utility: 8,101 of the 14,802 NJ buildings in the `_sb` release. A building's gas utility plays no part.
- **One key per map.** RS is the only schedule modeled, so every PSE&G building takes the same key. Nothing splits by heating fuel, building type or heat pump.
- **Upgrades.** Upgrades 00, 01 and 02 hold the same 14,802 buildings, so the two maps serve all three.
- **Written from a placeholder scenario YAML.** `just s nj create-electric-tariff-maps` is the recipe the other states use. It reads `config/scenarios/scenarios_pseg.yaml` and writes one map per run. NJ has no pipeline YAML yet, because PSE&G's marginal costs and revenue requirement are not done, so that file is a placeholder: two runs, delivery and supply, holding only the utility, the ResStock paths and the tariff each map points to. It cannot be passed to a CAIRO run. The pipeline's preflight step writes `scenarios_pseg.yaml` from `pipeline_pseg.yaml`, so the placeholder is replaced the first time that pipeline runs.

### Electric utilities that are not modeled

| Electric utility                             | Buildings     |
| -------------------------------------------- | ------------- |
| JCP&L (`jcpl`)                               | 4,138         |
| Atlantic City Electric (`ace`)               | 2,058         |
| Rockland Electric (`reco`)                   | 251           |
| Nine municipals and the co-op (`sussex_rec`) | 254           |
| **Total**                                    | 6,701 (45.3%) |

- **Choice.** Only PSE&G is modeled for now. The other 13 electric utilities are listed under `excluded_electric_utilities` for NJ in `data/resstock/state_configs.yaml`.
- **What the list does.** A utility on it has no tariff JSON and gets no tariff map, so its buildings are in no run. The list does not change the utility assignment: the buildings keep their `sb.electric_utility` value.
- **Municipals and the co-op.** They are on the list with the three investor-owned utilities. Their 254 buildings are left out, not billed at a neighbor's rates.
- **Check.** `write_tariff_maps_from_scenario.py` stops on a run whose utility is on the list. Nothing checks the reverse, that every utility off the list has tariffs: a utility with neither simply has no run.
- **Adding a utility.** Build its two default tariffs and take it off the list.

### Gas for PSE&G's electric buildings

The gas tariff maps are written per electric utility, so PSE&G's map must cover every gas utility its 8,101 buildings have:

| Gas utility                     | Buildings |
| ------------------------------- | --------- |
| PSE&G (`pseg`)                  | 5,969     |
| Elizabethtown (`etg`)           | 909       |
| South Jersey Gas (`sjg`)        | 261       |
| New Jersey Natural Gas (`njng`) | 5         |
| None                            | 957       |

These are the baseline gas utilities. The gas keys, the three gas maps (`pseg_u00.csv`, `pseg_u01.csv`, `pseg_u02.csv`) and their counts by upgrade are in [gas_tariffs.md](gas_tariffs.md#tariff-maps).

## Checks against the tariff book

Checked against three editions of Tariff No. 17, using each sheet's before-tax column: the Oct 15, 2024 edition for Jan 2025, the Feb 1, 2026 edition for Feb 2026, and the Oct 1, 2026 edition for Oct 2026. In each, every included charge in force that month matches the monthly-rate file: the Service Charge, both distribution tiers in both seasons, BGS-RSCP energy (winter and both summer tiers), BGS transmission, SBC, GPRC, NGC, ZEC, Solar Pilot and, from Feb 2026, COVID-19. The Jan 2025 and Feb 2026 checks confirm that each value appears on the edition as a printed before-tax figure; the Oct 2026 check was sheet by sheet. Every 2025 month was later checked against the edition in force on each of its days (see [Built tariffs](#built-tariffs)).

Where each charge is in that tariff ([PSE&G Tariff No. 17, effective Oct 1, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-electric-tariff/electric-tariff-17-cefev-iap-nits-usf-effective-20261001.ashx); earlier versions on the [Tariff No. 17 page](https://nj.pseg.com/aboutpseg/regulatorypage/electrictariffs/bpunjno17)). The RS sheets name every charge and say what it recovers; each rider sheet prints the rate before and including SUT.

| Charge                                     | Sheet | PDF page | What the sheet says                                                                                                                                                                                              |
| ------------------------------------------ | ----- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Service Charge, Distribution Charges       | 93    | 84       | $5.63 ($6.00 incl. SUT); distribution by season and 600 kWh block, before and including SUT                                                                                                                      |
| List and purpose of every RS charge        | 93–95 | 84–86    | SBC, NGC, Solar Pilot, GPRC, TAC, ZEC, CIP, COVID-19, Capacity Cost Deferral, BGS; minimum charge = Service Charge                                                                                               |
| Societal Benefits Charge                   | 57    | 51       | Components (social programs, EE and RE programs, MGP remediation); $0.010443 incl. SUT for secondary service                                                                                                     |
| Non-Utility Generation Charge              | 60    | 54       | ($0.000065) incl. SUT for RS, RHS, RLM                                                                                                                                                                           |
| ZEC Recovery Charge                        | 61    | 55       | Charge $0; Return of Excess Collections ($0.004000); ($0.004265) incl. SUT                                                                                                                                       |
| Solar Pilot Recovery Charge                | 64    | 57       | $0 incl. SUT                                                                                                                                                                                                     |
| Green Programs Recovery Charge             | 65    | 58       | Program components; $0.008049 incl. SUT                                                                                                                                                                          |
| Conservation Incentive Program             | 66    | 59       | RS & RHS ($0.000215), ($0.000229) incl. SUT; based on actual vs allowed revenue per customer                                                                                                                     |
| COVID-19 Cost Recovery Charge              | 67    | 64       | $0.000402, $0.000429 incl. SUT                                                                                                                                                                                   |
| Generation/Capacity Cost Deferral          | 68    | 65       | ($28.14)/mo Jul–Aug 2025, $9.38/mo Sep 2025–Feb 2026; ($30.00) and $10.00 incl. SUT                                                                                                                              |
| Tax Adjustment Credit                      | 69    | 66       | RS ($0.007281), ($0.007763) incl. SUT; returns TCJA tax benefits, reset annually                                                                                                                                 |
| Infrastructure Improvement Program Charges | 70    | 67       | Each distribution rate split into base, CEF-EV and IAP, including SUT                                                                                                                                            |
| BGS-RSCP energy (RS rows)                  | 75    | 72       | By season and 600 kWh block, before and including SUT                                                                                                                                                            |
| BGS transmission                           | 76    | 73       | RS $0.064531, $0.068806 incl. SUT                                                                                                                                                                                |
| BGS-RSCP Reconciliation Charge             | 81    | 77       | Points to PSE&G's [reconciliation charge summary](https://nj.pseg.com/-/media/pseg/public-site/documents/current-electric-tariff/2026-12-01-electric-reconciliation-charge.ashx), which lists the monthly values |

The decisions themselves are in `charge_decisions/pseg_charge_decisions.json` (one entry per tariffRateId, with `decision`, `master_charge` and `master_type`). The values the fetch produced are in `monthly_rates/pseg_monthly_rates_2025.yaml` (the tariff window) and `monthly_rates/pseg_monthly_rates_2025-2026.yaml`.

Known timing gaps: the tariff changes BGS transmission on May 1, 2025, Sep 15, 2025 and Jul 15, 2026, but Arcadia's series steps on Jun 1, 2025, Oct 1, 2025 and Aug 1, 2026. All three months are corrected (see [Corrections](#corrections-to-arcadias-transmission-dates)).

## Sales and Use Tax

The monthly-rate file is before New Jersey Sales and Use Tax (SUT). The platform leaves out taxes passed through on the bill in every state ([charge_decisions.md, Taxes](../../../methods/data_prep/tariffs/charge_decisions.md#taxes)).

- **The tax is inside every PSE&G rate.** Standard Terms and Conditions 16.1 (Sheet 40): SUT "has been included in all applicable charges by multiplying the charges that would apply before application of the SUT by the factor 1.06625". The rate sheets print each charge before and including SUT. The rate has been 6.625% since Jan 1, 2018, so one factor covers the whole window.
- **Arcadia carries the with-tax figure.** For example the Service Charge is $6.00 in Arcadia and $5.63 before tax on Sheet 93. There is no separate tax line, so a decision cannot exclude it.
- **The fetch divides it out.** `pseg` is in `UTILITY_EMBEDDED_SALES_TAX_RATES` in `fetch_monthly_rates.py` at 0.06625. Each rate is divided by 1.06625 and rounded to the tariff's precision, and the file records `embedded_sales_tax_removed: 0.06625`.
- **Result.** All 379 monthly values equal the earlier with-tax fetch divided by 1.06625. The before-tax values for Jan 2025, Feb 2026 and Oct 2026 each appear as the printed before-tax figure in the tariff edition in force (see Checks).
- **Not changed.** `pseg_discovered.json` and `pseg_charge_decisions.json` keep Arcadia's `sample_rate` with tax. New Jersey Corporation Business Tax, which the tariff includes in the service and distribution charges (Standard Terms 16.2, Sheet 41), is a cost of service and stays.
- **Bills are before tax.** The bills a run reports leave out the 6.625% tax that PSE&G customers pay.
- **The revenue requirement is before tax too.** The rate case figure is revenue at the settled rates without SUT, so nothing was divided out of it; it goes back the same way, x 1.06625 ([pseg.md, Taxes](../rev_requirement/pseg.md#taxes)).

## Open items

- **The default-structure builder reads one calendar year.** It keys rates by month number and `--year` must be an integer (see [Month keys](#month-keys)). A window other than one calendar year needs that changed first.

- **Other NJ utilities.** JCP&L, ACE and RECO still need masterTariffIds and charge decisions. Until they have tariffs they stay on the excluded list (see [Electric utilities that are not modeled](#electric-utilities-that-are-not-modeled)).
