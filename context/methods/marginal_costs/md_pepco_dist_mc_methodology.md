# Pepco sub-transmission + distribution marginal cost (Maryland)

How we set the `sub_tx_and_dist` BAT marginal-cost input for Potomac Electric Power Company's Maryland
service territory (Pepco MD, PJM). This note records the decision, the source and its exact wording,
the dollar year, the known bias, why the alternatives were rejected (§3.5), the values to use for
sensitivity runs, and how the annual value is spread over hours (§5). For the cross-state choice of marginal-cost definition, see
[dist_mc_definition_choice.md](dist_mc_definition_choice.md). For the BGE counterpart, see
[md_bge_dist_mc_methodology.md](md_bge_dist_mc_methodology.md).

---

## 1. Decision

Pepco MD's `sub_tx_and_dist` marginal cost is **`$26/kW-yr`, entered as 2022 dollars**. It is the
Brattle Group's load-weighted marginal distribution cost for **Pepco's District of Columbia system**,
which we use as a stand-in for Pepco MD. Bulk transmission is covered separately by PJM NITS
([md_bulk_transmission.md](md_bulk_transmission.md)).

`$26` is not a perfect value. It comes from Pepco's DC system, not Maryland. It covers only DC's
2022–2026 load-growth projects. Brattle does not state its dollar year. We use it because it is the
most defensible value available:

1. **It is the only candidate with all three of these properties.** It is built from Pepco data, it
   is distribution only (Brattle excludes transmission, §2.3), and it has a stated method and explicit
   `$/kW-yr` units.
2. **Every alternative has a worse flaw** (§3.5). The EmPOWER figure combines transmission and
   distribution and is BGE's series shifted two years. PHI's `$44.56` has no method, time unit or
   dollar year. BGE's `$32` contains no Pepco data. The Pepco DC 2025 values (`$119`, `$145`) are
   our own calculations from Brattle's generic unit costs and DC's growth forecast.
3. **It is likely higher than Pepco MD's true value, even though it is a near-term value** (§3.2).
   Pepco MD's ten-year plan fixes every forecast overload with low-cost load transfers. Applied to
   that plan, Brattle's own method would give close to `$0`. The input therefore errs toward
   overstating the cost of peak load on Pepco MD's system, not understating it.

No Maryland-specific value with a stated method exists. Pepco MD has not published a marginal cost
study. Maryland's UBCA framework (Case No. 9674) has not yet produced a distribution-only value for
PHI; PHI's is scheduled for 2028.

Stored at `rate_design/hp_rates/md/config/marginal_costs/md_marginal_costs_2025.csv`:

```csv
utility,sub_tx_and_dist_mc_kw_yr,dollar_year
bge,32.0,2022
pepco,26.0,2022
```

The allocator CPI-inflates the value from 2022 to the target dollar year, as it does for BGE (see
[md_bge_dist_mc_methodology.md](md_bge_dist_mc_methodology.md) §2). For a 2025 run that is
**`$28.61/kW-yr`**: CPI-U factor 1.1002 (2022 CPI 292.63, 2025 CPI 321.96), from the FRED CPIAUCSL
snapshot dated 2026-10-09 under `s3://data.sb/fred/cpi/`. That figure was checked by running
`resolve_annual_mc` on the CSV (December 2026). No carrying-charge math is applied on our side,
because Brattle already annualized the value.

---

## 2. Source

**Document:** Pepco, "Pepco's Climate Solutions 5-Year Action Plan: Benefits and Costs" (Brattle
Group analysis), filed with the Public Service Commission of the District of Columbia in **Formal
Case No. 1167** on January 31, 2022.

- DC PSC eDocket:
  <https://edocket.dcpsc.org/apis/api/Filing/download?attachId=145484&guidFileName=8d93b10e-ace7-4401-bae1-205ecc837ef0.pdf>
- The cover letter on PDF p. 1 is dated "January 31, 2021", but PDF p. 3 of the same letter reads
  "January 31, 2022", and the letter cites Pepco filings from July–November 2021. The 2022 date is
  correct; p. 1 is a typo.

### 2.1 Method (Appendix A, "Distribution Capacity Costs", PDF pp. 51–52, printed pp. 40–41)

Search for "has not conducted a marginal cost study":

> "Pepco DC has not conducted a marginal cost study; therefore, we develop an estimated value by
> working with Pepco DC, while applying the core principles of a marginal cost study. The steps in
> our methodology are summarized below:
>
> 1. Pepco DC identified capital projects driven by load growth in the 2022–2026 timeframe. Pepco DC
>    estimates the cost of these projects to be roughly $78 million.
> 2. Next, Pepco DC identified the substations that drove these load growth‐related capital
>    expenditures. We estimate that the load in these three substations would grow by 49.5 MW over
>    the same timeframe as the identified upgrades.
> 3. These projections imply that the $78 million would be spent to accommodate 49.5 MW additional
>    load in the system, or alternatively $1.6 million/MW.
> 4. Next, we apply Pepco DC's carrying charge of 9% to convert this overnight estimate to an
>    annualized marginal cost estimate, which results in $142,107/MW‐year, or $142/kW‐year.
> 5. While $142/kW‐year represents the marginal distribution costs in substations experiencing load
>    growth (representing 19% of the load), the rest of the system (81% of the load) is expected to
>    have sufficient capacity to accommodate the load growth and is assigned $0 marginal costs.
> 6. Since our BCA analysis is for the Pepco DC system as a whole, we calculate the average
>    load‐weighted marginal distribution cost of the system as $26/kW‐year."

In short: `$78M ÷ 49.5 MW = $1.6M/MW`, `× 9% = $142/kW-yr` in the three growth substations, and
`$142 × 19% + $0 × 81% ≈ $26/kW-yr` system-wide.

### 2.2 Use as a model input (Table 7, "Sensitivity Analysis Assumptions", PDF p. 36, printed p. 25)

The "Distribution Capacity Cost" row reads: base case "$26/kW‐yr, based on analysis of Pepco system
data"; low case "Zero, reflecting a case where the net impact of the CSP is not large enough to
trigger meaningful incremental changes in Pepco's distribution plan"; high case "$50/kW‐yr, which is
within the higher end of the range of assumptions used in other utility studies".

### 2.3 Transmission is excluded (PDF p. 39)

> "For this reason, transmission benefits are excluded from the analysis."

The `$26` is therefore distribution only and does not overlap our separate PJM NITS bulk-transmission
bucket ([md_bulk_transmission.md](md_bulk_transmission.md)). The report does not say whether any of
the $78 million is sub-transmission (Pepco DC's 69 kV system); the projects are described only as
load-growth projects at three substations.

---

## 3. Points for readers

### 3.1 Dollar year: 2022 (an assumption)

Brattle does not state a dollar year for the `$26`. We enter **2022**, the filing year. The $78
million is Pepco's estimate of projects spread over 2022–2026, so its true dollar basis is
somewhere between 2022 and 2026 dollars, and the report does not say which. Treating it as 2022
dollars means the allocator inflates it by the full 2022-to-target-year CPI change. If the costs
are partly in later-year dollars, this slightly overstates the inflated value. That pushes in the
same direction as §3.2.

### 3.2 It is a Pepco DC value, and DC-derived values are likely high for Pepco MD

Pepco serves two separate rate jurisdictions. DC and Maryland have their own rate cases and their
own share of plant. Pepco MD covers Montgomery and Prince George's counties, the suburbs bordering
DC. The `$26` comes only from DC projects and DC load, and so do the `$119` and `$145` sensitivity
values in §4.
We expect any value calculated from DC data to overstate Pepco MD's marginal distribution cost:

- **DC is forecasting much more load-driven investment than Maryland.** Brattle's October 2025
  study of Pepco DC (§4.1) forecasts 26% peak growth by 2040 even without new electrification,
  mainly from a 48% rise in residential customers, and needs new 210 MVA substations at `$294`
  million each. In Maryland, Pepco's 2026 Annual Electric System Plan Update (MD PSC Case No. 9665,
  Table 6, PDF pp. 25–26) forecasts only 6 feeder overloads and 1 substation overload over ten years,
  and "All of these constraints are to be remediated through load transfers".
- **Maryland's fixes are cheap.** Brattle's report for Pepco and Delmarva, "Deferring Distribution
  System Upgrades" (September 2026, PDF p. 9), screens each forecasted Pepco MD constraint for
  non-wires solutions and finds that none qualifies: "Load transfers are also the most
  cost-effective and efficient solution, as they are not expected to exceed the $500,000 cost
  threshold and will be resolved within a three-year period." The report is posted on Brattle's
  website (<https://www.brattle.com/wp-content/uploads/2026/09/Deferring-Distribution-System-Upgrades.pdf>)
  but its pages are marked "Preliminary and confidential draft. Not for citation or distribution";
  the underlying load-transfer plan is in Pepco's 2026 system plan update, pp. 11–12, which Brattle
  cites.
- **Brattle's own method, applied to Pepco MD, gives close to `$0`.** The `$26` is `$142/kW-yr` at the
  three DC substations with load-growth projects (19% of DC load) and `$0` for the rest of the system
  (§2.1). Pepco MD's plan has no load-growth substation projects over ten years, only load transfers,
  so the same steps would put nearly all Pepco MD load in the `$0` group.
- **Cost per project.** Downtown DC relies heavily on underground network systems, which cost more
  to build than suburban overhead lines. We expect DC upgrade costs per MW to be higher than in
  Pepco MD, though we have not seen Pepco data that quantifies the difference.

**A near-term value, but still likely high.** Among the DC-derived values, `$26` is the lowest
because it reflects only DC's near-term (2022–2026) load-growth projects. A BAT input is arguably
better as a long-run marginal cost, and DC's long-horizon outlook is higher (`$119–145/kW-yr`,
§4.1). We still keep `$26`, for two reasons:

- The long-run case for a higher number is specific to DC. It rests on DC's forecast 48% growth in
  residential customers and new DC substations.
- Pepco MD's own evidence is not limited to the near term either. Its system plan looks ten years
  ahead and still finds only overloads that load transfers can fix.

So even as a near-term value, `$26` is more likely to overstate Pepco MD's marginal distribution
cost than to understate it.

Two figures that could apply to Pepco MD are higher than `$26`: PHI's `$44.56` and BGE's `$32`
(§3.5). Neither changes this conclusion, because neither reflects Pepco MD's planned investment.
The case that `$26` is high rests on Pepco MD's planning evidence, not on a comparison with other
published numbers.

**Conservative, in what sense.** As elsewhere in these docs (e.g.
[ny_bulk_transmission_marginal_cost.md](ny_bulk_transmission_marginal_cost.md)), "conservative"
here means the input errs toward overstating marginal cost: we do not understate the cost that peak
load imposes on Pepco MD's distribution system. That does **not** settle the direction of the effect
on the heat-pump cross-subsidy result. A higher marginal cost moves cost from the residual onto the
top load hours (summer, for Pepco), and how that changes heat-pump customers' bill alignment depends
on their share of those hours. The sensitivity runs in §4 measure that effect directly.

### 3.3 Carrying charge: 10% for our own Pepco calculations

Where we annualize Pepco capital costs ourselves (§4.1), we use a **10%** carrying charge. For
reference, Brattle used "Pepco DC's carrying charge of 9%" in 2022 (§2.1), and the DC Department of
Energy and Environment's
[Strategic Electrification Roadmap](https://doee.dc.gov/sites/default/files/dc/sites/ddoe/page_content/attachments/Strategic%20Electrification%20Roadmap-reducedsize.pdf)
uses an annualized carrying cost ratio of 9.5%, based on Pepco's cost of capital. The primary `$26` is Brattle's published figure and keeps Brattle's 9%; at 10% the same
calculation would give about `$29/kW-yr`. We have not changed it.

### 3.4 Why not wait for a Maryland value

A definitive Pepco MD value would need either Pepco to explain its `$44.56` transformer-planning
figure (§4) or Pepco MD distribution plant and peak data to apply the BGE method (replacement value
÷ peak × carrying charge, MD PSC Case No. 9692). Either requires a data request. Until then, `$26` is
the best-documented Pepco figure.

### 3.5 Why not the other values

Each value below was considered as the primary input and rejected. The ones that make useful
sensitivity runs are listed in §4.

**EmPOWER Maryland avoided T&D cost (~`$76/kW-yr`, `$207.90/MW-day` at the premise, 2025).** This is
the only published avoided-cost figure labeled for Pepco in Maryland. It is rejected for three
reasons:

- **It combines transmission and distribution.** The EmPOWER Seasonal Capacity Working Group Report
  (April 2025, PDF p. 14) says: "While transmission and distribution are different grid functions,
  EmPOWER pools them in their avoided cost calculations". No split is published. Using it in
  `sub_tx_and_dist` would count transmission twice, because PJM NITS already covers it.
- **It is not a Pepco-specific value.** The Pepco/SMECO series is BGE's series shifted two years
  later, matching to the cent. In other words, it is BGE's value with two years of 2.33% inflation
  taken out. Compare the working group's Table 5 (PDF p. 14) with Pepco's 2024–2026 EmPOWER plan
  (MD PSC Case No. 9705, Attachment 3, PDF p. 145):

  | Value (`$/MW-day`, premise) | BGE year | Pepco year |
  | --------------------------- | -------- | ---------- |
  | `$217.70`                   | 2025     | 2027       |
  | `$244.27`                   | 2030     | 2032       |
  | `$274.09`                   | 2035     | 2037       |
  | `$307.54`                   | 2040     | 2042       |

  The 2027–2029 plans keep roughly the same gap, but not to the cent: in 2027 the figures are BGE
  `$76.41` and Pepco `$72.48/kW-yr` at generator level, a ratio of 1.054, close to two years at
  those plans' 2.64%. No source explains why Pepco's value is BGE's shifted. The working group says
  only that the values "come from a range of sources, including the Pennsylvania Statewide Evaluator
  for Potomac Edison" (PDF p. 14).
- **It is old and is only adjusted for inflation.** The working group says (PDF p. 17): "The current
  forecast for the avoided cost of T&D Capacity is based on data that is over a decade old and simply
  rises at a 2.33% annual rate of inflation." It recommends a dedicated T&D avoided cost study.

**PHI transformer report (`$44.56` per kW).** This is PHI's current company-wide planning value
(§4.2). It is rejected because nothing about it can be checked or interpreted:

- **No method.** The DC rule that requires the report (15 DCMR §4302.1) asks only for the values
  used, not how they were derived, and no derivation is public.
- **No time unit and no dollar year.** The report gives "per kilowatt (kW)" only. It does not say
  whether this is an annual cost or a one-time cost per kW. Treating it as `$/kW-yr` is our inference
  from its nearness to the NITS rate.
- **No explanation of changes.** The value is the same in the 2023, 2024 and 2025 editions, and it
  rose from `$30.78` in 2017 without explanation.
- **Different purpose and scope.** It is an input to transformer purchase decisions, and Pepco
  Holdings uses it across all of its utilities. It is not an estimate of growth-driven distribution
  cost in Pepco MD.

**BGE (`$32/kW-yr`, 2022$).** This is Brattle's avoided distribution cost for BGE, which the MD PSC
accepted in Case No. 9692 ([md_bge_dist_mc_methodology.md](md_bge_dist_mc_methodology.md)). The
method is sound, but the value contains no Pepco data. It is BGE's distribution plant replacement
value divided by BGE's peak, times a 12% carrying charge. Pepco's plant, peak and costs are
different, so using BGE's number swaps one stand-in utility (Pepco DC) for another (BGE). The method
also measures the average replacement cost of the whole existing system, which does not depend on
whether Pepco MD needs new capacity. Pepco MD's plan suggests it does not. We keep it as the Maryland
cross-check sensitivity (§4).

**Pepco DC 2025 electrification study (`$119` and `$145/kW-yr`, 2025$).** These are rejected because
they describe DC's long-run future, not Pepco MD's:

- **DC's growth forecast.** Both rest on DC peak growth of 26% (no additional electrification) or
  52% (full electrification) by 2040. That growth is driven by a forecast 48% rise in DC residential
  customers and requires new 210 MVA substations. Pepco MD's plan shows nothing like this (§3.2).
- **Generic costs.** Brattle estimated capex from standard unit costs. It notes that the baseline
  capex "is unlikely to match the figures in any of Pepco's distribution system planning filings"
  (§4.1).
- **Our calculation, not Brattle's.** The study publishes no `$/kW-yr` value. We divided 15 years of
  undiscounted capex by peak growth and applied 10%. The scenarios assume no grid flexibility, which
  Brattle finds could cut capex by 4% to 54%.
- **The `$145` assumes the result we are testing.** The full-electrification scenario builds
  heat-pump load growth into the marginal cost that is then used to test heat-pump rates.

**Other figures.** Brattle's 2022 `$142/kW-yr` (§2.1) applies only to the three DC substations short of
capacity, not to the whole system. Brattle's 2022 high case (`$50/kW-yr`, §2.2) is a generic "higher
end" figure from other utilities' studies, with no Pepco data. `$0` (Brattle's low case) would say
peak load imposes no distribution cost at all. That is the right bound for a sensitivity run, but
not a defensible central value.

---

## 4. Sensitivity values

The figures below were reviewed and not chosen as the primary value. Each can be run as a
sensitivity, either by changing the `pepco` row in the CSV or by adding an `alternatives` entry
under `dist_and_sub_tx` in `rate_design/hp_rates/md/config/marginal_costs/allocation.yaml` with a
literal `annual_cost_kw_year` (`from: cpi`, `value: …`, as the CT config does) and running
`run_allocation.py --variant <name>`.

| Use                         | Value                                 | Dollar year                     | Source                                                                                                                                                                                         | How to use it                                                                                                                                                                                                                                                                          |
| --------------------------- | ------------------------------------- | ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Highest-end sensitivity** | `$145/kW-yr`                          | 2025                            | Brattle, Pepco DC electrification study (October 2025), Full Electrification scenario: `$1,594M ÷ 1,097 MW × 10%` (§4.1)                                                                       | The upper end of the range. It is Pepco DC's capacity spending per kW of peak growth through 2040 if the District fully electrifies, with no grid flexibility. Our calculation, not a published figure.                                                                                |
| High sensitivity            | `$119/kW-yr`                          | 2025                            | Same study, No Additional Electrification scenario: `$665M ÷ 557 MW × 10%` (§4.1)                                                                                                              | DC's long-horizon value without new electrification. Our calculation, not a published figure.                                                                                                                                                                                          |
| Mid sensitivity             | `$44.56 per kW`                       | Not stated; unchanged 2023–2025 | Pepco Annual Distribution Transformer Report, DC PSC Formal Case Nos. 766 and PEPADTR, Appendix A item (b), PDF p. 3 (2023, 2024 and 2025 editions; the 2025 edition was filed April 30, 2026) | PHI's own current planning value, used company-wide, so it applies to Pepco MD as much as DC. The report gives no method and no time unit; we treat it as `$/kW-yr` because Pepco's transmission figure there (`$45.38`) is close to its 2023 PJM NITS rate (`$37.20`–`$42.67/kW-yr`). |
| **Maryland cross-check**    | `$32/kW-yr`                           | 2022                            | BGE, Brattle avoided distribution cost, MD PSC Case No. 9692 ([md_bge_dist_mc_methodology.md](md_bge_dist_mc_methodology.md))                                                                  | Run to put both Maryland utilities on the same value and the method the MD PSC accepted for BGE. It contains no Pepco data.                                                                                                                                                            |
| Low bound                   | `$0/kW-yr`                            | —                               | Brattle's 2022 low case (§2.2)                                                                                                                                                                 | Run to show results if Pepco MD's near-term load growth needs no new distribution capacity, which its 2026 system plan suggests is close to true for now (§3.2).                                                                                                                       |
| Not for use                 | ~`$76/kW-yr` (`$207.90/MW-day`, 2025) | 2025                            | EmPOWER Maryland avoided T&D cost, Pepco, premise level (2024–2026 EmPOWER plan, MD PSC Case No. 9705, PDF p. 145)                                                                             | Ceiling only. It combines transmission and distribution, so using it in `sub_tx_and_dist` double-counts the PJM NITS bulk-transmission bucket. It is also BGE's series shifted two years, not a Pepco-specific value (§3.5).                                                           |

Two figures are left out of the table: Brattle's 2022 `$142/kW-yr` and its `$50/kW-yr` high case.
§3.5 gives the reasons, along with why each value in the table was not chosen as the primary value.

### 4.1 The 2025 Pepco DC electrification study

**Document:** The Brattle Group for Pepco, "An Assessment of Electrification Impacts on the Pepco DC
Distribution System", Volume I: Summary Report and Volume II: Technical Appendix, October 31, 2025,
filed in DC PSC Formal Case No. 1167 with Pepco's Climate Solutions Plan.

- Summary report:
  <https://www.brattle.com/wp-content/uploads/2025/11/An-Assessment-of-Electrification-Impacts-on-the-Pepco-DC-Distribution-System-Summary-Report.pdf>

No additional electrification (Volume I, PDF p. 17, printed p. 16):

> "Pepco DC system peak demand grows by 557 MW (26% growth relative to 2024) by 2040 in the No
> Electrification, No Grid Flexibility Scenario. This is driven primarily by forecasted growth of the
> residential customer count by 48% and commercial customer count by 3%. Approximately $665 million
> in capacity expansion investment is needed to support this Baseline load growth. … Total
> estimated capex is $665 million or $44 million/year for the 15-year period from 2025 to 2040. All
> costs figures in this report are in real 2025 dollars."

Full electrification (Volume I, PDF pp. 19–20, printed pp. 18–19):

> "Pepco DC system peak demand grows by 1,097 MW (52% growth relative to 2024) by 2040 in the Full
> Electrification, No Grid Flexibility Scenario."
>
> "Total: $929 million incremental capex on top of the $665 million in the No Additional
> Electrification Scenario"

The summary states the full-electrification total directly: "capacity expansion investment of
$1,594 million" (PDF p. 6), i.e. `$665M + $929M`.

**Calculation.** The study does not publish a `$/kW-yr` value. We divide total capacity spending by
peak growth and annualize at 10% (§3.3), the same capex ÷ load growth × carrying charge method
Brattle used in 2022 (§2.1):

| Scenario                      | Capex (2025$) | Peak growth, 2024–2040 | Capex per kW of growth | × 10%        |
| ----------------------------- | ------------- | ---------------------- | ---------------------- | ------------ |
| No additional electrification | `$665M`       | 557 MW                 | `$1,194/kW`            | `$119/kW-yr` |
| Full electrification          | `$1,594M`     | 1,097 MW               | `$1,453/kW`            | `$145/kW-yr` |

**Caveats.** Brattle estimated the capex with generic unit costs, not Pepco's actual projects
(Volume II, Table 9, PDF p. 25: new 13 kV feeder `$11` million per mile, new 210 MVA substation `$294`
million). Brattle notes the baseline capex "is unlikely to match the figures in any of Pepco's
distribution system planning filings" (Volume I, PDF p. 17, footnote 1). The capex is a 15-year
undiscounted total, and the scenarios include no grid flexibility, which the study finds could cut
the required capex by 4% to 54%.

### 4.2 Where to find the `$44.56`

Pepco, Annual Distribution Transformer Report, Appendix A, item (b), PDF p. 3 ("Page 2 of 3"). The
wording is identical in all three editions. Search for "avoided cost of capacity (distribution)":

> "(b) The avoided cost of generation and transmission energy and capacity used in the lifecycle
> cost analysis;
> Pepco Holdings, LLC, used these values to evaluate the lowest TOC for transformers as determined by
> the life cycle cost methodology.
> • The avoided cost of generation = $52.62 per kilowatt (kW)
> • The avoided cost of transmission = $45.38 per kW
> • The avoided cost of capacity (distribution) = $44.56 per kW"

The report is required by 15 DCMR §4302.1, which asks only for the avoided costs used, not how they
were derived. The purchase evaluation follows NEMA TP 1-2002, Section 2 (15 DCMR §4301.2). The 2017
edition gave `$30.78` for distribution and `$20.84` for transmission
([2017 report](https://edocket.dcpsc.org/apis/api/filing/download?attachId=78685&guidFileName=ba2f89f6-4be9-4377-b653-75f244d59d9e.pdf)).
No derivation is public.

---

## 5. Hourly allocation (Stage B)

### 5.1 Decision: top 100 load hours, load-share weighted

Pepco MD's `$/kW-yr` is spread over the **100 highest-load hours** of the year, each weighted by its
load ([top_n_load_share_allocation.md](top_n_load_share_allocation.md)), the same method and N as
BGE ([md_bge_dist_mc_methodology.md](md_bge_dist_mc_methodology.md) §6).

Pepco publishes no method for spreading distribution marginal cost over hours; it has no marginal
cost study. The decision rests on how Pepco and Maryland's working groups treat the timing of
distribution cost:

| Evidence                                                    | What it says                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Source                                                                                                                                                                                                                                 |
| ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Pepco's class cost of service study                         | Distribution capacity is allocated to classes by each class's own annual peak at each voltage level (substations, primary lines; sub-transmission on average-and-excess using that peak; line transformers on the average of the class peak and the sum of customers' maximum demands). The residential class peak was July 16, 2024, hour ending 19 (6–7pm). Distribution cost is treated as peak-driven, measured on Pepco MD's own load.                                                                            | MD PSC Case No. 9820, Supplemental Direct Testimony of L.C. Schafer for Pepco (Dec. 18, 2025), Schedules (LCS-SD)-5 (allocation development, PDF p. 111) and (LCS-SD)-6 (monthly coincident and non-coincident peaks, PDF pp. 128–134) |
| Maryland's statewide method for distribution capacity value | Assumes distribution peaks occur at the seasonal system peaks and splits cost between summer and winter peak growth: "The recommended method makes the simplifying assumption that summer and winter peak demands on the distribution system occur at the time of seasonal system peaks." The Joint Maryland Exelon Utilities (BGE, Pepco, Delmarva; advised by Brattle) argued instead for the sum of growth in each circuit's own maximum demand. The consultant team found that impractical for system-wide values. | UBCA Phase II Part 1 Methods Report, MD PSC Case No. 9674 (July 7, 2026), PDF pp. 49–51                                                                                                                                                |
| Seasonal split for Pepco                                    | 90% of Pepco's T&D avoided capacity cost is assigned to summer in 2025, falling to 75% (2030), 65% (2035), 60% (2040) and 50% (2045). The 2025 figure is the share of Pepco's 62 substations more heavily loaded in summer (PHI's 2024 peaks): "PEPCO's substations are almost uniformly more burdened during the summer peak".                                                                                                                                                                                        | EmPOWER Seasonal Capacity Working Group Report (April 2025), Table 2 (PDF p. 5) and Table 6 and its text (PDF pp. 14–15)                                                                                                               |
| Pepco's own time-varying distribution rate                  | Residential TOU on-peak: summer (June–September) weekdays 2–7pm; winter weekdays 6–9am and 5–9pm. The summer on-peak distribution charge (`$0.20359/kWh`) is about 2.2× the winter on-peak charge (`$0.09350/kWh`).                                                                                                                                                                                                                                                                                                    | Pepco MD Schedule R-TOU-P, Eleventh Revised Page No. 24.1, effective May 1, 2026                                                                                                                                                       |
| Brattle's 2022 Pepco DC analysis                            | Used "the system peak window" for distribution capacity costs after verifying "that the peak load contribution days/hours of individual substations are largely consistent with the timing of peak demand on the generation and transmission systems".                                                                                                                                                                                                                                                                 | DC PSC Formal Case No. 1167 (§2), Appendix A, PDF p. 51                                                                                                                                                                                |

Why top 100 load hours fits this evidence:

- **Peak-driven.** All of the sources treat distribution capacity cost as caused by peak load, not
  energy. Top-N puts all cost on peak hours.
- **Mostly summer, some winter, without forcing a split.** On the Maryland-only Pepco load (§5.2),
  the top 100 hours are all in summer in 2021, 2023 and 2024 (94 in 2022, with the rest in
  shoulder months). In 2025 they split 82 summer and 18 winter, the winter hours on mornings
  (hour ending 7–10). That is close to EmPOWER's 90/10 summer/winter split for Pepco in 2025, so a separate
  seasonal-split method is not needed to stay consistent with Maryland's framework. If winter peaks
  grow as EmPOWER projects, top-N will shift cost to winter on its own.
- **The same hours as Pepco's TOU peak.** The summer top hours sit inside R-TOU-P's 2–7pm summer
  on-peak window, and the January hours sit in its 6–9am winter window.
- **Consistency.** BGE uses the same method and N, so both Maryland utilities are treated alike.

One counterpoint to be aware of: in Case No. 9820 the Commission accepted Pepco's view that "the
nature of many costs are such that they can and should be collected equally between seasons" and is
phasing out seasonal residential rates (Order No. 92607, PDF pp. 131–132). That ruling is about rate
design for embedded costs, not about when marginal distribution capacity cost is incurred, so it
does not change this choice.

### 5.2 Load data: Maryland-only Pepco load (PJM `PEPCO` load area − 1.06 × Pepco DC)

**Decision.** The top 100 hours come from an hourly Maryland-only Pepco load, built as

```text
Pepco MD load (MW) = PJM PEPCO load area − 1.06 × Pepco DC retail sales
```

It is at `s3://data.sb/pjm/hourly_demand/utilities_by_jurisdiction/utility=pepco/` for load years
2021–2025, built by `build_md_jurisdiction_utility_loads.py` (`just -f data/pjm/hourly_demand/Justfile
build-md-jurisdiction-loads`). `allocation.yaml`'s `dist_and_sub_tx` block reads that directory
(`load_source: pjm_md_jurisdiction`). BGE's series there is its PJM `BC` load area copied unchanged,
because `BC` lies wholly in Maryland. Bulk transmission keeps the full `PEP` zone, since PJM bills
NITS on the zone peak.

#### Why total load, not residential load

The `$26` is dollars per kW of peak load at distribution substations (§2.1). Substations and
feeders carry every customer's load, so the hours that drive the investment are the hours when
total load on that equipment peaks. A residential kWh at 6pm costs money because it adds to that
total peak. The load series should therefore be total Pepco MD load, not residential load alone.
Brattle's check that substation peaks line up with the system peak (§5.1) and Maryland's UBCA
method, which places distribution peaks at the seasonal system peaks, point the same way.

The grid level the load is measured at (meter, substation or transmission) does not matter for
choosing hours. The allocator uses only the shape of the top 100 hours, and multiplying the load by
a constant leaves the result unchanged ([top_n_load_share_allocation.md](top_n_load_share_allocation.md)
§3). Losses scale roughly with load, so the three levels give nearly the same hours and weights.

The case for residential load alone is lower in the grid: line transformers and residential feeders
peak when homes peak, and Pepco's cost of service study allocates distribution capacity on each
class's own peak (§5.1). That reasoning fits transformer and feeder costs, but the `$26` comes from
substation projects. Residential-only load is a sensitivity. On the PHI portal's Pepco MD
residential series, the 2025 top 100 hours split 76 summer and 24 winter (against 82/18), and fall
later in the day (summer median hour ending 18.5); about 75 of the 100 hours are the same.

#### Why remove Pepco DC

PJM reports the `PEP` transmission zone as two load areas, `PEPCO` and `SMECO`, and publishes no
split of `PEPCO` between the District of Columbia and Maryland. Pepco DC is about 43% of Pepco's
retail sales (EIA-861, 2024) and is more commercial (24% residential, against 41% in Maryland).
Pepco's own Maryland-only loads show the bias this creates. At the monthly peak hours in Case
No. 9820, Schedule (LCS-SD)-6, Maryland's January 22, 2025 peak (3,162 MW) was 97% of its July 16,
2024 peak (3,260 MW). On the combined `PEPCO` load area the same ratio was 90%. Maryland's share of
the load area also rises from 61% at the summer peaks to 65–66% at the winter peaks. Combined load
therefore understates Maryland's winter hours.

#### Where the Pepco DC load comes from

Pepco Holdings' public Supplier Relations portal, "Sales Without UFE"
(<https://supplierrt.pepcoholdings.com/login/suppliersupport/SalesWithoutUFE.aspx>), posts hourly
retail sales by jurisdiction and service type from March 2020. The `data/phi/sales_without_ufe/`
pipeline downloads it to `s3://data.sb/phi/sales_without_ufe/`; see
[phi_sales_without_ufe.md](../../code/data/phi_sales_without_ufe.md). Its Pepco DC series is
complete: 9,885 GWh in 2024 against 10,129 GWh in EIA-861. Because the portal starts in March
2020, the Maryland-only series covers full load years 2021–2025.

The portal also posts a Pepco MD series, but it cannot be used directly. Its residential part
matches EIA-861, but its non-residential part is about 3.5 TWh a year short (4,409 GWh against
7,906 GWh in 2024), and at Pepco's 2024 monthly peaks it totals only 74–80% of Pepco's own Maryland
load. Subtracting DC from PJM keeps every Maryland customer, including the large ones the portal
leaves out.

#### How the series is built

- **PJM side:** the `PEPCO` load area (`utilities_by_load_area/utility=pepco`), metered at the
  transmission level, so it includes line losses and unaccounted-for energy.
- **DC side:** the portal's `PEPCO DC` sales summed over service types, kWh per hour = MW.
- **Loss factor 1.06:** lifts DC's meter-level sales to the transmission level, so the subtraction
  removes DC's losses too. Pepco's tariff loss factors are 1.061 for energy and 1.069 for demand; at
  the peak, the difference between them moves the result by about 15 MW, under 1%.
- **Daylight saving:** the portal omits the repeated 01:00 hour on the fall-back day. That one DC
  hour is filled by linear interpolation and flagged `interpolated`. The build raises if more than
  one DC hour is missing in a year or if any result is nonpositive.

#### Checks

- **Pepco's own Maryland load.** At the six monthly peak hours from July to December 2024 in
  Schedule (LCS-SD)-6, the series is 99–103% of Pepco's Maryland load at the power-supply level.
  For January–June 2025 it is 86–94%. The portal's Maryland residential series is also lower against
  Pepco's residential figures in those months (85–88%, against 95–97% in 2024), so the gap appears
  to lie in how Pepco built its 2025 figures. It is not explained.
- **Energy share.** The series is 56–60% of the `PEPCO` load area's annual energy in 2021–2025,
  close to Maryland's 57% share of Pepco's 2024 retail sales.

#### Effect on the top 100 hours

| Load year | Maryland-only: summer / winter | `PEPCO` load area: summer / winter | Same hours |
| --------- | ------------------------------ | ---------------------------------- | ---------- |
| 2021      | 100 / 0                        | 100 / 0                            | 85         |
| 2022      | 94 / 0                         | 97 / 0                             | 82         |
| 2023      | 100 / 0                        | 100 / 0                            | 85         |
| 2024      | 100 / 0                        | 100 / 0                            | 84         |
| 2025      | 82 / 18                        | 93 / 7                             | 80         |

Summer is June–September and winter is November–March; the remaining hours are in shoulder months.

#### Caveats

- **Errors land on Maryland.** Any error in the DC series, the 1.06 factor or unaccounted-for energy
  shows up in the Maryland estimate. The remainder of PJM load not covered by the portal's MD and DC
  sales averages about 390 MW and is nearly flat across hours, consistent with large customers.
- **Winter split.** Pepco's own data puts Maryland's January 2025 peak at 90% of its June 2025 peak;
  this series gives 94% and the portal's partial Maryland series 87%. The true number of 2025 winter
  hours is probably between 7 and 18.
- **Better data exists but is not public.** Pepco's Maryland SOS RFP data room posts historic
  Settlement B hourly load, and Pepco's Case No. 9820 workpapers hold hourly Maryland system and
  class loads for 2022–2024. Both are available only to bidders or case parties. The Maryland
  utilities' September 2026 notice lists Pepco's RFP site as `www.pepco.com/mdrfp`, which showed
  "Page Not Found" in December 2026. If either becomes available, compare its top 100 hours with
  this series and switch if they differ materially.
- **The portal may disappear.** It was posted "in response to the COVID-19 pandemic event" and is
  provided as is. The S3 snapshot keeps the series reproducible.

Other load series considered:

| Option                                     | Status                                                                                                                                          |
| ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| PJM `PEP` zone (`utilities/utility=pepco`) | Rejected: includes SMECO, which is winter-leaning (only 21% of its substations are more loaded in summer, EmPOWER Table 6), and Pepco DC.       |
| PJM `PEPCO` load area                      | Used until December 2026. Drops SMECO but still includes Pepco DC, which understates Maryland's winter hours.                                   |
| PHI portal Pepco MD series                 | Rejected as the primary series: missing about 3.5 TWh a year of non-residential load. Its residential part is the residential-only sensitivity. |

### 5.3 Output files and time convention

The default `dist_and_sub_tx` block in `allocation.yaml` still writes naive (zone-less) stamps to
`s3://data.sb/switchbox/marginal_costs/md/dist_and_sub_tx/`. A zone-aware version is available as
the `top100_2025` alternative, written to
`s3://data.sb/switchbox/marginal_costs_v2/md/dist_and_sub_tx/utility=pepco/year=2025/` (BGE beside
it). No scenario reads it yet. It follows the RDP-290 timestamp convention, the same way as the
zone-aware bulk transmission files (`bulk_tx` alternative `top150_2025`):

- The load is read with `pjm_hive_load` and `history_years: [2025]`, which converts the stored
  `America/New_York` stamps to Eastern Standard Time before ranking the top 100 hours.
- The output `timestamp` is zone-aware `EST`, hour-beginning, 8,760 rows, summing to the
  CPI-adjusted `$/kW-yr` (`$28.61` in 2025 dollars for Pepco, `$35.21` for BGE).
- The manifest key is `pop_pjm_md_jurisdiction_100h_load2025_2025usd`; its params carry
  `load_tz: EST`.

The 100 hours and their dollars are the same as the naive default block's output, checked hour by
hour. Only the clock label differs: the naive file stamps the hours in prevailing time, which CAIRO
reads as standard, so its summer hours land one hour late. The naive
`marginal_costs/md/dist_and_sub_tx/utility=pepco/` file was rebuilt on the Maryland-only load on
December 12, 2026 (tag `mc/7333f51b5868`); it replaced a December 8 build on the `PEPCO` load area,
whose entry remains in the partition's `manifest.yaml`.

Run the zone-aware alternative with:

```bash
uv run python -m utils.data_prep.marginal_costs.run_allocation \
  --config rate_design/hp_rates/md/config/marginal_costs/allocation.yaml \
  --component dist_and_sub_tx --variant top100_2025 --utility pepco --year 2025 --upload
```
