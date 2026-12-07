# Pepco sub-transmission + distribution marginal cost (Maryland)

How we set the `sub_tx_and_dist` BAT marginal-cost input for Potomac Electric Power Company's Maryland
service territory (Pepco MD, PJM). This note records the decision, the source and its exact wording,
the dollar year, the known bias, and the values to use for sensitivity runs. The hourly allocation
(Stage B) is decided separately. For the cross-state choice of marginal-cost definition, see
[dist_mc_definition_choice.md](dist_mc_definition_choice.md). For the BGE counterpart, see
[md_bge_dist_mc_methodology.md](md_bge_dist_mc_methodology.md).

---

## 1. Decision

Pepco MD's `sub_tx_and_dist` marginal cost is **`$26/kW-yr`, entered as 2022 dollars**. It is the
Brattle Group's load-weighted marginal distribution cost for **Pepco's District of Columbia system**,
which we use as a stand-in for Pepco MD.

No Maryland-specific value with a stated method exists. Pepco MD has not published a marginal cost
study. The EmPOWER Maryland avoided-cost figure combines transmission and distribution. Maryland's
UBCA framework (Case No. 9674) has not yet produced a distribution-only value for PHI; PHI's is
scheduled for 2028. Of the available figures, `$26` is the only one that is:

- built from Pepco data,
- distribution only (Brattle excludes transmission, §2.3), and
- backed by a stated method and explicit `$/kW-yr` units.

Stored at `rate_design/hp_rates/md/config/marginal_costs/md_marginal_costs_2025.csv`:

```csv
utility,sub_tx_and_dist_mc_kw_yr,dollar_year
bge,32.0,2022
pepco,26.0,2022
```

The allocator CPI-inflates the value from 2022 to the target dollar year, as it does for BGE (see
[md_bge_dist_mc_methodology.md](md_bge_dist_mc_methodology.md) §2). For a 2025 run that is roughly
`$29/kW-yr`. No carrying-charge math is applied on our side, because Brattle already annualized the
value.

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
- **Cost per project.** Downtown DC relies heavily on underground network systems, which cost more
  to build than suburban overhead lines. We expect DC upgrade costs per MW to be higher than in
  Pepco MD, though we have not seen Pepco data that quantifies the difference.

Among the DC-derived values, `$26` is the lowest because it reflects only DC's near-term
(2022–2026) load-growth projects. DC's longer-horizon outlook is higher (`$119–145/kW-yr`, §4.1).
We keep `$26` as the primary value because Maryland's near-term plans show far less load-driven
investment than DC's; even `$26` is more likely to overstate Pepco MD's marginal distribution cost
than to understate it.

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
| Not for use                 | ~`$76/kW-yr` (`$207.90/MW-day`, 2025) | 2025                            | EmPOWER Maryland avoided T&D cost, Pepco, premise level (2024–2026 EmPOWER plan, MD PSC Case No. 9705, PDF p. 145)                                                                             | Ceiling only. It combines transmission and distribution, so using it in `sub_tx_and_dist` double-counts the PJM NITS bulk-transmission bucket.                                                                                                                                         |

Two figures are left out of the table. Brattle's 2022 `$142/kW-yr` (§2.1) is the cost only in
substations short of capacity, not a system-wide value. Brattle's 2022 high case (`$50/kW-yr`, §2.2)
is a generic "higher end of other utility studies" figure, not Pepco data.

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
