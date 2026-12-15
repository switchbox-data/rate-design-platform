# 2026 MD heat pump rates: OHEP grant year

Which year of energy assistance grants the 2026 Maryland heat pump report for legislators (BGE and Pepco) applies to calendar 2025 bills, and why. Decided 2026-12-15. The grants come from the Office of Home Energy Programs (OHEP): the Maryland Energy Assistance Program (MEAP) helps with heating costs, and the Electric Universal Service Program (EUSP) helps with electric bills. How we apply them to bills is in [lmi_discounts_in_md.md](../../../domain/charges/lmi_discounts_in_md.md).

## Decision

| Choice          | Value                                                                                                                                            |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| Grant schedule  | Fiscal year 2026 (July 2025 to June 2026), for all 12 months of 2025                                                                             |
| Utilities       | The same statewide schedule for BGE and Pepco                                                                                                    |
| Poverty levels  | 1 to 5. Levels 6 and 7 are not modeled, because ResStock can't identify those homes reliably                                                     |
| Configuration   | `utils/post/data/md_ohep_benefits.yaml`                                                                                                          |
| Wording for use | "Calendar 2025 bills with the fiscal 2026 grant schedule." Do not call these the grants households received in 2025: half of 2025 is fiscal 2025 |

## Why fiscal 2026

Calendar 2025 is split between two grant years: January to June is fiscal 2025, and July to December is fiscal 2026. We use fiscal 2026 for the whole year because:

1. **It covers part of 2025 and we have both full schedules.** Our calculation needs a grant amount for each poverty level and heating fuel, plus electricity use for EUSP. We have both fiscal 2026 schedules ([MEAP](https://dhs.maryland.gov/documents/OHEP/Advisory%20Board/FY26-MEAP-Benefit-Matrix-2-1-1.pdf), [EUSP](https://dhs.maryland.gov/documents/OHEP/Advisory%20Board/FY26-EUSP-Benefit-Matrix-Updated-7.7.25-2.docx)). For fiscal 2025 we have only [MEAP](https://dlslibrary.state.md.us/publications/JCR/2024/2024_156-157_2024(rev).pdf); we did not find a reliable EUSP schedule.
2. **Fiscal 2025 was an unusual year.** OHEP cut grants at the start of the year, underspent, and then paid a one-time supplement of $150 to $400 per program. The average MEAP grant was $174 before the supplement and $465 after it; the average EUSP grant was $258 before and $549 after ([DLS fiscal 2027 budget analysis](https://mgaleg.maryland.gov/pubs/budgetfiscal/2027fy-budget-docs-operating-N00I0006-DHS-Office-of-Home-Energy-Programs.pdf), PDF pp. 20-22).
3. **It reflects the program as it works now,** after Maryland began enrolling households that already receive other benefits. This was also the conclusion of the review in reports2 PR #231 (`reports/md_hp_rates/notebooks/lmi.qmd`).

## How fiscal 2026 compares with other years

Average grant per household (same DLS analysis, PDF p. 23, Exhibit 13):

| Fiscal year               | EUSP | MEAP |
| ------------------------- | ---- | ---- |
| 2021                      | $504 | $508 |
| 2022                      | $763 | $822 |
| 2023                      | $939 | $831 |
| 2024                      | $628 | $723 |
| 2025, with the supplement | $549 | $465 |
| 2026, July to December    | $518 | $290 |

EUSP is close to its 2021 and 2025 levels. **MEAP is the lowest in the table, and that matters for our results.** A gas-heated home that switches to a heat pump gives up the larger gas MEAP grant and gets a larger EUSP grant. When MEAP is low, the household gives up less, so switching looks better than it would in a year with higher MEAP grants.

For the average eligible gas-heated home in BGE territory, the fiscal 2026 schedule works out as follows (a ResStock estimate made outside the production run):

| Grant | Before the heat pump | After | Change |
| ----- | -------------------- | ----- | ------ |
| MEAP  | $398                 | $100  | -$298  |
| EUSP  | $295                 | $825  | +$530  |
| Both  | $693                 | $925  | +$232  |

The report should say that grants change from year to year and that fiscal 2026 heating grants are low.

## Choices not taken

- **Five-year average.** Only average payments are published for most earlier years, not amounts by poverty level and fuel, so we would have to scale the 2026 schedule. The average would also mix in years before automatic enrollment, and would not match any schedule a household actually faced. As a rough guide, scaling the 2026 schedule to the 2022-2026 average payments cuts the +$232 above to about +$50. The direction holds, but the size depends heavily on the year.
- **Fiscal 2025 for January to June, fiscal 2026 for July to December.** This is the closest match to 2025, but it needs the missing fiscal 2025 EUSP schedule and a choice about how to treat the supplement. The 2025 EUSP report has a table labeled "SFY 2025" ([PSC](https://psc.maryland.gov/wp-content/uploads/2026/08/2025-EUSP-Annual-Report.pdf), PDF pp. 26-28), but its amounts are nearly identical to fiscal 2026 and too high for the $258 average, so we think it is mislabeled.
- **Fiscal 2027.** It starts in July 2026, after the period the report covers. Its gas MEAP grants are higher ($455 to $700, against $300 to $550 in fiscal 2026), which makes it a useful sensitivity test. Schedules: [MEAP](https://dhs.maryland.gov/documents/OHEP/FY27-MEAP-Benefit-Matrices.pdf), [EUSP](https://dhs.maryland.gov/documents/OHEP/FY27-EUSP-Benefit-Matrix-1.pdf).

## Revisit if

- OHEP or the PSC provides the fiscal 2025 EUSP schedule.
- The report moves to a bill year other than 2025.
