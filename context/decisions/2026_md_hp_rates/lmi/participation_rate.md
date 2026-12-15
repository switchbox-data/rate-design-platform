# 2026 MD heat pump rates: OHEP participation rate

What share of eligible households the 2026 Maryland heat pump report for legislators (BGE and Pepco) assumes receive energy assistance grants, and why. Decided 2026-12-15. The grants are the Office of Home Energy Programs' (OHEP) MEAP heating grants and EUSP electric grants; the grant schedule is in [ohep_grant_year.md](ohep_grant_year.md). The general method, and the tests a source has to pass, are in [lmi_participation_rate.md](../../../methods/lmi/lmi_participation_rate.md).

## Decision

| Choice          | Value                                                                                                                                                            |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Rate            | **28%** of eligible households, plus 100% as the upper bound                                                                                                     |
| Utilities       | The same statewide rate for BGE and Pepco                                                                                                                        |
| Source          | PSC, [Electric Universal Service Program 2024 Annual Report](https://psc.maryland.gov/wp-content/uploads/2025/11/2024-EUSP-Annual-Report.pdf), PDF p. 20         |
| Configuration   | `--lmi-participation-rates 1.0 0.28` (replaces `1.0 0.48`)                                                                                                       |
| Wording for use | "About 28% of eligible Maryland households receive EUSP bill assistance (PSC, 2024)." The rate is statewide; neither utility publishes one for its own territory |

The PSC report states the rate outright: about 380,944 Maryland households are at or below 175% of the federal poverty level (Census ACS 2017–2022), and OHEP gave EUSP bill assistance to 106,832 of them in state fiscal year 2024, "or 28% of the eligible households in Maryland."

## Why 28%

1. **The source states both halves and the rate.** It defines the eligible population (households at or below 175% of the poverty level, from the Census), counts the households served, and divides. We do no arithmetic of our own.
2. **It still holds after categorical eligibility.** Since January 2024 (HB 323 of 2023), households on SNAP, SSI, TANF or means-tested veterans benefits no longer apply separately, and the EUSP income limit rose from 175% to 200% of the poverty level. Recipients grew from 106,832 at ≤175% in fiscal 2024 to 128,519 at ≤200% in fiscal 2025 ([PSC 2025 EUSP report](https://psc.maryland.gov/wp-content/uploads/2026/08/2025-EUSP-Annual-Report.pdf), PDF p. 31). The 2025 report gives no eligible count, so we checked it against our own tabulation of the Census ACS PUMS: 455,907 households at or below 200% of the poverty level in 2024 (1-year, ±12,673), which gives **28.2%**; the 2019–2023 5-year file gives 446,342 and 28.8%. The eligible population grew as fast as enrollment.
3. **It is stable across years and sources.** Earlier PSC reports put it at 26% (2022 report, 382,993 eligible) and 22% (2023 report, 380,944 eligible). APPRISE's 2018 evaluation for the Office of People's Counsel found 25% for EUSP and 26% for MEAP in fiscal 2017.
4. **Neither utility gives a better number.** See "Utility filings" below. A single statewide rate does not favor either utility.

## Choices not taken

- **48%** (the earlier default). It divides about 130,000 fiscal 2025 recipients by 270,000 households from the Department of Legislative Services' budget analyses (DLS FY2026 and FY2027 analyses of N00I0006). The fiscal 2026 analysis describes 270,000 as the households DHS "anticipates serving", a planning target, not a count of eligible households; the fiscal 2027 analysis cuts it to 200,000 for fiscal 2026 without explaining the change. Census counts put the eligible population at 450,000 or more.
- **A rate derived from ResStock** (recipients divided by ResStock's eligible homes, about 31%). Rejected: the eligible population should come from a citable source, not from our model. ResStock also undercounts eligible homes in Pepco's counties.
- **Separate rates by utility from county data** (29% for the BGE area, 21% for the Pepco area). Rejected: utility territories do not follow county lines, so any split is a guess.
- **BGE's own figure, just under 20%.** In BGE's 2026 rate case (Case No. 9888, Frain direct testimony, ML 331766, Section VIII), BGE says that during its prepaid pilot "just under 4%" of residential customers received OHEP grants against "an estimated 20%" likely eligible according to the Census. That is BGE-only and dates from 2019–2020, before categorical eligibility.
- **The federal LIHEAP rate** (15% of 610,138 households in FY2024). It uses a broader income limit than OHEP's.

## Utility filings

We looked for a participation rate in each utility's rate case, where it would normally come up. Neither publishes a current rate or a count of eligible customers.

| Utility | Filing                                                                   | What it says                                                                                                                                                              |
| ------- | ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| BGE     | Frain direct testimony, Case No. 9888 (July 2026)                        | Just under 4% of residential customers received grants, against an estimated 20% eligible, during the 2019–2020 prepaid pilot                                             |
| BGE     | Karas rebuttal, Case No. 9888, Exhibit JAK-5 (OPC DR 07-11)              | Recipients by OHEP level, August 2025 to July 2026: 68,679 at levels 1–5 (86,823 with level 6). BGE "does not maintain data on all customers' income levels"              |
| BGE     | Supplement 758 (R-CAP discount filing, PC 59), Attachment 1, PDF p. 7    | 76,272 electric customers at levels 1–5 in fiscal 2026                                                                                                                    |
| Pepco   | Leming direct testimony, Case No. 9820 (ML 323275, Oct. 2025), PDF p. 25 | "In 2024, Pepco helped more than 42,000 customers secure more than $39.9 million in energy assistance"; about 610,000 Maryland customers (PDF p. 24). No eligible count   |
| Pepco   | Case No. 9820, the rest of the record                                    | Nothing on participation in Pepco's other direct testimony, its initial brief, OPC's and Staff's direct testimony, OPC's brief, or the final order (No. 92607, Aug. 2026) |

BGE's recent recipient counts, divided by its own 20% eligible estimate, imply 28% to 36% (our arithmetic, mixing years and sources). That brackets 28% and gives no support to 48%.

## Caveats

- **The rate is for EUSP.** MEAP recipients were similar in number in fiscal 2025 (DLS), and APPRISE found the two rates within one point of each other, so we apply 28% to both grants.
- **The recipient counts include subsidized and sub-metered housing** (poverty level 6): 31,084 of the 128,519 fiscal 2025 recipients at ≤200% of the poverty level. The model covers levels 1–5 only. Level 6 households are in the Census denominator as well, so the ratio holds, but participation among the households we model could differ.
- **One rate for the whole state.** Participation probably varies by county and utility. We have no citable source for that.

## Revisit if

- The PSC's next EUSP report publishes an eligible count at 200% of the poverty level.
- A utility files a participation rate for its own territory, for example in PC 59 R-CAP enrollment reports, which start with R-CAP in January 2027.
