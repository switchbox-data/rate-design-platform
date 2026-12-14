# 2026 MD heat pump rates: Pepco delivery revenue requirement

What the 2026 Maryland heat pump rates project uses for Pepco's residential delivery revenue requirement, and where each number comes from. This covers the values reported in the rate case only. The top-ups (riders and supply) are not built yet. How a rate case test year YAML is seeded and completed is in [utils/pre/rev_requirement/README.md](../../../../utils/pre/rev_requirement/README.md) (Track 2).

## Decision

| Choice                       | Value                                                                                                                 |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Rate case                    | Maryland PSC Case No. 9820, Pepco's 2025 distribution rate case, decided by Order No. 92607 (August 28, 2026)         |
| Source document              | Pepco's compliance filing of September 21, 2026 (Maillog No. 334576)                                                  |
| Test year                    | The 12 months ending September 30, 2025 (historic)                                                                    |
| Rates                        | Approved rates: base rates effective August 10, 2026, tariff pages applying to usage on and after November 1, 2026    |
| Customer class               | The whole residential class: Schedule R plus Schedule R-TM                                                            |
| Delivery revenue requirement | $419,999,922 (base distribution revenue, no riders)                                                                   |
| Test-year kWh                | 5,663,550,203                                                                                                         |
| Test-year customers          | 557,631.25 (6,691,575 bills / 12)                                                                                     |
| Fixed charge reference       | $8.67 per month (Schedule R)                                                                                          |
| Config                       | `rate_design/hp_rates/md/config/rev_requirement/pepco_rate_case_test_year.yaml` (hand-seeded partial, top-ups absent) |

## Sources

Both documents are in the Switchbox source library, with extracts in the reports2 repo under `context/sources/md_hp_rates/`.

- **Compliance filing** ([pepco_Docket9820Compliance_2026](https://pub.switch.box/pepco_Docket9820Compliance_2026), extract `mdpuc_9820_pepco_compliance_filing_order_92607.md`). Pepco filed it to put Order No. 92607 into rates. It holds the revenue requirement by rate schedule, the approved rates, and the bills and kWh they were designed on. Every number below comes from it. Page numbers are PDF pages; each links to the annotated passage in the [DocumentCloud copy](https://www.documentcloud.org/documents/28959361-case-9820-pepco-tariff-pages-filing-092126/).
- **Order No. 92607, errata version** ([mdpsc_Docket9820Order_2026](https://pub.switch.box/mdpsc_Docket9820Order_2026), extract `mdpuc_9820_order_92607.md`, [DocumentCloud copy](https://www.documentcloud.org/documents/28959362-errata-order-pepcorateadj-9820/)). The order was issued August 28, 2026; the errata version, listed September 18, 2026, reprints it with one corrected figure in the revenue allocation method, and the compliance filing of September 21 follows it. The authority for the numbers: it authorizes a $50,946,000 increase against $119,876,000 requested (Table 1, p. 7), allocates it by rate schedule (Table 11, p. 140) and sets the customer charges (Table 12, p. 143).

## Values by schedule

| Value                                    | Schedule R    | Schedule R-TM | Residential total | Where                                                     |
| ---------------------------------------- | ------------- | ------------- | ----------------- | --------------------------------------------------------- |
| Current revenue (before the increase)    | $341,789,463  | $50,725,478   | $392,514,941      | [Attachment C, p. 86][dc-p86]                             |
| Allocated increase                       | $23,933,042   | $3,551,938    | $27,484,980       | [Attachment C, p. 86][dc-p86]                             |
| **Total revenue requirement**            | $365,722,505  | $54,277,417   | **$419,999,922**  | [Attachment C, p. 86][dc-p86]                             |
| Customer charge revenue, approved rates  | $52,535,553   | $10,809,098   | $63,344,651       | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |
| Per-kWh revenue, approved rates          | $313,206,291  | $43,466,604   | $356,672,895      | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |
| Annual bills                             | 6,059,464     | 632,111       | 6,691,575         | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |
| Annual kWh                               | 4,835,691,645 | 827,858,558   | 5,663,550,203     | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |
| Summer kWh (billing months June-October) | 2,052,639,812 | 345,442,289   | 2,398,082,101     | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |
| Winter kWh (billing months November-May) | 2,783,051,833 | 482,416,269   | 3,265,468,102     | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |
| Monthly customer charge                  | $8.67         | $17.10        |                   | [Attachment D, p. 88][dc-p88]                             |
| Summer rate (`$/kWh`)                    | 0.08931       | 0.05719       |                   | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |
| Winter rate (`$/kWh`)                    | 0.04667       | 0.04915       |                   | Attachment F, [p. 95][dc-p95] (R), [p. 96][dc-p96] (R-TM) |

Monthly customer counts by schedule are in Attachment G (pp. 121-122).

## Why these values

**Approved revenue, not current revenue.** The case is decided, so the revenue requirement is current revenue plus the allocated increase ([Attachment C, column D][dc-p86]). BGE's file differs: it records current distribution revenue (Karas Exhibit E-2, column 5).

**The revenue requirement, not the rate proof.** Approved rates times billing determinants give $420,017,546, which is $17,624 above the revenue requirement. Pepco's revenue proof shows this as a rounding difference from the rates ([Attachment G, p. 121][dc-p121]). We use the revenue requirement.

**The whole residential class.** Schedule R and Schedule R-TM are summed, as BGE's Schedules R and RL are. Schedule R already includes its derivative schedules R-TOU-P, PIV and R-PIV, and the filing gives no bills or kWh for those separately. The Commission accepted Pepco's proposal to begin consolidating Schedules R and R-TM ([Order, p. 125][order-p125]).

**A historic test year.** Pepco filed on a fully forecasted test year, then withdrew it and proceeded on the historic one ([Order, p. 5][order-p5]). The bills and kWh are actuals for October 2024 through September 2025, priced at the approved rates. No forecast rate year exists for this case.

**Schedule R's customer charge as the fixed charge reference.** Schedule R is 91% of residential bills. The bill-weighted average across both schedules is $9.47.

## What is not in the number

- **Riders and surcharges.** The revenue requirement is base distribution revenue only. Everything else on the bill belongs in the top-ups.
- **Rider RDM.** A temporary rider recovers $2.271 million of revenue deferred for August 10 through August 27, 2026, over November and December 2026 (compliance filing cover letter, p. 2, and Attachment K).
- **Bill Stabilization Adjustment.** Pepco's decoupling rider trues revenue up to monthly revenue-per-customer targets built from these same figures (Attachment G), so it does not change the revenue requirement.

## Choices not taken

| Alternative                                              | Why not                                                                              |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| Current revenue, $392,514,941                            | Superseded by the order.                                                             |
| Pepco's requested revenue (Blazunas supplemental direct) | The Commission authorized $50,946,000 of the $119,876,000 requested.                 |
| The rate proof total, $420,017,546                       | It is the revenue requirement plus rounding in the rates.                            |
| Schedule R alone                                         | Schedule R-TM is 9% of residential bills and 15% of residential kWh.                 |
| The first-issued order instead of the errata version     | The errata corrects one allocation figure and is what the compliance filing follows. |

## Open items

- **Top-ups.** Pepco's charges are not classified and its monthly rates are not fetched, so `build-rate-case-test-year` has not been run. The large-number stub (`pepco_large_number_rate_case_test_year.yaml`) does not exist yet.
- **Phase II.** The order opens a second phase of Case No. 9820 on the Utility RELIEF Act ([Order, p. 149][order-p149]). It could change these rates.

[dc-p86]: https://www.documentcloud.org/documents/28959361-case-9820-pepco-tariff-pages-filing-092126/#document/p86/a2837637
[dc-p88]: https://www.documentcloud.org/documents/28959361-case-9820-pepco-tariff-pages-filing-092126/#document/p88/a2837640
[dc-p95]: https://www.documentcloud.org/documents/28959361-case-9820-pepco-tariff-pages-filing-092126/#document/p95/a2837638
[dc-p96]: https://www.documentcloud.org/documents/28959361-case-9820-pepco-tariff-pages-filing-092126/#document/p96/a2837639
[dc-p121]: https://www.documentcloud.org/documents/28959361-case-9820-pepco-tariff-pages-filing-092126/#document/p121/a2837641
[order-p5]: https://www.documentcloud.org/documents/28959362-errata-order-pepcorateadj-9820/#document/p5/a2837642
[order-p125]: https://www.documentcloud.org/documents/28959362-errata-order-pepcorateadj-9820/#document/p125/a2837643
[order-p149]: https://www.documentcloud.org/documents/28959362-errata-order-pepcorateadj-9820/#document/p149/a2837644
