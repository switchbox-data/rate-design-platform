# Rate corrections: when Arcadia's rate differs from the tariff

The monthly rates behind every default tariff and top-up come from Arcadia (`fetch_monthly_rates.py`). Arcadia's data is a copy of the utility's tariff, and the copy is sometimes wrong. The utility's tariff as filed with the regulator is the authority. Where the two differ for a month, an optional corrections file replaces Arcadia's rate for that month with the tariff's rate.

This document says when to write a corrections file, what evidence it needs and how to check it. It applies to every state. The file's fields and the code that applies it are in [tariff_generation_pipeline.md](../../../code/data/tariff_generation_pipeline.md).

## When a correction is the right tool

Use a correction when Arcadia gives the wrong rate value for a charge in a month. The usual cause is a rate change entered on the wrong date. PSE&G's tariff changed its transmission charge on May 1 and September 15, 2025, and Arcadia started each new rate on the first of the following month.

A correction is not the tool for these:

| Problem                                                               | Where it is handled                                                                    |
| --------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| A charge is on the wrong side, or should be left out                  | The charge decision ([charge_decisions.md](charge_decisions.md), state taxonomy docs)  |
| A tax is inside every rate                                            | `UTILITY_EMBEDDED_SALES_TAX_RATES` ([charge_decisions.md, Taxes](charge_decisions.md)) |
| Months are missing because a new tariff version has new tariffRateIds | Discover charges on more dates and take the union                                      |
| One tariffRateId changes meaning partway through the window           | `exclude_from` on the charge decision                                                  |

## How to find a wrong rate

Check the fetched monthly rates against the tariff, month by month.

1. **Get every tariff edition in force during the window.** Utilities post a new edition of the tariff book each time a sheet changes. The first page usually lists the sheets changed on that date, and each sheet's footer gives its effective date, the order and the docket.
2. **Build the tariff's own monthly rate for each charge.** Take the rate in force on each day of the month and weight by days. A change on the 15th of a 30-day month gives 14 days at the old rate and 16 at the new one. This is how the fetch weights a change inside a month, so the two are comparable.
3. **Compare with the monthly-rate file.** Rates should match to the precision the tariff prints (six decimals for $/kWh). Compare before-tax figures if the fetch removes an embedded tax.

Checking one month per edition is not enough. A rate entered a month late is right in every month except the month of the change.

## Evidence a correction needs

Each correction must be checkable by someone who has only the corrections file.

- **The tariff sheets.** The sheet in force after the change and the sheet it replaced: document and edition, sheet number, PDF page, the rate as printed, the effective date, and the order and docket in the footer. Cite the copy in the source library (`citekey`, `short_url`) and the utility's original (`source_url`).
- **Arcadia's rate.** The before-tax rate the fetch returns for that month without the correction. Run the fetch without `--path-rate-corrections` to see it.

Do not correct from a secondary source such as a bill, a press release or a rate comparison site.

## Writing the file

The file is `rate_design/hp_rates/<state>/config/rev_requirement/top-ups/rate_corrections/<utility>_rate_corrections.yaml`, next to `charge_decisions/`. One entry replaces one charge in one month:

```yaml
utility: <utility>
corrections:
  - charge: <charge key in the monthly-rate file>
    month: "YYYY-MM"
    arcadia_rate: <before-tax rate Arcadia gives for the month>
    rate_segments:
      - from: "YYYY-MM-01"
        rate: <tariff rate in force from the 1st>
      - from: "YYYY-MM-DD"
        rate: <tariff rate in force from this date>
    reason: >-
      What the tariff did, on what date, and what Arcadia did instead.
    sources:
      - document: <tariff edition>
        sheet: <sheet number and PDF page>
        shows: <the rate, effective date, order and docket>
        citekey: <source library key>
        short_url: <source library link>
        source_url: <utility's original>
```

- **Rates are before tax**, in the unit of the monthly-rate file. The fetch applies corrections after it removes an embedded tax.
- **`rate_segments`** lists every tariff rate in force during the month. The first starts on the 1st. The fetch weights them by days.
- **A change on the 1st** needs one segment. A change inside the month needs two.
- **One entry per month.** A change entered a month late is wrong in one month only. A change entered two months late needs two entries.
- **Only flat charges** can be corrected. A wrong tiered or time-of-use rate needs the code extended first.

## What the fetch does with it

- **Applies it when the file exists.** The `fetch-monthly-rates` recipe passes `<utility>_rate_corrections.yaml` if it is there. Utilities without a file are unaffected.
- **Records it.** The monthly-rate file lists each correction applied under `rate_corrections`, with Arcadia's rate and the corrected rate.
- **Stops if Arcadia has changed.** If Arcadia no longer returns `arcadia_rate` for that month, the fetch stops instead of overwriting the new value. Check whether Arcadia fixed its data, then remove or update the entry.
- **Skips months outside the window.** One file can serve fetches of different windows.

## After adding a correction

1. Refetch the monthly rates and check that only the corrected months changed.
2. Rebuild the tariffs that use the file.
3. Record the correction in the utility's decision doc under `context/decisions/`: the change, the tariff's date, Arcadia's date, both rates and the sources.

## In use

PSE&G is the one utility with a corrections file: three changes to its BGS transmission charge that Arcadia dates a month late. See [pseg_residential_charges.md](../../../decisions/2026_nj_hp_rates/tariffs/pseg_residential_charges.md#corrections-to-arcadias-transmission-dates) and `rate_design/hp_rates/nj/config/rev_requirement/top-ups/rate_corrections/pseg_rate_corrections.yaml`.
