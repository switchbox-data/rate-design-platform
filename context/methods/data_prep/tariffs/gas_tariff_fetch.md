# Gas tariffs: the RateAcuity fetch and its config files

Residential gas tariffs come from RateAcuity's gas history reports. One script, `utils/data_prep/tariffs/gas/fetch_gas_tariffs_rateacuity.py`, turns a report into the URDB JSON that the gas bill calculations read. Each state has a `fetch-gas-tariffs` recipe in its Justfile that calls it.

This document says what the fetch does, which config files steer it, and how to check its output. It applies to every state. A project's own choices (which schedules, which keys, what was checked) go in its decision doc under `context/decisions/`.

Most of a tariff needs no config beyond the schedule name. Three things do, and each has its own config file: a tax listed as a row of its own ([Tax rows](#tax-rows)), a rate RateAcuity has wrong ([Rate corrections](#rate-corrections)), and a charge billed on each customer's use above a baseline computed from that customer's own use ([Customer baseline excess charges](#customer-baseline-excess-charges)).

## What the fetch does

For each tariff key in the state's `rateacuity_tariffs.yaml`:

1. **Downloads the report.** One row per charge, one column per month, for 12 months. `--year` picks a calendar year. `--start-month YYYY-MM` picks any 12 months, and each month's rates go in that calendar month's period of the JSON. A window that ends after the current month stops with an error, as does every tariff fetch asked for a date after today (`utils/data_prep/tariffs/fetch_dates.py`): future rates are not known yet.
2. **Writes the report as fetched** to `<tariff_key>.csv`. Nothing below changes this file, so it shows what RateAcuity returned.
3. **Leaves out tax rows**, if `tax_rows.yaml` lists the tariff key, and stops on a row that looks like a tax and is not listed. See [Tax rows](#tax-rows).
4. **Divides out a sales tax** for utilities whose RateAcuity rates include one (`UTILITY_EMBEDDED_SALES_TAX_RATES`). See [Rates are before tax](#rates-are-before-tax).
5. **Takes a revenue tax out of the rows that carry it**, if `embedded_revenue_taxes.yaml` lists the tariff key: each listed row is multiplied by one minus the tax rate. See [Rates are before tax](#rates-are-before-tax).
6. **Applies rate corrections**, if `rate_corrections.yaml` lists the tariff key. A correction is the filed rate, entered before tax. See [Rate corrections](#rate-corrections).
7. **Takes out a customer baseline excess charge**, if the tariff key is listed in `customer_baseline_excess_charges.yaml`.
8. **Converts the rest to URDB** with `tariff_fetch`. All rows billed per therm or per ccf are summed into one volumetric rate for each month, in $/kWh (29.3 kWh per therm, 29.31 per ccf, six decimals). Rows billed per month are summed into the fixed charge.
9. **Writes `<tariff_key>.json`**, with the customer baseline excess charge, if any, as its own entry. Its `description` notes each adjustment made.

## Rates are before tax

Every gas tariff JSON holds **before-tax** rates, as every electric tariff does. Taxes passed through on the bill are left out. [charge_decisions.md, Taxes](charge_decisions.md#taxes) gives the rule for all states and the reasons for it.

RateAcuity is not consistent about tax, so for each new utility read the raw CSV against the filed tariff and work out, row by row, whether the value includes a tax:

| What RateAcuity gives                                      | What to do                                                                                                                                                                                                                                                                                               |
| ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Every rate with a sales tax inside, no tax row             | Add the utility to `UTILITY_EMBEDDED_SALES_TAX_RATES` with the tax rate. The fetch divides each rate by one plus the rate. NJ: NJNG, SJG and Elizabethtown.                                                                                                                                              |
| Most rates with tax inside, but one row already before tax | Also list that row in `UTILITY_PRE_TAX_RATE_NAMES`, so it is not divided twice. NJ: SJG's `basic gas supply`.                                                                                                                                                                                            |
| Every rate before tax                                      | Nothing. NJ: PSE&G, whose tariff prints each charge before and with tax.                                                                                                                                                                                                                                 |
| A tax as its own row, billed as a percentage               | Nothing: percentage rows are applied only with `--apply-percentages`. Do not pass it for a tariff with a tax row.                                                                                                                                                                                        |
| A tax as its own row, billed per therm, ccf or month       | List the row in the state's `tax_rows.yaml`, with the tariff sheet or law that states the tax. The fetch leaves it out. MD: BGE, Washington Gas, Columbia, Chesapeake.                                                                                                                                   |
| Some rows with a revenue tax inside, no tax row            | List those rows in the state's `embedded_revenue_taxes.yaml`, with the tax rate and the filed source that shows each row carries the tax. The fetch multiplies each by one minus the rate and stops if a listed row is missing. MD: BGE's customer charge, delivery and Rider 7 (2% gross receipts tax). |

Record what you found for each utility in the project's decision doc, with the tariff's own statement about tax. Then check the JSON's rates against the before-tax figures the tariff prints, or against its with-tax figures divided by one plus the tax rate.

## Config files

All are in `rate_design/hp_rates/<state>/config/tariffs/gas/`.

| File                                    | Required                                   | What it says                                                                                  |
| --------------------------------------- | ------------------------------------------ | --------------------------------------------------------------------------------------------- |
| `rateacuity_tariffs.yaml`               | Yes                                        | The state, and for each gas utility, each tariff key and the RateAcuity schedule it fetches   |
| `customer_baseline_excess_charges.yaml` | Only if a tariff has such a charge         | For each such tariff key, which RateAcuity row is the charge and what its baseline is         |
| `rate_corrections.yaml`                 | Only if RateAcuity has a rate wrong        | For each correction, the tariff keys, RateAcuity row and months, and the filed rate           |
| `tax_rows.yaml`                         | Only if a report has a tax row             | For each tax, the tariff keys, the RateAcuity row, the tax and where it is stated             |
| `embedded_revenue_taxes.yaml`           | Only if a rate has a revenue tax inside it | For each tax, the tariff keys, the tax rate, the RateAcuity rows that carry it and the source |

The rates of a sales tax inside every rate are not in a config file. They are `UTILITY_EMBEDDED_SALES_TAX_RATES` and `UTILITY_PRE_TAX_RATE_NAMES` in the fetch script.

## Check every row of the raw CSV

`tariff_fetch` converts a row only if it knows the row's billing unit (`rate_determinant`): `per therm`, `per ccf`, `per month` and its variants, and `percent`. A row billed any other way is left out of the JSON. The fetch logs a `Validation:` warning for it and carries on.

So after the first fetch of a schedule, read the raw CSV and account for every row that is not zero:

- It is in the JSON's volumetric rate or fixed charge, or
- it is left out on purpose, and the decision doc says why, or
- it is a customer baseline excess charge and has an entry in the config file below.

A `percent` row is applied only with `--apply-percentages`. Demand charges (for example a maximum daily quantity charge on a multi-family schedule) are left out, and the gas bill calculations cannot bill them.

Then check the values against the utility's filed tariff, month by month, as [rate_corrections.md](rate_corrections.md#how-to-find-a-wrong-rate) describes for electric rates. RateAcuity's `effective_date` column is the date of a row's latest change, not the date of each monthly value.

## Tax rows

RateAcuity sometimes lists a tax as a row of its own, billed per therm, per ccf or per month. Unless the fetch is told, the row is summed into the tariff like any other. `tax_rows.yaml` names those rows, and the fetch drops them before it sums.

Each entry has five fields, all required:

```yaml
- tariff_keys: [<tariff_key>, ...]
  rateacuity_rate: <the row's "rate" on RateAcuity>
  rateacuity_rate_determinant: <the row's "rate_determinant" on RateAcuity>
  tax: <the tax and who levies it>
  source: >-
    Where the filed tariff or the law states the tax and its rate.
```

- **`tariff_keys`** must be keys of a `rateacuity_tariffs*.yaml` in the same directory. One file serves every fetch config in the directory: Maryland has a second config for Chesapeake's phase 2 rates.
- **Every row with that `rate` and `rate_determinant` is dropped.** RateAcuity repeats a tax once per location (BGE's county taxes) or season.
- **`percent` rows are not listed.** They are never summed into a rate.
- **`source`** is the tariff sheet or the law, never RateAcuity. A row is a tax when the money goes to a government and the tariff or law says so. A credit that returns tax savings to customers (PSE&G's Tax Adjustment Credit) is not.

The fetch stops instead of writing a tariff:

- **If a listed row is missing.** RateAcuity may have renamed it, and the tax would be summed in under its new name.
- **If a row looks like a tax and is not listed.** Any row billed per unit or per month whose name contains "tax", "taxes" or "franchise" must be either listed for the tariff or named in `RATE_NAMES_THAT_ARE_NOT_TAXES` in the fetch script. This runs for every tariff in every state, so a new tax row cannot reach a tariff because nobody looked at it. Read the filed tariff, then do one or the other.

The name check is a net, not the rule. A tax under a name it does not catch (Washington Gas's is "franchise fee" on RateAcuity, caught only by "franchise") still has to be found by reading the raw CSV against the tariff, as [Check every row of the raw CSV](#check-every-row-of-the-raw-csv) says.

The raw CSV keeps the row. The JSON's `description` says which rows were left out. `tests/test_fetch_gas_tariffs_rateacuity.py` runs the check on every committed raw CSV in every state.

In use: Maryland, `rate_design/hp_rates/md/config/tariffs/gas/tax_rows.yaml`. See [md_taxes_left_out.md](../../../decisions/2026_md_hp_rates/rates/md_taxes_left_out.md).

## Rate corrections

RateAcuity's copy of a tariff is sometimes wrong, and the filed tariff is the authority. Where a row is wrong in some months and RateAcuity has no other row with the right value, `rate_corrections.yaml` replaces RateAcuity's value in those months with the filed rate. The electric fetch has the same tool ([rate_corrections.md](rate_corrections.md)), and the same evidence rules apply: cite the filed tariff page that states the rate, never a secondary source.

Each entry names the tariff keys, the RateAcuity row (`rateacuity_rate`, `rateacuity_rate_determinant`), the months (`first_month` to `last_month`), RateAcuity's value in those months and the filed rate, both before tax and in the row's unit, whether RateAcuity is right after the correction (`rateacuity_correct_after`), and the reason and sources. The file's header lists the fields. The fetch applies corrections after it divides out a sales tax, and notes each one in the JSON's `description`.

The fetch stops instead of writing a tariff:

- **If RateAcuity's value has changed** in a corrected month. RateAcuity may have fixed its data: check, then update or remove the entry.
- **If the window has a month after `last_month` and `rateacuity_correct_after` is false.** RateAcuity is known to get the row wrong, and nobody has checked the filed tariff for that month. Check it, then extend `last_month` (or add an entry if the rate changed). If the filed tariff shows RateAcuity has the right rate after the correction, set `rateacuity_correct_after` to true: the fetch then corrects the listed months and takes RateAcuity's value in later ones.

## Customer baseline excess charges

### What they are

Some gas utilities bill a charge on the part of a customer's use that is above a threshold set by that customer's own use in other months. PSE&G's Balancing Charge is the example: in each billing month from October through May, it is charged on the therms above the customer's average daily use in June through September times the days in the month.

The threshold is different for every customer, so a URDB tier cannot hold it. RateAcuity reports the row with a billing unit `tariff_fetch` does not know (`per balancing use therm`), so an unadjusted fetch leaves the charge out for everyone.

The platform's name for this kind of charge is the **customer baseline excess charge**. It is a name for the billing rule, not for any utility's charge. Each utility has its own name for its charge, and the config file records which is which.

### When a charge is one

Decide case by case, from the utility's tariff. The charge is a customer baseline excess charge when the tariff defines the billed quantity as the customer's use above an amount computed from that same customer's use in other months.

These are not, and need no entry:

| The charge                                                | Where it is handled                                                  |
| --------------------------------------------------------- | -------------------------------------------------------------------- |
| A balancing or other rider charged on every therm         | It is a `per therm` row and is summed into the volumetric rate       |
| A block rate with the same block sizes for every customer | URDB tiers, which `tariff_fetch` builds from the row's start and end |
| A rate that differs for heating and non-heating customers | Two tariff keys, assigned by the gas tariff mapper                   |
| A demand or maximum daily quantity charge                 | Not billed (see above)                                               |

A state where no utility has such a charge has no file, and nothing else about its fetch or its bills changes.

### Evidence an entry needs

- **The tariff sheet that states the rule**: which months are billed, and how the baseline is computed. Quote it in the decision doc.
- **The tariff sheet that gives the rate.**
- **The RateAcuity row**: its `rate`, `rate_determinant` and `season`, as they appear in the raw CSV.

### Writing the file

The file is `rate_design/hp_rates/<state>/config/tariffs/gas/customer_baseline_excess_charges.yaml`, next to `rateacuity_tariffs.yaml`. The fetch looks for it there by name. One entry per tariff key:

```yaml
<tariff_key>:
  name: <what the utility's tariff calls the charge>
  rateacuity_rate: <the row's "rate" on RateAcuity>
  rateacuity_rate_determinant: <the row's "rate_determinant" on RateAcuity>
  billed_per: <therm or ccf>
  baseline_months: [<months whose average daily use is the baseline>]
  source: >-
    Where the utility's tariff states the rate and the rule.
```

- **All six fields are required**, and no others are accepted.
- **`<tariff_key>`** must be a key in `rateacuity_tariffs.yaml`. A schedule fetched under two keys needs an entry for each.
- **`name`** is copied into the tariff JSON, so the entry there can be traced back to the utility's charge.
- **`rateacuity_rate` and `rateacuity_rate_determinant`** together must match exactly one row of the report.
- **`baseline_months`** are month numbers, 1 to 12. They must not include a month the charge is billed in.
- **The months the charge is billed in are not in the file.** They come from the row's `season` on RateAcuity (`10/01 - 05/31` for PSE&G), which must cover whole months.

### What the fetch does with it

- **Takes the row out of the volumetric rate** and converts its rate to $/kWh in the same way as the other rows.
- **Writes the entry** to the tariff JSON, with the rate of each billed month taken from that month of the fetched window:

  ```json
  "customer_baseline_excess_charge": {
    "name": "Balancing Charge",
    "baseline_months": [6, 7, 8, 9],
    "rate_unit": "$/kWh",
    "rate_by_month": {"1": 0.003225, "2": 0.003225, "10": 0.003225}
  }
  ```

- **Stops instead of guessing.** The fetch fails if the row is missing, if two rows match, if the row has no season or one that is not whole months, if a billed month has no rate, or if the file names a tariff key that is not being fetched. A row RateAcuity renames therefore cannot drop out of the tariff unnoticed.
- **Leaves the raw CSV as fetched**, with the row in it.

### How the charge is billed

`utils/bills/gas_bills.py` bills the entry for any tariff that has one. For each building on the tariff:

1. Baseline: the building's gas use over the baseline months, divided by the days in them.
2. In each billed month, the excess is the month's use above the baseline times the days in the month, and never below zero.
3. The charge is the excess times that month's rate.

Both places that bill gas call it: the master bills (`utils/post/gas_bills.py`) and the CAIRO gas patch (`utils/mid/patches.py`). A tariff without the entry is billed as before. CAIRO itself reads only the URDB keys it knows and ignores the entry.

The baseline comes from the same simulated year as the billed months. A tariff that compares each winter month with the preceding summer is billed against the same year's summer.

### What it supports

One charge per tariff, with a baseline that is average daily use over a fixed set of months, billed by whole months, at a rate per therm or per ccf. A rule of another shape (a baseline from the single lowest month, say, or a baseline with an allowance added) needs the calculation in `utils/bills/gas_bills.py` extended first.

### After adding an entry

1. Refetch. The log names the charge and the months it is billed in.
2. Check the JSON: the volumetric rate no longer includes the row, and each `rate_by_month` value times 29.3 (or 29.31) is the tariff's rate for that month.
3. Run the tests. `tests/test_fetch_gas_tariffs_rateacuity.py` checks, for every state, that the tariffs listed in the file are exactly the JSONs that have the entry.
4. Record the decision in the project's decision doc: the rule as the tariff states it, the sheets, and what the charge comes to on ResStock loads.

### In use

PSE&G's Balancing Charge on Rate Schedule RSG is the one charge in use: `rate_design/hp_rates/nj/config/tariffs/gas/customer_baseline_excess_charges.yaml`, tariff key `pseg_residential`. See [gas_tariffs.md](../../../decisions/2026_nj_hp_rates/tariffs/gas_tariffs.md#pseg-balancing-charge).
