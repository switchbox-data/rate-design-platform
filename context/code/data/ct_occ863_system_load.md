# OCC-863 system load (Eversource CT, Docket 26-05-10)

OCC-863 asked for hourly system load, hourly marginal cost, monthly system peak, and a residential
class 8760, for three historical years and three forecast years. Eversource's response (filed
October 6, 2026) points each subpart at an attachment. Subparts (a) and (c) use hourly
distribution-substation loads. The response says no forecasted hourly system loads are available.
Subpart (b) assigns the system-wide marginal substation and trunkline cost per kW to each hour type
within the month.

## Where the files are

Raw workbooks, the discovery-request PDF, and the parquets built from Attachments 3 and 4:

```text
s3://data.sb/eversource/occ863/
├── pdf/OCC-863_Final.pdf
├── xlsx/attachment-1.xlsx    # (a) hourly system load, 2023–2025
├── xlsx/attachment-2.xlsx    # (b) hourly marginal cost by month, primary and secondary
├── xlsx/attachment-3.xlsx    # (c) monthly maximum MW, plus the hourly loads for 2022–2025
├── xlsx/attachment-4.xlsx    # (d) 2025 hourly kW for Rates 1, 5, and 7
└── parquet/
    ├── system_load.parquet
    ├── system_monthly_peak_mw.parquet
    ├── rate_1_load.parquet
    ├── rate_5_load.parquet
    ├── rate_7_load.parquet
    ├── month_hour_marginal_costs_all_days_secondary.parquet
    ├── month_hour_marginal_costs_weekday_secondary.parquet
    ├── month_hour_marginal_costs_weekend_holidays_secondary.parquet
    ├── month_hour_marginal_costs_all_days_primary.parquet
    ├── month_hour_marginal_costs_weekday_primary.parquet
    ├── month_hour_marginal_costs_weekend_holidays_primary.parquet
    ├── month_hour_probability_of_peak_weekday.parquet
    └── month_hour_probability_of_peak_weekend_holidays.parquet
```

The workbooks are not in git.

The pipeline is `data/eversource/occ863/`. Its Justfile stages the workbooks
and parquets inside the repo (both git-ignored), then syncs the parquets back to the S3 prefix
above:

```text
data/eversource/occ863/
├── Justfile
├── convert_occ863_xlsx_to_parquet.py   # subcommands: system-load, rate-class-load, month-hour-mc, probability-of-peak, all
├── xlsx/       # fetch: aws s3 sync from .../occ863/xlsx/
└── parquet/    # convert: the 13 parquets listed above; upload: aws s3 sync to .../occ863/parquet/
```

```bash
# Everything: fetch the workbooks, then convert all four attachments' outputs
just -f data/eversource/occ863/Justfile prepare
just -f data/eversource/occ863/Justfile upload
just -f data/eversource/occ863/Justfile clean   # remove xlsx/ and parquet/
```

The converters check every output and exit non-zero before writing a parquet, so there is no
separate `validate` recipe.

## Why page 2, not Attachment 1

Attachment 1 (subpart a) and Attachment 3 page 2 are the same substation-sum series where they
overlap. They differ on three hours: 1:00 a.m. on the fall-back Sunday in 2023, 2024, and 2025.
Attachment 1 stores exactly twice the page 2 value there. Page 1's November "Max MW" matches page
2, so the doubled hour is the one to drop. Page 2 also includes 2022, which Attachment 1 does not.
Both sheets fill the missing spring-forward hour (2:00 a.m.) with the average of the hours on
either side.

`system_load.parquet` is built from page 2. `system_monthly_peak_mw.parquet` is page 1. The
converter checks that each page 1 peak equals the maximum of that month on page 2.

## Columns

`system_load.parquet` has `timestamp` (hour-beginning, no timezone) and `load_mw`. One file holds
2022–2025. 2024 has 8,784 hours because February 29 is kept. A few Excel timestamps sit a fraction
of a second before the hour; the converter rounds those to the nearest hour. The load is the sum
across distribution substations, in megawatts. It is not a per-substation average and not ISO-NE
zone load.

`system_monthly_peak_mw.parquet` has `year`, `month` (1–12), and `peak_mw`. Four years, 48 rows.

Rebuild both (the workbooks must already be in `xlsx/`; `fetch` puts them there):

```bash
just -f data/eversource/occ863/Justfile convert-system-load
```

## Rate-class loads (Attachment 4)

Attachment 4 is the 2025 hourly class load for residential Rates 1, 5, and 7, in kW. Excel row 8
is the header `Interval Ending EST`. The hourly rows begin on the next row. Each stamp is the end
of the hour, in Eastern Standard Time, so the first step is one hour earlier:
`2025-01-01 01:00:00` becomes `2025-01-01 00:00:00`, and `2026-01-01 00:00:00` becomes
`2025-12-31 23:00:00`. The sheet already has 8,760 stamps, including a normal 24-hour day on both
the spring-forward and fall-back Sundays.

The title block, Peak Demand, Total Usage, and the footer check are not stored. The converter
checks that the hourly maximum equals Peak Demand and the hourly sum equals Total Usage while the
stamps are still Eastern Standard Time, then drops those rows.

The stored `timestamp` is then local wall-clock time, with no timezone, matching
`system_load.parquet`. Winter hours are unchanged. Summer hours move forward one hour. On the
fall-back morning the two standard-time hours that share local 01:00 are averaged. The
spring-forward 02:00 hour, which the standard-time series does not have, is the average of local
01:00 and 03:00.

Each parquet has `timestamp`, `load_kw`, and `load_mw` (`load_kw / 1000`).

```bash
just -f data/eversource/occ863/Justfile convert-rate-class-load
```

## Attachment 2: marginal cost by month and hour

Page 1 is secondary service and page 2 is primary. Each has three month-by-hour matrices in
`$/kWh`: all day types, weekdays, and weekends plus public holidays. Above each matrix a "No Days"
row gives the day count for that month. The `voltage` argument `secondary` reads page 1 and `primary`
reads page 2. Each run writes three parquets, melted to one row per month and hour. The names end
in `_secondary` or `_primary`:

| File stem                                    | Matrix                       |
| -------------------------------------------- | ---------------------------- |
| `month_hour_marginal_costs_all_days`         | all day types                |
| `month_hour_marginal_costs_weekday`          | weekdays only                |
| `month_hour_marginal_costs_weekend_holidays` | weekends and public holidays |

| Column             | Meaning                                                             |
| ------------------ | ------------------------------------------------------------------- |
| `month`            | 1–12                                                                |
| `hour`             | 0–23, the hour label on the sheet                                   |
| `num_days`         | That matrix's "No Days" count for the month, repeated on every hour |
| `mc_total_per_kwh` | The matrix value, in `$/kWh`, same name as the dist-and-sub-tx 8760 |

For each month the all-day-types day count must equal the weekday count plus the
weekend-and-holiday count. The fourth sheet is a copy of page 3 (the probability-of-peak table)
with an extra `dist_mc` column, not a copy of page 2.

The converter reads cells with openpyxl, not `pl.read_excel`. Calamine turns a column that mixes
text and numbers into strings and keeps only about nine significant digits, which put up to a
3e-5 relative error into the matrix values.

```bash
just -f data/eversource/occ863/Justfile convert-month-hour-mc secondary
just -f data/eversource/occ863/Justfile convert-month-hour-mc primary
```

## Attachment 2 page 3: probability of peak

Page 3 (the sheet name ends in a space: `"OCC-863 Attachment 2 Page 3 "`) holds the inputs to pages
1 and 2. Columns A–G are a long table with one row per month, day type (1 weekday, 2 weekend or
holiday), and hour, plus `PoP`, the share of distribution peaks (from 2022–2025 hourly substation
loads) in that slot. Two `SUMIFS` matrices pivot it: "Weekday Hourly Probability of Peak" and
"Weekend / Holiday Hourly Probability of Peak". All 576 cells sum to 1. Weekdays hold about 0.77,
and the largest cell is July hour 18 on weekdays (0.063).

Every cost on pages 1 and 2 is computed from these matrices:

$$
MC_{m,h,\text{weekday}} = \frac{S \cdot PoP_{m,h,\text{weekday}}}{D_{m,\text{weekday}}}
$$

The weekend-and-holiday matrix works the same way. The all-day-types matrix is
$S\,(PoP_{\text{weekday}} + PoP_{\text{weekend}}) / (D_{\text{weekday}} + D_{\text{weekend}})$.
$S$ is 20.17 `$/kW-yr` times the loss factor: 21.2157 for secondary and 21.0986 for primary.
$D$ is that matrix's "No Days" count.

The converter writes two parquets, melted to one row per month and hour:

| File                                              | Matrix                       |
| ------------------------------------------------- | ---------------------------- |
| `month_hour_probability_of_peak_weekday`          | weekdays only                |
| `month_hour_probability_of_peak_weekend_holidays` | weekends and public holidays |

| Column                | Meaning                                                                       |
| --------------------- | ----------------------------------------------------------------------------- |
| `month`               | 1–12                                                                          |
| `hour`                | 0–23, the hour label on the sheet                                             |
| `num_days`            | That day type's "No Days" count for the month, from page 1                    |
| `probability_of_peak` | The matrix value as a fraction (the two files together sum to 1), not percent |

Page 3 has no day counts, so `num_days` comes from page 1. The converter checks that page 2 has
the same counts and that on both pages `mc_total_per_kwh * num_days / probability_of_peak` is one
constant, with zero cost wherever the probability is zero.

```bash
just -f data/eversource/occ863/Justfile convert-probability-of-peak
```

## Using this load for CT distribution marginal cost

`create-bulk-tx-mc-data` reads the two probability-of-peak parquets when `bulk_tx_method=month_hour`
(CT Eversource only). The default is `pop_kde`. The month-hour expansion
(`utils/data_prep/marginal_costs/methods/month_hour.py`, described in
`context/methods/marginal_costs/month_hour_allocation.md`) sets each cell to the AESC `$/kW-yr`
(69 in 2024 dollars, CPI-inflated to `target_dollar_year`, 2026 in `allocation.yaml`) times `probability_of_peak` divided by
`num_days`, then expands weekday vs weekend-and-holiday onto the calendar year. The 8760 sums to
that inflated annual total. `create-dist-mc-data` uses two of the cost outputs. Its default,
`dist_mc_method=month_hour`, runs the same `month_hour` method on the secondary weekday and
weekend-and-holiday `$/kWh` parquets. Its first fallback, `dist_mc_method=pop_occ863`, reads
`system_load.parquet` through a `from: parquet` load entry in
`rate_design/hp_rates/ct/config/marginal_costs/allocation.yaml`. The allocator keeps the requested year and ranks the
top 100 hours of that substation series
(`context/methods/marginal_costs/top_n_load_share_allocation.md`). The residential rate-class files
are a class shape; they are not the PoP load. See
`context/methods/marginal_costs/ct_eversource_dist_mc_methodology.md` §3.3 and §7.

`from: hive_load` scans a hive `utility`/`year` folder (the other states, and CT's
`pop_isone_zone` fallback). This prefix is one multi-year file, so it is read with
`from: parquet` instead.

```bash
just -f rate_design/hp_rates/ct/Justfile create-dist-mc-data 2025 --upload
just -f rate_design/hp_rates/ct/Justfile dist_mc_method=pop_occ863 create-dist-mc-data 2025 --upload
```
