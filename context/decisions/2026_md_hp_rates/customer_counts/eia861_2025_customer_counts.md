# 2026 MD heat pump rates: EIA-861 2025 customer counts

What the 2026 Maryland heat pump report for legislators (BGE and Pepco) uses for 2025 residential customer counts and sales, and how the 2025 EIA-861 data was added to S3 (GitHub #637, RDP-310). The BGE rate-case testimony is separate and does not use these numbers.

## Which period each number covers

The report is aligned to calendar year 2025. Not every number on file is calendar 2025:

| Number                                     | BGE                                               | Pepco                                                 | Period                                                          | Calendar 2025? | Used by the uncalibrated runs? |
| ------------------------------------------ | ------------------------------------------------- | ----------------------------------------------------- | --------------------------------------------------------------- | -------------- | ------------------------------ |
| Residential customers (EIA-861)            | 1,220,644                                         | 558,809                                               | Jan–Dec 2025                                                    | Yes            | Yes                            |
| Residential sales, MWh (EIA-861)           | 12,894,122                                        | 5,587,482                                             | Jan–Dec 2025                                                    | Yes            | No (kWh scale factor is 1)     |
| Monthly rates and `default_cy2025` tariffs | see rates doc                                     | see rates doc                                         | Jan–Dec 2025                                                    | Yes            | Yes                            |
| Rate case customers                        | 1,222,270                                         | 557,631                                               | BGE Apr 2025–Mar 2026; Pepco Oct 2024–Sep 2025                  | No             | No                             |
| Rate case kWh                              | 13.01 TWh                                         | 5.66 TWh                                              | Same as above                                                   | No             | No                             |
| Rate case delivery revenue requirement     | $780.4M current base distribution revenue (Karas) | $420.0M after the Case 9820 increase; $392.5M current | Same test years; Pepco's $420.0M is at rates effective Aug 2026 | No             | No                             |

The rate case rows are listed so they are not mistaken for calendar-2025 values.

## Decision

| Choice        | Value                                                                                                                                |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| Source        | EIA-861 2025 (final), from PUDL `core_eia861__yearly_sales`, release `v2026.12.0` (`PUDL_STABLE_VERSION` in `data/eia/constants.py`) |
| Pipeline      | `data/eia/861/` (`just -f data/eia/861/Justfile fetch`, then `upload-year 2025`)                                                     |
| Output        | `s3://data.sb/eia/861/electric_utility_stats/year=2025/state=<state>/data.parquet`, 51 partitions (50 states and DC)                 |
| Schema        | Same as `year=2001` to `year=2024`: sales, revenue and customer columns are Float32 (`OUTPUT_SCHEMA` in the fetch script)            |
| Earlier years | Not rewritten. `year=2024` and earlier keep the objects already on S3                                                                |
| Testimony     | Keeps the Karas test-year customer count (Docket 331766, Exhibit E-3)                                                                |

## Why v2026.12.0, not v2026.9.0

`v2026.12.0` is the newest PUDL release and the one `stable` points to. Its 2025 EIA-861 data is EIA's final release (also final in v2026.10.0 and v2026.11.0). `v2026.9.0` carried only EIA's provisional 2025 release, which left out Pepco, ConEd, CT Eversource and most other large IOUs, so it is not used.

## 2025 values

Residential, total delivery (bundled plus delivery-only, as for every year in this dataset):

| Utility | EIA ID | Residential customers | Residential sales (MWh) |
| ------- | ------ | --------------------- | ----------------------- |
| BGE     | 1167   | 1,220,644             | 12,894,122              |
| Pepco   | 15270  | 558,809               | 5,587,482               |

Pepco's row is the Maryland row only (`state=MD`).

The BGE rate case uses 1,222,270 test-year residential customers (Karas Exhibit E-3). That is 0.13% above the EIA-861 2025 count. The testimony keeps the Karas figure; the legislative report uses EIA-861 2025 for both utilities so BGE and Pepco come from one source and one year.

## Restatements in 2001-2024

PUDL v2026.12.0 was compared with the 2001-2024 partitions on S3 (built from v2026.2.0):

- No utility in MD, NY, RI, CT or NJ is restated.
- Across all states, the one real change is TX utility 88888 ("Withheld"): its industrial and commercial fields, and so its totals, change in 2008-2024. Its residential fields do not change. No modeled utility is affected.
- The rebuilt `year=2024` partitions equal the S3 copies cell for cell, apart from that TX row, once inputs are summed in Float32 as before.

EIA-176 (used by the ResStock gas scaler) moved to the same release through `data/eia/constants.py`. Values are identical through 2023. 2024 has restatements, but none in the scaler's inputs for MD, NY, RI, CT, NJ or DC, and the default 2018 scale factors do not change.

## Column types

PUDL changed its column types: customer counts are now Int64, and MWh and revenue are Float64. The S3 partitions have all numeric columns as Float32. The fetch script now casts sales, revenue and customer inputs to Float32 before summing, and casts the output to a fixed `OUTPUT_SCHEMA`, so new partitions have the same types as the old ones. Float32 is exact for customer counts below 2^24 (16.8M; the largest utility is about 5.3M). Revenue keeps the Float32 precision S3 already has (about ±$256 at $2.5B).

## Choices not taken

- Upload all years from v2026.12.0. Not done: #637 does not rewrite earlier years, and the only restatement (TX "Withheld") touches no modeled utility.
- Keep PUDL's new Int64/Float64 types for 2025. Not done: readers that scan several years would see mixed types across partitions.

## Revenue-requirement files

The report uses its own files in `rate_design/hp_rates/md/config/rev_requirement/`. The testimony files (`*_rate_case_test_year.yaml`) are not changed.

| File                                    | Customer count | Built from                                                                                                                        |
| --------------------------------------- | -------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `bge_large_number_report_cy2025.yaml`   | 1,220,644      | `bge_large_number_rate_case_test_year.yaml`, count swapped                                                                        |
| `pepco_large_number_report_cy2025.yaml` | 558,809        | Same structure, `utility: pepco`                                                                                                  |
| `bge_report_cy2025.yaml`                | 1,220,644      | `bge_rate_case_test_year.yaml`: RR, top-ups, kWh and bill determinants unchanged; customer scale factor and scaled kWh recomputed |

`bge_report_cy2025.yaml` is **not** calendar 2025 despite its name: only the customer count is. Its revenue requirement, top-ups and kWh are the Karas test year (Apr 2025–Mar 2026). No report run reads it.

There is no `pepco_report_cy2025.yaml`. PR #618's `pepco_rate_case_test_year.yaml` (Case 9820) has a test year of Oct 2024–Sep 2025, revenue at post-increase rates, an $8.67 customer charge (the 2025 tariff has $8.44) and no riders or supply, so swapping in the EIA count would not make it a 2025 figure. If Pepco is ever calibrated, start from the $392.5M current revenue, reconcile it with the 2025 rates, and add the riders and supply.

## Why not the rate case customer counts

The rate case counts differ from EIA-861 2025 by 0.13% (BGE) and 0.21% (Pepco). EIA-861 is calendar 2025 and counts both utilities the same way; the two rate case test years are different 12-month windows.

## Open items

- reports2 readers that pick the latest year (`gold_book_peaks.qmd` reads the max year on S3; `investigate_resstock.qmd` pins its own `PUDL_VERSION`) will see 2025. Flag them in the PR.
