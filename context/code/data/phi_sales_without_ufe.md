# PHI "Sales Without UFE" hourly loads (Pepco MD, Pepco DC)

What the `data/phi/sales_without_ufe/` pipeline downloads from Pepco Holdings' public supplier portal: the source, its time and daylight-saving conventions, what it covers and what it is missing, and how to run it. How the Pepco DC series is used to build a Maryland-only Pepco load is in [pjm_hourly_loads.md](pjm_hourly_loads.md) and [md_pepco_dist_mc_methodology.md](../../methods/marginal_costs/md_pepco_dist_mc_methodology.md) §5.2.

## Source

- Portal: PHI Supplier Relations, "Sales Without UFE",
  <https://supplierrt.pepcoholdings.com/login/suppliersupport/SalesWithoutUFE.aspx>. No login is needed. The page says the data is "made available for informational proposes only in response to the COVID-19 pandemic event" and is provided "AS IS". No documentation of its contents was found.
- Form: an ASP.NET page. A GET returns the `__VIEWSTATE`, `__VIEWSTATEGENERATOR` and `__EVENTVALIDATION` fields. A POST with `txtFromDate` and `txtToDate` (`mm/dd/yyyy`) and `ddldataRange` (`PEPCO DC`, `PEPCO MD`, `DPL MD`, `DPLDE` or `All`) returns one HTML table, `cph_MainContent_gridUFEdata`. A full year in one request works.
- Access quirk (December 2026): the portal answers "Request Rejected" to some browser-like User-Agent strings, such as a bare `Mozilla/5.0`. The requests library's default User-Agent works.
- Coverage: 3/1/2020 to a few days before the download. Ranges before March 2020 return "No data Available".
- The same portal has class-average load-research profiles (`ProfileData.aspx?cmp=Pepco`, back to at least 2019). They are per-customer shapes, not totals, and this pipeline does not fetch them.

## Table and output

The table has columns `Date, JURISDICTION, SERVICE TYPE, HOUR_1 … HOUR_24`, with one row per day and service type (`LARGE`, `RESIDENTIAL`, `SMALL`). Values are kWh in the hour, which equals average kW.

Output: `s3://data.sb/phi/sales_without_ufe/jurisdiction=<pepco_md|pepco_dc>/year=YYYY/data.parquet`, columns:

| Column         | Type                               | Meaning                              |
| -------------- | ---------------------------------- | ------------------------------------ |
| `timestamp`    | `Datetime(us, "America/New_York")` | Start of the hour, as in PJM's loads |
| `date`         | `Date`                             | The portal's date                    |
| `hour_ending`  | `Int8`                             | The portal's hour number, 1–24       |
| `service_type` | `String`                           | `LARGE`, `RESIDENTIAL` or `SMALL`    |
| `load_kwh`     | `Float64`                          | As published                         |

## Time conventions

- `HOUR_n` is the hour ending at n:00 Eastern Prevailing Time, so `timestamp` is (n − 1):00. Checked against PJM's PEPCO load area: the correlation is highest at zero offset (0.980, against 0.96 at ±1 hour).
- Spring forward: `HOUR_3` (02:00–03:00) does not exist. The portal prints 0, and the converter drops it (it raises if the value is nonzero).
- Fall back: the day has 25 hours but the portal prints 24 values, and none is doubled. The converter takes `HOUR_2` as the first (EDT) 01:00 hour, so the repeated EST 01:00 hour is absent. A full year therefore has 8,759 rows per service type (8,783 in a leap year). Consumers that need every hour fill that one.
- Against the repo's timestamp convention (RDP-290): this is raw source data, so it is stored tz-aware in the prevailing zone (`America/New_York`), hour-beginning, like the PJM loads it is combined with. Marginal-cost 8760s built from it are converted to the utility's standard zone (`EST`) before ranking and written under `marginal_costs_v2/`.
- `SMALL` in Pepco MD goes negative on some sunny spring middays (net metering; 15 hours in 2026, down to −27 MWh). The loads are net of customer generation. The validator reports these hours but does not fail.

## Coverage: what is complete and what is not

Annual sums compared with EIA-861 retail sales (2024):

| Series                                       | Portal    | EIA-861    | Portal ÷ EIA |
| -------------------------------------------- | --------- | ---------- | ------------ |
| Pepco MD residential                         | 5,490 GWh | 5,500 GWh  | 100%         |
| Pepco MD non-residential (`LARGE` + `SMALL`) | 4,409 GWh | 7,906 GWh  | 56%          |
| Pepco DC, all service types                  | 9,885 GWh | 10,129 GWh | 98%          |

The Maryland non-residential shortfall is about 3.5 TWh in every year from 2021 to 2025. PJM confirms it: the PEPCO load area (Pepco DC + Pepco MD, SMECO excluded) totals 1.23 times the portal's MD + DC sum, where line losses alone would give about 1.06. The unexplained remainder averages about 390 MW and is nearly flat (about 370 MW at night, 500 MW on summer afternoons), which looks like large institutional or industrial load. Which Maryland customers are left out is not documented. The Pepco DC series and the Pepco MD residential series are complete; the Pepco MD total is not.

## Running it

```bash
just -f data/phi/sales_without_ufe/Justfile prepare        # 2020 to the current year, PEPCO MD and PEPCO DC
just -f data/phi/sales_without_ufe/Justfile prepare 2024 2025 "PEPCO MD,PEPCO DC"
just -f data/phi/sales_without_ufe/Justfile upload
just -f data/phi/sales_without_ufe/Justfile clean
```

There is no `update` recipe. The portal may revise recent days, so `prepare` re-downloads whole years (about 2 MB of HTML per jurisdiction-year).
