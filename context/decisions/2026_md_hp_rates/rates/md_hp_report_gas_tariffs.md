# MD HP report: calendar-2025 gas tariffs

Gas tariffs for the 2026 Maryland heat pump report (BGE and Pepco territories). Gas bills are the "before" bill for gas-heated homes, so they set the savings from switching to a heat pump. The electric side is in [md_hp_report_bge_pepco_rates.md](md_hp_report_bge_pepco_rates.md); these gas tariffs follow the same charge rules. Tracked in Linear RDP-323 (taxes: RDP-319).

## Where they live and how the report uses them

The report's tariffs are in `rate_design/hp_rates/md/config/tariffs/gas/cy2025/`, with **the same file names** as the Rate Acuity tariffs in `tariffs/gas/`. Each building's gas tariff comes from its `tariff_key` in the gas tariff map (`tariff_maps/gas/{utility}_u{upgrade}.csv`) and the file `<directory>/<tariff_key>.json`, so keeping the names lets the existing maps work unchanged. A `_cy2025` suffix would have needed a second set of gas maps.

The directory is set by `path_tariffs_gas` in the pipeline YAML (default `tariffs/gas`). Only `pipeline_bge_report.yaml` and `pipeline_pepco_report.yaml` set it to `tariffs/gas/cy2025`. It reaches the CAIRO runs (generated scenario YAMLs) and the master bills (`build_master_bills_prefect.py`), and preflight fails if a map names a key with no file in the directory. The testimony and all other states still use `tariffs/gas/`.

The BGE and Pepco maps (upgrades 00 and 01) reference only these five keys, so only they are in `cy2025/`. Chesapeake and Columbia Gas are not used by the report and were not rebuilt.

Each JSON has a companion CSV listing the included components by month; the CSV rows sum to the JSON. JSON rates are $/kWh at 29.3 kWh/therm, the factor the existing Rate Acuity JSONs use.

## Charge rules

As for electric: keep base delivery, customer charges, gas supply and program surcharges (EmPOWER); drop taxes and true-ups (decoupling and other reconciliations).

## BGE Schedule D (`bge_residential`)

The table gives the tariff's figures. Three of them include Maryland's 2% gross receipts tax, and the tariff file holds them × 0.98: customer charge $15.533, delivery $0.878374/therm, and Rider 7 (−$0.000098 in January, $0.005194 after). Sources: [md_taxes_left_out.md](md_taxes_left_out.md).

| Component                                            | In/out | 2025 value                    | Source                                                                                                                                                                                                                               |
| ---------------------------------------------------- | ------ | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Customer charge                                      | In     | $15.85/month                  | GasScheduleD.pdf (P.S.C. Md. G-9, Suppl. 520) p. 25, Rate Year 2, Case 9692 / Order 90948                                                                                                                                            |
| Delivery                                             | In     | $0.8963/therm                 | Same page                                                                                                                                                                                                                            |
| Commodity (Rider 2, includes Rider 12)               | In     | $0.5186–0.6768/therm by month | BGE 12-month commodity price sheet; MD PSC Gas Commodity Fact Sheet                                                                                                                                                                  |
| Gas efficiency (Rider 1, EmPOWER)                    | In     | $0.1087/therm                 | BGE's 2027–2029 EmPOWER plan (Case 9890, ML 333852, PDF p. 152, Attachment 4): 2025 actual surcharge $0.1087; 2024 $0.0628, 2026 $0.0712. Also OPC (Case 9705 comments, Oct 15 2025, p. 13). Rate Acuity had $0.0628, the 2024 rate. |
| Gas choice and reliability (Rider 7)                 | In     | −$0.0001 Jan, $0.0053 Feb–Dec | Standing cost pool (pipeline capacity, gas choice program), GasRiders5thru8.pdf pp. 90–92; values from the Jan 22 2025 PSC meeting (secondary report) and Rate Acuity                                                                |
| Monthly rate adjustment (Rider 8)                    | Out    | $0.0828–0.0896                | Decoupling true-up                                                                                                                                                                                                                   |
| MYP adjustment (Rider 15), revenue offset (Rider 18) | Out    | —                             | Reconciliations                                                                                                                                                                                                                      |
| County energy tax, fuel-energy surcharge             | Out    | —                             | Taxes                                                                                                                                                                                                                                |

Net effect: about −$0.13 to −$0.14/therm (−8%).

## Washington Gas Rate Schedule 1 (`washington_gas_heating`, `washington_gas_nonheating`)

Source: WGL P.S.C. Md. No. 6, June 2025 edition.

| Component                                 | In/out                   | 2025 value                                                       | Source                                                                                                                                                                                                                                                                                                                                      |
| ----------------------------------------- | ------------------------ | ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| System charge                             | In                       | $11.85/month                                                     | Rate Schedule 1, p. 3 (effective May 1 2024)                                                                                                                                                                                                                                                                                                |
| STRIDE (GSP 32)                           | In (fixed, year average) | heating $1.99 Jan–Apr / $1.90 May–Dec; non-heating $1.30 / $1.25 | Infrastructure cost recovery per customer. Values from Rate Acuity; **no 2025 primary source found**. URDB has one fixed charge, so the JSON uses the year average.                                                                                                                                                                         |
| Distribution                              | In                       | 46.21¢ heating / 41.80¢ non-heating                              | Rate Schedule 1, p. 3                                                                                                                                                                                                                                                                                                                       |
| Purchased gas charge (GSP 16)             | In                       | $0.4399–0.8120/therm by month                                    | MD PSC Gas Commodity Fact Sheet                                                                                                                                                                                                                                                                                                             |
| EmPOWER (GSP 33)                          | In                       | $0.0404 Jan–May, $0.0587 Jun–Dec                                 | WGL's gas EmPOWER factor changes with the June bill cycle, unlike the January reset of electric EmPOWER. $0.0587: Ninth Revised Page 104 (June 2025 bill cycle). **$0.0404 not confirmed against Eighth Revised Page 104**; OPC cites $0.0556, but WGL's 2025 bill example implies about $0.048 averaged over the year, which fits $0.0404. |
| Demand-side management (GSP 22)           | In                       | +$0.0001/therm                                                   | Eighth Revised Page 84, net factor; Rate Acuity had the sign reversed                                                                                                                                                                                                                                                                       |
| Revenue normalization adjustment (GSP 30) | Out                      | was $0.05 (cap)                                                  | Decoupling true-up                                                                                                                                                                                                                                                                                                                          |
| Firm credit adjustment (GSP 20)           | Out                      | —                                                                | Reconciliation                                                                                                                                                                                                                                                                                                                              |
| Franchise tax surcharge (GSP 27)          | Out                      | $0.0041                                                          | Tax                                                                                                                                                                                                                                                                                                                                         |

Net effect: about −5 to −6¢/therm.

## UGI Central Penn Rate B (`ugi_central_penn_residential`)

One BGE-territory building. Rate B (UGI MD Gas No. 1, Schedule B p. 5) block rates already include $2.200/Mcf of gas cost (PGA clause p. 12). The Rate Acuity tariff added the Pennsylvania price to compare on top, double-counting supply; that is removed. Ccf are converted at 1.037 therms/Ccf (a standard heat content, not UGI-specific). The $2.80 minimum bill is not modeled.

**Open:** UGI's 2025 Maryland PGA factors (the deviation from the $2.200/Mcf base, Case 9516(h)) were not found, so Rate B is billed as published and this home's gas bill is likely understated.

## Effect on the report

Batch `md_20261218_report_a` vs `md_20261217_report_a` (gas-heated homes, weighted annual averages, before OHEP credits): gas bills fall $75 (BGE) and $35 (Pepco); heat pump savings at the fair seasonal rate fall from $305 to $246 (BGE) and $92 to $65 (Pepco).

## Still to confirm

- WGL Jan–May 2025 EmPOWER ($0.0404): WGL's Nov 2024 filing in Case 9705.
- WGL 2025 STRIDE values.
- UGI 2025 MD PGA factors: Case 9516(h).

The MD PSC case site blocks automated access; use the laptop route in reports2's `mdpuc-documents` skill.

## CAIRO's run-folder gas bills

Use the master bills (`all_utilities/<batch>/.../comb_bills_year_target/`) for gas. The gas and combined bill files inside each CAIRO run folder are wrong by roughly an order of magnitude, in this batch and the ones before it (Linear RDP-320). The report reads only master bills, and BAT and I-COS use electric bills only.
