# 2026 NJ heat pump rates: residential gas tariffs

The decisions behind the NJ residential gas tariffs: which schedules are billed, how buildings map to them, how tax and PSE&G's Balancing Charge are handled, and what has been checked against the filed tariffs. How the fetch works, for any state, is in [gas_tariff_fetch.md](../../../methods/data_prep/tariffs/gas_tariff_fetch.md).

Tariffs and config are in `rate_design/hp_rates/nj/config/tariffs/gas/`. To fetch, from `rate_design/hp_rates/`:

```bash
just s nj fetch-gas-tariffs            # January to December 2025
just s nj fetch-gas-tariffs 2025-07    # the 12 months from July 2025
```

## Decisions

| Item                   | Choice                                                                                                                                                                                                                           |
| ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Utilities              | All four NJ gas utilities: `pseg`, `njng`, `sjg`, `etg`.                                                                                                                                                                         |
| Source                 | RateAcuity gas history. Any 12-month window from January 2025; each month's rates go in that calendar month's period of the tariff.                                                                                              |
| Supply                 | Each utility's default supply (Basic Gas Supply Service). Third-party supply is not fetched.                                                                                                                                     |
| Tax                    | Rates are before the 6.625% Sales and Use Tax. See [Sales and Use Tax](#sales-and-use-tax).                                                                                                                                      |
| Tariff keys            | One per residential schedule, split into heating and non-heating only where the filed tariff sets two rates. See [Schedules and tariff keys](#schedules-and-tariff-keys).                                                        |
| Multifamily            | Every dwelling unit is billed as its own residential customer. See [Multifamily buildings](#multifamily-buildings).                                                                                                              |
| PSE&G Balancing Charge | Billed per building, on October–May use above that building's own June–September baseline. See [PSE&G Balancing Charge](#pseg-balancing-charge).                                                                                 |
| Tariff maps            | `config/tariff_maps/gas/pseg_u00.csv`, `pseg_u01.csv` and `pseg_u02.csv`, for the buildings whose electric utility is PSE&G. A home with no gas use in an upgrade gets `null_gas_tariff` there. See [Tariff maps](#tariff-maps). |

## Schedules and tariff keys

| Utility                         | Filed schedule                                                                                                                                       | RateAcuity schedule                                          | Tariff key                        | Heating and non-heating rates in the filed tariff                                                                                                                |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ | --------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| PSE&G (`pseg`)                  | RSG, [Tariff No. 17 Gas](https://nj.pseg.com/aboutpseg/regulatorypage/gastariffs/priorgastariffsbpunjno17), Sheets 65–69                             | `RGS-RESIDENTIAL SERVICE-Basic Gas Supply Service--`         | `pseg_residential`                | No. One schedule and one rate.                                                                                                                                   |
| New Jersey Natural Gas (`njng`) | RS, [BPU No. 12 Gas](https://www.njng.com/regulatory/Tariff-1-1-26-monthly-BGSS.pdf), Sheet 51                                                       | `RS-RESIDENTIAL-BGSS, Heating--` and `…Non-Heating--`        | `njng_heating`, `njng_nonheating` | Yes. They differ only by the Conservation Incentive Program rate.                                                                                                |
| South Jersey Gas (`sjg`)        | RSG, [Tariff No. 14 Gas](https://southjerseygas.com/SJG/media/pdf/pdf-regulatory/SJG-Tariff-No-14.pdf), Sheet 6                                      | `RSG-RESIDENTIAL-Firm Sales, Heating--` and `…Non-Heating--` | `sjg_heating`, `sjg_nonheating`   | Yes, by the same program rate. From Oct 1, 2026 RateAcuity has one rate for both, which follows SJG's petition to merge them; both keys then bill the same rate. |
| Elizabethtown (`etg`)           | RDS, [Tariff No. 19 Gas](https://www.elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf), Sheet 35 | `RDS-RESIDENTIAL DELIVERY SERVICE-BGSS--`, under both keys   | `etg_heating`, `etg_nonheating`   | Until Nov 30, 2025, by the same program rate. RateAcuity has only the non-heating rate; `rate_corrections.yaml` sets the heating one.                            |

A building with no gas utility gets `null_gas_tariff`, the zero-rate file the other states use.

**Mapping.** NJNG, SJG and Elizabethtown buildings take the heating key when `heats_with_natgas` is true and the non-heating key otherwise. PSE&G buildings take its one key. In the heat-pump upgrades `heats_with_natgas` is false for every building, so a converted NJNG, SJG or Elizabethtown home's remaining gas use is billed at the non-heating rate, as in the other states. A home with no gas use left in an upgrade gets `null_gas_tariff` in that upgrade (see [Tariff maps](#tariff-maps)). Every NJ building in the `_sb` release (14,802, upgrades 00, 01 and 02) maps to a key that has a tariff.

**Not fetched.**

- Third-party-supply versions of each schedule. Baseline runs bill default supply.
- PSE&G's Off-Peak Use variant of RSG, for homes with gas central air conditioning. ResStock has no gas-fired cooling in NJ.
- Residential distributed generation (NJNG DGR, SJG EGS) and every non-residential schedule.

## Tariff maps

The rules that apply to every state are in [gas_tariff_maps.md](../../../methods/data_prep/tariffs/gas_tariff_maps.md). To write the maps, from `rate_design/hp_rates/`:

```bash
just s nj create-gas-tariff-maps-all    # pseg_u00.csv, pseg_u01.csv, pseg_u02.csv
```

- **Which buildings.** Gas maps are written per electric utility. Only PSE&G is modeled as an electric utility, so there is one set of maps: the 8,101 buildings whose electric utility is `pseg`. Their gas comes from all four gas utilities.
- **Which upgrades.** 00, 01 and 02, the `upgrade_ids` for NJ in `data/resstock/state_configs.yaml`.

| Tariff key         | Upgrade 00 | Upgrades 01 and 02 |
| ------------------ | ---------- | ------------------ |
| `pseg_residential` | 5,969      | 5,827              |
| `etg_heating`      | 849        | 0                  |
| `etg_nonheating`   | 60         | 892                |
| `sjg_heating`      | 244        | 0                  |
| `sjg_nonheating`   | 17         | 258                |
| `njng_heating`     | 5          | 0                  |
| `njng_nonheating`  | 0          | 5                  |
| `null_gas_tariff`  | 957        | 1,119              |
| **Total**          | 8,101      | 8,101              |

- **Upgrades 01 and 02 are the same.** No building heats with gas after either heat pump package, and the same homes keep or drop their other gas uses.
- **Homes that stop using gas.** 162 buildings use gas in upgrade 00 and none in upgrades 01 and 02: 142 on PSE&G, 17 on Elizabethtown, 3 on South Jersey Gas. They get `null_gas_tariff` in the upgrade maps, so they pay no gas customer charge after the upgrade (PSE&G $9.38, South Jersey Gas $9.85, Elizabethtown $10.79 a month, before tax). Across all NJ electric utilities the count is 348.
- **Checks on the three maps.** Each holds exactly the 8,101 `pseg` electric buildings, once each. Every key has a tariff JSON. No building with gas use is on `null_gas_tariff` and no building without gas use is on a gas tariff. Every key belongs to the building's assigned gas utility. Heating keys go only to buildings with `heats_with_natgas` true.

## Multifamily buildings

ResStock simulates dwelling units, and does not say how a unit's building is metered. A real apartment building can be one gas account on a general-service class. The platform cannot build that account from ResStock, so it bills every unit with gas on its utility's individually metered residential schedule, with its own monthly customer charge. CT is treated the same way.

Who this misrepresents, by utility (upgrade 00):

| Utility       | Real buildings that are on another class                                                                | Tariff                                             | Units in 5+ unit buildings with shared gas heat |
| ------------- | ------------------------------------------------------------------------------------------------------- | -------------------------------------------------- | ----------------------------------------------- |
| PSE&G         | A 5+ unit building whose central boiler has its own meter is on GSG, or LVG above 3,000 therms a month. | RSG Special Provision (a), Sheet 68; GSG, Sheet 72 | 705 of 7,344                                    |
| NJNG          | RS is only for individually metered apartments. A building account is general service (GSS or GSL).     | Sheets 22 and 51                                   | 81 of 2,229                                     |
| SJG           | Three or more units on one meter is a Commercial customer, on GSG.                                      | Sheets 124 and 127                                 | 75 of 1,643                                     |
| Elizabethtown | An apartment without its own meter is not on RDS. The building account is general service (SGS or GDS). | Sheet 35                                           | 105 of 1,316                                    |

Why the residential schedule:

- A building-level tariff prices one account for the whole building. Applied to one unit's load it would charge each apartment a building's customer charge (PSE&G GSG: $26.99 a month, against $9.38 on RSG).
- The residential schedule is what the household would pay if metered on its own, which is the comparison a heat-pump rate design needs.
- It keeps NJ consistent with the other states.

## Sales and Use Tax

The platform leaves out taxes passed through on the bill ([charge_decisions.md, Taxes](../../../methods/data_prep/tariffs/charge_decisions.md#taxes)), so the gas tariffs are before the 6.625% tax, like the PSE&G electric tariffs. What RateAcuity carries differs by utility, and for SJG by row:

| Utility       | Rows on RateAcuity          | Includes tax? | Evidence                                                                                                                |
| ------------- | --------------------------- | ------------- | ----------------------------------------------------------------------------------------------------------------------- |
| PSE&G         | All                         | No            | Sheet 65 prints each charge before and including tax; RateAcuity has the first ($9.38 service charge, $10.00 with tax). |
| NJNG          | All                         | Yes           | Sheet 51: "These rates are inclusive of all applicable taxes and riders".                                               |
| SJG           | Delivery, customer charge   | Yes           | Appendix A: customer charge 9.85 + 0.652563 tax = 10.502563, which is RateAcuity's figure.                              |
| SJG           | Supply (`basic gas supply`) | No            | Appendix A, Dec 1, 2025: 0.459794 before tax, which is RateAcuity's figure.                                             |
| Elizabethtown | All                         | Yes           | Sheet 35: "The charges set forth in this Service Classification include sales and use tax".                             |

The fetch divides the tax out of the rows that include it (`UTILITY_EMBEDDED_SALES_TAX_RATES` and `UTILITY_PRE_TAX_RATE_NAMES` in the fetch script). Check this table again when fetching a new window.

## PSE&G Balancing Charge

RSG has a Balancing Charge per "Balancing Use Therm" ($0.094491 before tax in 2025). Sheet 67 defines it:

> During each of the billing months of October through May, if the average daily usage of gas in any month exceeds the average daily usage during the preceding billing months of June through September, the therms used in such month in excess of the product of the average daily usage in the preceding months of June through September times the number of days in the billing month shall be the Balancing Use Therms and subject to the Balancing Charge.

The threshold is different for every customer, so a URDB tariff cannot hold it, and an unadjusted fetch leaves the charge out for everyone.

**Decision: one tariff, `pseg_residential`, and the charge billed per building as the tariff defines it.**

- Each building's baseline is its average daily gas use over June–September.
- In each month from October through May, the Balancing Use Therms are that month's use above the baseline times the days in the month.
- The charge is the Balancing Use Therms times that month's rate.

The baseline is the same simulated year's summer, not the preceding one. With one weather year that is a negligible simplification.

How it is built, for any state, is in [gas_tariff_fetch.md](../../../methods/data_prep/tariffs/gas_tariff_fetch.md#customer-baseline-excess-charges):

- `customer_baseline_excess_charges.yaml` names the RateAcuity row that is the charge.
- The fetch writes that row to the tariff JSON as `customer_baseline_excess_charge`, outside the volumetric rate.
- `utils/bills/gas_bills.py` bills it, for both the master bills and the CAIRO run.

A tariff without the entry is billed as before, and no other NJ utility has such a charge: NJNG and SJG bill balancing on every therm, inside the delivery charge.

On ResStock upgrade 00 the charge averages $62.60 a year per PSE&G gas home, of a $911 gas bill: $68.69 for homes that heat with gas and $0.76 for the rest. In upgrade 02 it is $2.29.

## Checks against the filed tariffs

| Utility       | Checked against the filed tariff                                                                                                        | Status                                   |
| ------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| PSE&G         | Every charge in every month, January 2025 to December 2026. The tariff JSON for each of the thirteen windows that end by December 2026. | All match.                               |
| NJNG          | Every charge in every month, January 2025 to December 2026, for heating and non-heating. The tariff JSONs for 2025 and 2026.            | All match.                               |
| SJG           | Every charge in every month, January 2025 to December 2026, for heating and non-heating.                                                | All match, after one correction (below). |
| Elizabethtown | Every charge in every month, January 2025 to December 2026, for heating and non-heating.                                                | All match, after one correction (below). |

Where to check each utility's rates, month by month, and the two corrections are below.

### Where to check PSE&G, month by month

RateAcuity gives the rate in force on the first of each month, and the tariff JSON takes that. A change inside a month shows from the next month; the one case is the Societal Benefits rate of Feb 15, 2025, billed here from March.

Each row is the edition of Tariff No. 17 in force on the first of those months, its key in the source library, and the PDF page of each sheet. Add `#page=N` to the link to open a page.

| Months       | Edition                                                                                                                                                        | Source library key          | Sheet 65 (RSG rates) | Sheet 54 (supply) | Sheet 52 (COVID-19 charge) |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------- | -------------------- | ----------------- | -------------------------- |
| Jan–Feb 2025 | [Jan 1, 2025](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-gprc-effective-20250101.ashx)                            | `pseg_GasTariffBPUNJ_2025a` | 60                   | 51                | none                       |
| Mar–Apr 2025 | [Mar 1, 2025](https://nj.pseg.com/-/media/pseg/public-site/documents/gas-prior-tariffs/gas-tariff-17-mac-effective-20250301.ashx)                              | `pseg_GasTariffBPUNJ_2025b` | 60                   | 51                | none                       |
| May 2025     | [May 1, 2025](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-iap-bgssrsg-offpeak-effective-20250501.ashx)             | `pseg_GasTariffBPUNJ_2025c` | 60                   | 51                | none                       |
| Jun–Jul 2025 | [Jun 1, 2025](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-covid-gcip-gprc-effective-20250601.ashx)                 | `pseg_GasTariffBPUNJ_2025d` | 61                   | 52                | 50                         |
| Aug–Sep 2025 | [Aug 1, 2025](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-gsmp2ext-effective-20250801.ashx)                        | `pseg_GasTariffBPUNJ_2025e` | 61                   | 52                | 50                         |
| Oct–Nov 2025 | [Oct 1, 2025](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-usf-effective-20251001.ashx)                             | `pseg_GasTariffBPUNJ_2025f` | 61                   | 52                | 50                         |
| Dec 2025     | [Dec 1, 2025](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-bgssrsg--direct-install-effective-20251201.ashx)         | `pseg_GasTariffBPUNJ_2025g` | 61                   | 52                | 50                         |
| Jan–Mar 2026 | [Jan 1, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-mac--gcip-effective-20260101.ashx)                       | `pseg_GasTariffBPUNJ_2026a` | 61                   | 52                | 50                         |
| Apr 2026     | [Apr 1, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-gsmp-ii-extension-effective-20260401.ashx)               | `pseg_GasTariffBPUNJ_2026b` | 61                   | 52                | 50                         |
| May 2026     | [May 1, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-bgssrsg-offpeak-effective-20260501-stc-links-cover.ashx) | `pseg_GasTariffBPUNJ_2026c` | 61                   | 52                | 50                         |
| Jun 2026     | [Jun 1, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-sbc-cip-covid-balancing-effective-20260601.ashx)         | `pseg_GasTariffBPUNJ_2026d` | 61                   | 52                | 50                         |
| Jul–Aug 2026 | [Jun 22, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-eem-effective-20260622.ashx)                            | `pseg_GasTariffBPUNJ_2026e` | 61                   | 52                | 50                         |
| Sep 2026     | [Sep 1, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-gsmp-ii-ext-effective-20260901.ashx)                     | `pseg_GasTariffBPUNJ_2026f` | 61                   | 52                | 50                         |
| Oct–Dec 2026 | [Oct 1, 2026](https://nj.pseg.com/-/media/pseg/public-site/documents/current-gas-tariff/gas-tariff-17-iap-bgss-balancing-cip-usf-effective-20261001.ashx)      | `pseg_GasTariffBPUNJ_2026g` | 61                   | 52                | 50                         |

The riders are on the same pages in every edition: Societal Benefits, Sheet 41, p. 39; Margin Adjustment, Sheet 43, p. 41; Green Programs, Sheet 44, p. 42; Conservation Incentive Program, Sheet 48, p. 44; Tax Adjustment Credit, Sheet 51, p. 49. The Balancing Use Therms definition, Sheet 67, is two pages after Sheet 65.

### Where to check NJNG, month by month

Every RS charge is on one page per rate: Sheet 252 for heating and Sheet 253 for non-heating ("Summary of Residential Rate Components"). Each sheet gives the customer charge, the delivery charge (DEL) and the supply charge (BGS), with tax. NJNG posts the whole tariff every month as `https://www.njng.com/regulatory/Tariff-M-D-YY-monthly-BGSS.pdf`. The editions below are the ones in which a residential sheet changed.

| Months       | Edition                                                                                                                                                       | Source library key                 | Sheet 252 / 253 (PDF pages) |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------- | --------------------------- |
| Jan–Apr 2025 | No edition online. [Price table, Nov 2024–Oct 2025](https://web.archive.org/web/20251016220237/https://www.njng.com/regulatory/pdf/PriceTableResidential.pdf) | `njng_ResidentialPricesTherm_2025` | –                           |
| May–Sep 2025 | [May 1, 2025](https://web.archive.org/web/20250622174841/https://www.njng.com/regulatory/Tariff-5-1-25-monthly-BGSS.pdf) (Wayback)                            | `njng_TariffGasService_2025a`      | 125 / 126                   |
| Oct–Nov 2025 | [Oct 1, 2025](https://www.njng.com/regulatory/Tariff-10-1-25-monthly-BGSS.pdf)                                                                                | `njng_TariffGasService_2025b`      | 125 / 126                   |
| Dec 2025     | [Dec 1, 2025](https://www.njng.com/regulatory/Tariff-12-1-25-monthly-BGSS.pdf)                                                                                | `njng_TariffGasService_2025c`      | 125 / 126                   |
| Jan–Mar 2026 | [Jan 1, 2026](https://www.njng.com/regulatory/Tariff-1-1-26-monthly-BGSS.pdf)                                                                                 | `njng_TariffGasService_2026a`      | 125 / 126                   |
| Apr–Sep 2026 | [Apr 1, 2026](https://www.njng.com/regulatory/Tariff-4-1-26-monthly-BGSS.pdf)                                                                                 | `njng_TariffGasService_2026b`      | 126 / 127                   |
| Oct–Dec 2026 | [Oct 1, 2026](https://www.njng.com/regulatory/Tariff-10-1-26-monthly-BGSS.pdf)                                                                                | `njng_TariffGasService_2026c`      | 126 / 127                   |

- **January–April 2025** rests on NJNG's own price table, which lists the with-tax charges month by month and matches RateAcuity. The sheets in force then (Second Revised, after the Jan 1, 2025 energy-efficiency change) are not online.
- **The Oct 1, 2026 edition misprints the supply charge** as "04017". The Nov 1, 2026 edition, the price table and RateAcuity give 0.4017.

### SJG

SJG files a "Schedule of Rate Components" (Appendix A) with each rate change; it gives every RSG charge before tax, the tax, and with tax, on one page each for non-heating and heating. Those pages, not the tariff book, are the check.

| Months            | Appendix A effective                                                                                                                                                  | Source library key                    | PDF pages, non-heat / heat |
| ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- | -------------------------- |
| Jan–Apr 2025      | Tariff No. 14 as of Mar 25, 2025 ([Wayback](https://web.archive.org/web/20250325124556/https://southjerseygas.com/SJG/media/pdf/pdf-regulatory/SJG-Tariff-No-14.pdf)) | `sjg_TariffGasService_2025`           | 164 / 165                  |
| May–Sep 2025      | [May 1, 2025](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1382339)                                                                          | `sjg_DocketGR24060370Compliance_2025` | 30 / 31                    |
| Oct–Nov 2025      | [Oct 1, 2025](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1398819)                                                                          | `sjg_DocketEX00020091Compliance_2025` | 17 / 18                    |
| Dec 2025–Jan 2026 | [Dec 1, 2025](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1405027)                                                                          | `sjg_DocketGR25040221Compliance_2025` | 20 / 21                    |
| Feb–Apr 2026      | [Feb 1, 2026](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1407818)                                                                          | `sjg_DocketGR25050316Notice_2026`     | 13 / 14                    |
| May–Sep 2026      | [May 1, 2026](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1422418)                                                                          | `sjg_DocketGR25070456Compliance_2026` | 21 / 22                    |
| Oct–Dec 2026      | [Oct 1, 2026](https://publicaccess.bpu.state.nj.us/DocumentHandler.ashx?document_id=1441407), Tariff No. 15                                                           | `sjg_DocketGR26040173Compliance_2026` | 30 / 31                    |

- **December 2025** is 1.1¢ above the BPU order's appendix because the compliance filing raised the IIP rate to 0.034335; RateAcuity follows the filing.
- **October–December 2026 is corrected** in `rate_corrections.yaml`. The base rate case (GR25110627) split delivery into a Distribution Charge (0.993712 before tax) and a Consolidated Adjustment Charge (0.314696). RateAcuity's delivery row is the Distribution Charge alone, for every SJG class, and it has no row for the other. The correction sets delivery to 1.308408 for both keys, and the fetch stops on any month after December 2026 (`rateacuity_correct_after: false`) until someone checks the filing for it.

### Elizabethtown

Every edition of Tariff No. 19 has a Rate Summaries sheet (Sheet 133) that lists each RDS charge with tax, in an "RDS Non-HTG" and an "RDS Heating" column. That page is the check; the rider sheets agree with it in every edition. The editions to December 2026 are Wayback captures of ETG's tariff PDF; the last is ETG's current one.

| Months            | Tariff No. 19, revised (Sheet 133 revision)                                                                                                                                                                   | Source library key           | PDF page of Sheet 133 |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------- | --------------------- |
| Jan–Apr 2025      | [Apr 1, 2025](https://web.archive.org/web/20250408104426/https://www.elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf) (1st)                              | `etg_TariffGasService_2025`  | 135                   |
| May–Sep 2025      | [May 1, 2025](https://web.archive.org/web/20250516014713/https://www.elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf?ver=20250502) (4th)                 | `etg_TariffGasService_2025a` | 135                   |
| Oct–Nov 2025      | [Oct 1, 2025](https://web.archive.org/web/20251002171334/https://www.elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf?ver=20250929) (5th)                 | `etg_TariffGasService_2025b` | 135                   |
| Dec 2025–Jan 2026 | [Dec 1, 2025](https://web.archive.org/web/20251217023525/https://elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf?ver=20251201) (7th)                     | `etg_TariffGasService_2025c` | 135                   |
| Feb–Apr 2026      | [Apr 1, 2026](https://web.archive.org/web/20260411204403/https://elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf?ver=20260402) (8th, eff. Feb 1, 2026)   | `etg_TariffGasService_2026`  | 136                   |
| May 2026          | [May 1, 2026](https://web.archive.org/web/20260510054333/https://www.elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf?ver=20260501) (10th)                | `etg_TariffGasService_2026a` | 136                   |
| Jun–Sep 2026      | [Aug 1, 2026](https://web.archive.org/web/20260816093429/https://elizabethtowngas.com/ElizabethtownGas/media/PDF/Regulatory%20Info/Elizabethtown-Gas-TARIFF-NO-19.pdf?ver=20260730) (11th, eff. May 28, 2026) | `etg_TariffGasService_2026b` | 136                   |
| Oct–Dec 2026      | [Dec 1, 2026](https://pub.switch.box/etg_TariffGasService_2026c) (12th, eff. Oct 1, 2026)                                                                                                                     | `etg_TariffGasService_2026c` | 136                   |

- **Heating, October 2024–November 2025, is corrected** in `rate_corrections.yaml`. Until November 30, 2025 the Conservation Incentive Program rate was $0.1605 for non-heating and $0.0977 for heating customers, with tax (BPU order of Apr 23, 2025, `njbpu_DocketGR24060371Decision_2025`). RateAcuity's one RDS schedule has only the non-heating rate. The correction sets `etg_heating`'s rate to $0.0916, the before-tax figure in ETG's CIP filing (`etg_DocketGR24060371Conservation_2024`, Schedule TK-1). From December 1, 2025 one rate applies to all RDS customers (`njbpu_DocketGR25050315Order_2025`) and RateAcuity has it, so the entry has `rateacuity_correct_after: true` and later months fetch normally.

## Open items

- **Gas maps for the other electric utilities.** JCP&L, Atlantic City Electric, Rockland Electric, the municipals and the co-op have no gas maps, because they are not modeled as electric utilities. Their buildings' gas keys are written when their electric utility is added.
- **Gas bills in a CAIRO run.** Use the master bills. A run's own gas bills are wrong in every state until two issues are fixed: RDP-320 (therms are billed at $/kWh rates, so energy charges are about 29 times too low) and RDP-321 (gas months start two days late, about $1 a year per home).
