# New York: taxes left out of the electric and gas tariffs, and how to add them back

Every New York tariff, monthly-rate file, revenue requirement and bill in the platform is before tax ([charge_decisions.md, Taxes](../../../methods/data_prep/tariffs/charge_decisions.md#taxes)). This file records which taxes a New York residential customer pays on top, the percentage to use for each utility, and where each number comes from. The formulas that turn a before-tax value into a with-tax value are in [with_tax_values.md](../../../methods/data_prep/tariffs/with_tax_values.md).

Nothing here is applied by any code yet. Issue #656 adds the with-tax values.

## The taxes

A residential bill in New York carries two layers of tax.

**1. Revenue taxes, billed as a percentage increase in the rates.** The utility owes them on what it bills, and each tariff lets it raise its rates to recover them. Each utility files the percentages on a statement.

| Tax                                      | Law                                        | Rate on residential revenue                                                  | Billed as (rate ÷ (1 − rate))                                       |
| ---------------------------------------- | ------------------------------------------ | ---------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| State gross income tax                   | Tax Law §186-a                             | 2% of delivery; none on commodity                                            | 2.0408% of delivery                                                 |
| Municipal gross receipts tax             | General City Law §20-b, Village Law §5-530 | 1% of delivery and commodity, only in cities and villages that levy it       | 3.0928% delivery (with the state 2%), 1.0101% commodity             |
| The same, in Buffalo, Rochester, Yonkers | General City Law §20-b                     | 3%                                                                           | 5.2632% delivery, 3.0928% commodity                                 |
| The same, in New York City               | NYC utility tax                            | 2.35%                                                                        | 4.7940% delivery, 2.4066% commodity (ConEd, with the MTA surcharge) |
| MTA business tax surcharge               | Tax Law §§186-c, 209-b                     | A small share of all revenue in the 12 MTA counties; changes during the year | 0.08% to 0.23%                                                      |

A town never levies the municipal tax, so a customer outside a city or village pays the state 2.0408% on delivery and nothing on commodity (plus the MTA surcharge in MTA counties).

PSEG Long Island is a public authority and pays these as payments in lieu of taxes (PILOTs). It bills them the same way, as a percentage "Revenue Tax Charge" (LIPA Tariff, Leaf 170).

**2. Local sales tax on residential energy.** The state's 4% sales tax and the ⅜% MCTD tax do not apply to residential energy (Tax Law §1105-A). A county, a city or a city school district may still tax it. The tax is charged on the whole bill, revenue taxes included: ConEd's sample bill takes 4.5% of "Total kWh Charges, Total Fuel Adjustments, Total GRT". The rates are in the Tax Department's Publication 718-R.

Sales tax is not the utility's revenue. It is in no revenue requirement and no rate case.

## Which percentage to use: the weighted average

The platform does not model which city, village or town a building is in. The decision (Alex Lee, December 2026) is to use, for each utility, the average of its municipalities' percentages weighted by residential electricity use, municipal tax included. The with-tax figure includes the local sales tax, and a run year uses one statement per utility.

### Revenue taxes

| Utility          | Delivery | Commodity | Statement the rates come from                                                              |
| ---------------- | -------- | --------- | ------------------------------------------------------------------------------------------ |
| Central Hudson   | 2.258%   | 0.208%    | The company's own weighted figure (see below)                                              |
| ConEd            | 4.564%   | 2.187%    | PSC 10, GRT Statement No. 30, effective April 1, 2025                                      |
| National Grid    | 2.488%   | 0.429%    | PSC 220, RTS Statement No. 5, effective March 10, 2015                                     |
| NYSEG            | 2.244%   | 0.195%    | PSC 120, TSP Statement No. 56 (February 1, 2026); MTA counties from No. 57 (April 1, 2026) |
| O&R              | 2.586%   | 0.527%    | PSC 3, RTS Statement No. 30, effective April 1, 2025                                       |
| PSEG Long Island | 2.765%   | 0.352%    | LIPA Statement of Revenue Tax Charge (the "Effective Aggregate" column)                    |
| RG&E             | 2.708%   | 0.640%    | PSC 19, TSP Statement No. 3, effective February 1, 2022                                    |

"Commodity" is the supply bill of a customer who buys supply from the utility. A customer of an energy services company pays a different set of percentages in some municipalities; the platform bills default supply.

The groups behind each average, with the share of residential kWh in each:

| Utility          | Group                                                                                  | kWh share | Delivery | Commodity |
| ---------------- | -------------------------------------------------------------------------------------- | --------- | -------- | --------- |
| ConEd            | New York City                                                                          | 84.20%    | 4.7940%  | 2.4066%   |
| ConEd            | Yonkers                                                                                | 2.59%     | 5.5127%  | 3.0928%   |
| ConEd            | Mount Vernon, New Rochelle, Peekskill, Rye, White Plains, all villages                 | 7.98%     | 3.3322%  | 1.0101%   |
| ConEd            | Towns                                                                                  | 5.24%     | 2.2753%  | 0%        |
| National Grid    | Buffalo                                                                                | 5.11%     | 5.2632%  | 3.0928%   |
| National Grid    | 29 other cities and 113 villages on the statement                                      | 26.82%    | 3.0928%  | 1.0101%   |
| National Grid    | All other municipalities                                                               | 68.07%    | 2.0408%  | 0%        |
| NYSEG            | 11 cities and 71 villages on the statement, outside MTA counties                       | 16.83%    | 3.0928%  | 1.0101%   |
| NYSEG            | Walden and Brewster (MTA counties)                                                     | 0.44%     | 3.2406%  | 1.1550%   |
| NYSEG            | Other areas in Westchester, Putnam, Dutchess and Orange                                | 14.18%    | 2.1871%  | 0.1434%   |
| NYSEG            | All other areas                                                                        | 68.56%    | 2.0408%  | 0%        |
| O&R              | Municipalities on the statement (2 cities and 34 villages in all), Orange and Rockland | 36.40%    | 3.2580%  | 1.1720%   |
| O&R              | The same, Sullivan County                                                              | 0.45%     | 3.0928%  | 1.0101%   |
| O&R              | All other, Orange and Rockland                                                         | 59.66%    | 2.2043%  | 0.1603%   |
| O&R              | All other, Sullivan County                                                             | 3.49%     | 2.0408%  | 0%        |
| PSEG Long Island | Cities and incorporated villages                                                       | 22.10%    | 3.5921%  | 1.1404%   |
| PSEG Long Island | Unincorporated areas and nine exempt villages                                          | 77.90%    | 2.5299%  | 0.1277%   |
| RG&E             | Rochester                                                                              | 18.87%    | 5.2632%  | 3.0928%   |
| RG&E             | Canandaigua and 13 villages on the statement                                           | 5.57%     | 3.0928%  | 1.0101%   |
| RG&E             | All other villages and towns                                                           | 75.56%    | 2.0408%  | 0%        |

O&R's statement gives divisors, not percentages: 0.9984 for the MTA surcharge in Orange and Rockland, then 0.97 (residential delivery) and 0.99 (commodity) in the listed municipalities, 0.98 and 1.00 elsewhere. The table converts them, for example 1 ÷ (0.97 × 0.9984) − 1 = 3.2580%.

### Local sales tax

| Utility          | Weighted local sales tax | Share of kWh in a taxing area | Where the tax is                                                                                        |
| ---------------- | ------------------------ | ----------------------------- | ------------------------------------------------------------------------------------------------------- |
| Central Hudson   | 0.27%                    | 6%                            | Poughkeepsie 3%, Newburgh 6%                                                                            |
| ConEd            | 4.51%                    | 100%                          | New York City and Yonkers 4.5%; Westchester 4%, its other cities 6% or 7%                               |
| National Grid    | 1.66%                    | 39%                           | Erie 4.75%; Schenectady, Niagara, St. Lawrence, Cortland, Orleans 4%; city school districts 3% to 7.75% |
| NYSEG            | 1.37%                    | 33%                           | Erie 4.75%; Tompkins, Westchester, Niagara, Cortland 4%; Tioga 3%                                       |
| O&R              | 0.15%                    | 5%                            | Middletown and Port Jervis 3%                                                                           |
| PSEG Long Island | 1.50%                    | 60%                           | Suffolk 2.5%; Glen Cove and Long Beach 3%                                                               |
| RG&E             | 0.12%                    | 3%                            | Allegany 4.5%                                                                                           |

Rates are Publication 718-R effective June 1, 2026, Part 1 (gas, propane, electricity and steam).

### How the weights were made

1. **Use by municipality.** NYSERDA's Utility Energy Registry, "Monthly Community Energy Use: Beginning 2021" (data.ny.gov dataset `4txm-py4p`): `data_class = 'electricity'`, `data_field` starting `1_nat_con` (residential consumption, MWh), summed over the year for each utility, community, community type (City, Town or Village) and county. A town's figure leaves out its villages, so nothing is counted twice: the registry's total is 95% to 100% of each utility's EIA-861 residential sales.
2. **Year.** 2025 for every utility except National Grid, which uses 2024 because its 2025 rows hold about half a year's use (6.4 TWh against 12.1 TWh in EIA-861).
3. **Classes.** Each city and village is matched by name and type to the list on the utility's statement. What is not listed, and every town, takes the "all other" percentages.
4. **Average.** Each group's percentage times its share of kWh, summed.
5. **ConEd.** The registry has ConEd's Westchester communities only. New York City is ConEd's EIA-861 residential sales for 2025 (14,093,063 MWh) less the Westchester total.
6. **Sales tax.** The same use data by county and city. A city school district's rate is given to the city of the same name.

Checks:

- **Central Hudson files the same kind of average.** Its Joint Proposal in Cases 24-E-0461 and 24-G-0462 (Appendix Q, residential typical bills, p. 190) prints "Weighted Rev Tax – Commodity 0.208%, Delivery 2.258%". Those two numbers imply the same share of revenue in taxing municipalities, 20.6%. The registry puts 18.9% of Central Hudson's residential kWh, and 25.3% of its accounts, in cities and villages. The method here, with every city and village taken as taxing, gives 2.240% and 0.191%, within 0.02 points of the filed figures. Central Hudson's filed figures are used because its statement was not read (see Gaps).
- **Name matching.** Of the 277 listed municipalities, five are not in the registry: Kiryas Joel and South Nyack (O&R), Massena and Victory Mills (National Grid), Penn Yan (NYSEG). Massena and Penn Yan have municipal electric systems, and South Nyack dissolved in 2022. Cities and villages in the registry that are on no list hold under 3% of each utility's kWh.
- **kWh or accounts.** Tax follows revenue, and revenue per customer is higher than kWh alone suggests where use per home is low. Weighting by number of accounts instead gives a bound on the other side: ConEd 4.669% and 2.287%, National Grid 2.598% and 0.535%, NYSEG 2.288% and 0.237%, O&R 2.579% and 0.520%, PSEG Long Island 2.760% and 0.347%, RG&E 2.870% and 0.796%. The largest gap is 0.16 points (RG&E delivery), about $2 a year on a $1,300 delivery bill.

The script and inputs that made these numbers are not in the repo yet. Putting the statement lists and the weighting script under version control is the first step of the implementation.

## Adding the taxes back

For a utility with delivery percentage $g_D$, commodity percentage $g_S$ and local sales tax $s$ from the tables above:

$$\text{bill with tax} = \left[ D \times (1 + g_D) + S \times (1 + g_S) \right] \times (1 + s)$$

where $D$ is the before-tax delivery bill and $S$ the before-tax supply bill, both after any low-income discount. ConEd, for example: $(D \times 1.04564 + S \times 1.02187) \times 1.0451$.

- **A rate** is multiplied by $1 + g_D$ if it is a delivery charge and $1 + g_S$ if it is a supply charge. Multiply again by $1 + s$ for the rate a customer pays after sales tax.
- **A delivery revenue requirement** is multiplied by $1 + g_D$, a supply revenue requirement by $1 + g_S$. A with-tax revenue requirement is also multiplied by $1 + s$, so that with-tax bills add up to it ([with_tax_values.md, Decisions](../../../methods/data_prep/tariffs/with_tax_values.md#decisions)).
- **The Arcadia lines.** ConEd's six GRT lines and PSEG Long Island's two "Rate for Cities and Incorporated Villages" lines are `exclude_tax` in the charge decisions. They are one municipality's percentages, not the average, and are not what to add back. Arcadia has no line for the other five utilities, for ConEd's towns or for unincorporated Long Island.
- **PSEG Long Island's other percentages.** The Shoreham Property Tax Settlement Factor (2.3534% in Suffolk County) and the New York State Assessment (0.212%) are not taxes and are in neither the before-tax nor the with-tax bill ([charge_decisions.md](../../../methods/data_prep/tariffs/charge_decisions.md#taxes)). The tariff applies the Revenue Tax Charge after the Shoreham factor (Leaf 170), so the with-tax bill here is slightly below a real Suffolk County bill.

## Revenue requirements

The delivery revenue requirements in `ny/config/rev_requirement/delivery_rev_requirements_from_rate_cases.yaml` are before revenue tax. This table is the source record for that file. What was checked for each:

| Utility          | Value            | Status                                                                                                                                                                                                                                                                                                                                      |
| ---------------- | ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Central Hudson   | $394,388,063     | Read at source: S.C. No. 1 revenue, Rate Year 1 (12 months ending June 2026), Joint Proposal, Cases 24-E-0461 and 24-G-0462 (p. 213 of the file). Includes the Merchant Function Charge, which the supply top-up also counts.                                                                                                               |
| O&R              | $248,359,000     | Read at source: residential SC 1/19, "Revenue Targets for Rate Year Ending December 31, 2025" ($248,359 thousand), Order in Cases 24-E-0060 and 24-G-0061, Appendix 20, Schedule 1 (p. 390 of the file).                                                                                                                                    |
| NYSEG            | $834,673,681     | Matches the company column of Staff Exhibit SERP-2, Cases 25-E-0375 et al. (SC1 + SC8 + SC12, "Current Delivery Revenues Prior to Increase").                                                                                                                                                                                               |
| RG&E             | $324,582,979     | Read at source: SC1 $318,369,549 plus SC4 $6,213,430, "Delivery Revenue Prior to Rate Increase", RG&E Exhibit RARD-2CU-Supp, Schedule 2, Cases 25-E-0375 et al.; Staff's SERP-3 shows the same.                                                                                                                                             |
| National Grid    | $1,314,441,124   | Read at source: SC-1 $1,302,289,469 plus SC-1C $12,151,655, the Rate Year 1 annual target delivery revenues for the revenue decoupling mechanism (Joint Proposal, Appendix 2, Schedule 9, p. 1). The schedule defines them as revenue from the customer charge and the per-kWh, per-kW and per-kVA charges, so no tax surcharge is in them. |
| ConEd            | $3,116,197,000   | Read at source: SC 1 Allowed Pure Base Revenue for 2025, $3,116,197 thousand (PSC No. 10 Electricity, Leaf 351, in the January 31, 2025 filing). The tariff defines Pure Base Revenue as revenue from the delivery and customer charges "before application of the Increase in Rates and Charges", which is the tax surcharge (Leaf 17).    |
| PSEG Long Island | $1,116,520,087.6 | An estimate that leaves out the tax share.                                                                                                                                                                                                                                                                                                  |

A rate case's own revenue-tax line cannot stand in for the percentages above. It is an average over every class (O&R 1.75%; RG&E about 1.8%), and non-residential delivery carries no state tax, so it falls below the 2.04% every residential customer pays.

## Gas

The nine gas utilities' tariffs are before tax: the RateAcuity reports list the revenue tax as percentage rows of its own, and the fetch does not apply percentage rows for New York. The rows are in the committed CSVs under `ny/config/tariffs/gas/`:

| Utility        | Tax rows in the CSV                                                                  |
| -------------- | ------------------------------------------------------------------------------------ |
| Central Hudson | Delivery 2.077%, 2.228%, 3.130%, 3.283%; commodity 0.035%, 0.179%, 1.046%, 1.193%    |
| ConEd          | Delivery 4.2899%, 5.0017%, 5.6965%; commodity 1.0101%, 2.4066%, 3.0928%              |
| KEDLI          | Transportation 2.041%, 3.093%, 5.548%; commodity 1.01%, 2.407%; MTA surcharge 0.177% |
| KEDNY          | Revenue tax 2.407%; MTA surcharge 0.215%                                             |
| National Fuel  | 1.01% and 3.093%, by municipality                                                    |
| National Grid  | Delivery 2.04082% and 3.09278% by municipality; commodity 1.0101%                    |
| NYSEG          | Delivery 2.0408% to 3.2615% and commodity 0.1154% to 1.1755%, by municipality        |
| O&R            | Gross receipts tax 3.0 delivery, 1.0 commodity; MTA surcharge multiplier 0.99453     |
| RG&E           | Delivery 2.0408%, 3.0928%, 5.2632%; commodity 0%, 1.0101%, 3.0928%                   |

The table shows the values in the January 2025 column. The weights below use the December 2025 column, the last statement of the run year.

### Weighted gas percentages

The same method as electric: residential therms by community from the registry (2025), matched to each utility's municipality rows.

| Utility                        | Delivery | Commodity | Local sales tax |
| ------------------------------ | -------- | --------- | --------------- |
| Central Hudson                 | 2.611%   | 0.548%    | 0.86%           |
| ConEd                          | 3.370%   | 2.162%    | 4.52%           |
| KEDLI                          | 2.645%   | 0.587%    | 1.24%           |
| KEDNY                          | 4.780%   | 2.639%    | 4.50%           |
| National Fuel                  | 3.058%   | 0.977%    | 4.22%           |
| National Grid (Niagara Mohawk) | 2.553%   | 0.492%    | 1.11%           |
| NYSEG                          | 2.595%   | 0.532%    | 1.20%           |
| O&R                            | 1.967%   | -0.081%   | 0.25%           |
| RG&E                           | 2.966%   | 0.888%    | 0.00%           |

The groups behind them:

| Utility        | Group                                                                 | Therm share | Delivery         | Commodity        |
| -------------- | --------------------------------------------------------------------- | ----------- | ---------------- | ---------------- |
| Central Hudson | Beacon, Newburgh, Poughkeepsie and six villages                       | 27.92%      | 3.297%           | 1.206%           |
| Central Hudson | Kingston and four villages                                            | 10.29%      | 3.135%           | 1.051%           |
| Central Hudson | Other areas of Orange, Dutchess and Putnam                            | 51.42%      | 2.241%           | 0.192%           |
| Central Hudson | All other areas                                                       | 10.37%      | 2.082%           | 0.040%           |
| ConEd          | New York City                                                         | 80.29%      | 3.6202%          | 2.4066%          |
| ConEd          | Yonkers                                                               | 3.82%       | 4.3228%          | 3.0928%          |
| ConEd          | Other Westchester cities and villages                                 | 11.06%      | 2.1906%          | 1.0101%          |
| ConEd          | Westchester towns                                                     | 4.82%       | 1.1569%          | 0%               |
| KEDLI          | Cities and villages in Nassau and Suffolk, except six exempt villages | 31.25%      | 3.275%           | 1.192%           |
| KEDLI          | Unincorporated areas and the six villages                             | 65.05%      | 2.223%           | 0.182%           |
| KEDLI          | Fifth Ward of Queens (the Rockaways)                                  | 3.70%       | 4.730%           | 2.589%           |
| KEDNY          | New York City                                                         | 100%        | 4.780%           | 2.639%           |
| National Fuel  | Buffalo                                                               | 24.01%      | 5.2632%          | 3.0928%          |
| National Fuel  | 49 listed cities and villages                                         | 23.15%      | 3.0928%          | 1.0101%          |
| National Fuel  | All other                                                             | 52.83%      | 2.0408%          | 0%               |
| National Grid  | 67 listed cities and villages                                         | 48.73%      | 3.0928%          | 1.0101%          |
| National Grid  | All other                                                             | 51.27%      | 2.0408%          | 0%               |
| NYSEG          | 59 listed cities and villages                                         | 50.96%      | 3.0928%          | 1.0101%          |
| NYSEG          | Brewster; Goshen and Walden                                           | 1.42%       | 3.1882%; 3.2168% | 1.1035%; 1.1316% |
| NYSEG          | Other areas of Putnam; of Orange                                      | 1.20%       | 2.1352%; 2.1635% | 0.0926%; 0.1202% |
| NYSEG          | All other                                                             | 46.42%      | 2.0408%          | 0%               |
| O&R            | 30 listed cities and villages                                         | 41.41%      | 2.580%           | 0.508%           |
| O&R            | All other                                                             | 58.59%      | 1.533%           | -0.498%          |
| RG&E           | Rochester                                                             | 26.35%      | 5.2632%          | 3.0928%          |
| RG&E           | 19 listed villages                                                    | 7.26%       | 3.0928%          | 1.0101%          |
| RG&E           | All other                                                             | 66.39%      | 2.0408%          | 0%               |

What differs from electric, and what each figure rests on:

- **National Grid's three companies.** The registry reports them under one name. They are split by county: Kings, Queens and Richmond are KEDNY, Nassau and Suffolk are KEDLI, the rest is Niagara Mohawk.
- **ConEd's New York City share.** The registry has ConEd's Westchester communities only (194.9 million therms in 2025). ConEd's total residential deliveries are from its EIA-176 filing for 2025: 96,041,526 Mcf of sales and transportation, 989 million therms at 1.03 Dth/Mcf. New York City is the difference, 80.3%. The EIA table carries operator numbers, not names; ConEd is taken to be operator 17602810NY (918,882 residential customers), matched by size. ResStock puts New York City at 71.6% of ConEd's residential gas use; with that share the figures are 3.260%, 2.055% and 4.53%.
- **ConEd's percentages** are from ConEd's own table of gas revenue tax percentages, for the period July 2, 2025 to March 31, 2026, not from the CSV: its RateAcuity rows for January to April 2025 are out of line with the columns. ConEd's figures include reconciliations, which is why the towns' 1.1569% is below 2.0408%.
- **KEDNY's delivery percentage.** The CSV has one revenue tax row, 2.407%, which is the commodity rate. The delivery rate is 4.548%, from a bill calculation in KEDNY's rate case ("GRT on Delivery 4.548000%", "GRT on Supply 2.407000%"). Both equal the statute: 1 / (1 - 0.02 - 0.0235) - 1 and 1 / (1 - 0.0235) - 1. The MTA surcharge, 0.232% in December 2025, is added to both. All of KEDNY is in New York City, so nothing is weighted.
- **KEDLI.** The CSV's rows are 3.093% and 1.01% in cities and incorporated villages, 2.041% in six exempt villages, and the Fifth Ward of Queens. Unincorporated areas are taken to pay 2.041% and no commodity tax. The MTA surcharge, 0.182%, is added to all of them. The CSV's Fifth Ward transportation figure is 5.548%; 4.548% is used, the New York City rate that KEDNY bills, on the reading that the CSV has a typing error. The registry puts all of Queens under one "National Grid", so the Fifth Ward's share, 3.70%, is ResStock's share of KEDLI gas use in Queens. Without the Fifth Ward the figures are 2.564%, 0.510% and 1.11%.
- **O&R's MTA surcharge is a credit.** RTS Statement No. 71 (April 1, 2025) divides rates by 1.0050 because the MTA tax expense being trued up is negative. RateAcuity carries it as the multiplier 0.995025. The percentages are 1 / (1.0050 x 0.97) - 1 = 2.580% and so on, and the commodity figure outside the listed municipalities is negative. The electric surcharge runs the other way (a divisor of 0.9984).
- **National Fuel.** The CSV has one row per municipality, 1.01% in 50 cities and villages and 3.093% in Buffalo, with no delivery row. Those are the commodity percentages. National Fuel's rate summary for December 2025 gives both: commodity 3.093%, 1.010% and 0%, and residential transportation 5.263%, 3.093% and 2.041%, for Buffalo, "Municipalities with 1% Tax" and all others. The March 2025 summary has the same figures.
- **Central Hudson** has its municipality rows in the CSV, so gas does not depend on the statement that could not be read for electric.
- **Name matching.** Of the listed municipalities, five are not in the registry: Brownville and Victory Mills (National Grid), Forestville (National Fuel), Kiryas Joel and South Nyack (O&R). Cities and villages in the registry that are on no list hold 2.4% of National Grid's therms, 1.6% of National Fuel's, 3.2% of NYSEG's and 0.8% of RG&E's.
- **The registry against EIA-176.** The registry's 2025 residential therms are within 5% of each company's EIA-176 residential deliveries for Central Hudson, KEDLI, National Fuel, Niagara Mohawk and NYSEG, 7% below for RG&E and 13% below for O&R. For KEDNY the registry has 340 million therms and EIA-176 about 1,250 million; KEDNY is not weighted, so this does not matter here.
- **Accounts.** No accounts-weighted bound is given for gas: the account counts in the gas pull were not checked.
- **Local sales tax** uses the same table as electric (Publication 718-R, Part 1). Part 2 of the publication covers fuel oil, coal and wood.

## Gaps

- **Central Hudson's statement** was not read. cenhud.com hosts none and points to the Department of Public Service's tariff system (ets.dps.ny.gov), which returned "The service is unavailable" in December 2026. The gas CSV suggests its values differ a little from the plain 2.0408% and 3.0928% (2.077% and 3.130%). The filed weighted figures are used instead.
- **National Grid's statement is from 2015.** It is the one on National Grid's rates site in December 2026, and the list of taxing municipalities may have changed. Villages not on it hold 2.3% of residential kWh, so the weighted delivery figure could be off by 0.02 points at most. The likely error is smaller: National Grid's 2025 gas rows list two villages the 2015 electric statement does not, Menands and Ravena, and Menands holds 0.13% of residential kWh (Ravena has no row in the registry).
- **NYSEG's and RG&E's statements** are the ones on the companies' sites in December 2026 (2026 and 2022). NYSEG's 2025 statements are no longer posted.
- **ConEd, January to March 2025.** Statement No. 30 took effect April 1, 2025. Arcadia's lines show the earlier delivery percentages for three of the four groups (4.5485%, 5.2638%, 3.0934%); the towns figure for those months was not found.
- **The MTA surcharge changes during the year.** O&R's divisor went from 0.9992 in February 2025 to 0.9984 in April. The tables use the latest statement read.
- **PSEG Long Island's Rockaways customers** (Fifth Ward of Queens: 5.0613% and 2.5404%, and New York City's 4.5% sales tax) are not in the registry and are left out of its average. The LIPA statement read is the January 1, 2019 one; Arcadia's 2025 lines carry the same 3.5921% and 1.1404%.
- **Sales tax rates are the June 2026 edition.** Chemung County's tax is suspended from June 1, 2026 through February 28, 2027 and is counted as zero. School districts are matched to the city of the same name, which misses district territory outside the city.
- **Gas.** The weights rest on the readings listed under [Weighted gas percentages](#weighted-gas-percentages): KEDLI's unincorporated rate and Fifth Ward share are assumed, and ConEd's New York City share moves the delivery figure by 0.11 points between the two sources.

## Sources

- ConEd, PSC 10 Electricity, Statement of Percentage Increase in Rates and Charges, GRT Statement No. 30: <https://www.coned.com/-/media/files/coned/documents/rates/electric/psc-10/other/increase-rates-charges/grt-202504.pdf>
- O&R, PSC 3 Electricity, RTS Statement No. 30 (April 2025) and No. 29 (February 2025): <https://www.oru.com/-/media/files/oru/documents/rates/new-york/electric/other/increase-rates-charges/rts-202504.pdf>, <https://www.oru.com/-/media/files/oru/documents/rates/new-york/electric/other/increase-rates-charges/rts-202502.pdf>
- National Grid, PSC 220 Electricity, RTS Statement No. 5: <https://www.nationalgridus.com/media/pdfs/billing-payments/electric-rates/upstate-ny/STATERTS5.pdf>
- NYSEG, PSC 120 Electricity, TSP Statements No. 56 and No. 57: <https://www.nyseg.com/documents/d/nyseg/stat-tsp-120_56-pdf>, <https://www.nyseg.com/documents/d/nyseg/stat-tsp-120_57-pdf> (nyseg.com and rge.com do not load from the EC2 dev box; fetch through a laptop browser)
- RG&E, PSC 19 Electricity, TSP Statement No. 3, from the PSC 19 page: <https://www.rge.com/wps/portal/rge/account/understandyourbill/pricing/psc19/>
- LIPA, Statement of Revenue Tax Charge, in the 2018 tariff proposal that renamed it (p. 40): <https://documents.dps.ny.gov/public/Common/ViewDoc.aspx?DocRefId=%7B6F97CA05-B1D2-4B79-8AB6-09C93504AFDB%7D>; LIPA Tariff for Electric Service, Leaf 170: <https://www.lipower.org/wp-content/uploads/2025/07/LIPA-Tariff-July-2025.pdf>
- Central Hudson, Joint Proposal, Cases 24-E-0461 and 24-G-0462, Appendix Q
- New York State Department of Taxation and Finance, Publication 718-R, effective June 1, 2026: <https://www.tax.ny.gov/forms/publications/st/pub718r.htm>
- NYSERDA Utility Energy Registry, Monthly Community Energy Use: <https://data.ny.gov/resource/4txm-py4p.json>
- EIA-861 residential sales and customers: `s3://data.sb/eia/861/electric_utility_stats/`
- Gas: ConEd, gas revenue tax percentages, <https://www.coned.com/-/media/files/coned/documents/rates/gas/allrates.pdf> (pp. 7-8); KEDNY rate case Exhibit 727 (Exhibit RDP-4ATS, Schedule 4, p. 14); O&R, PSC 4 Gas, RTS Statement No. 71 (April 1, 2025), <https://www.oru.com/-/media/files/oru/documents/rates/new-york/gas/increase-rates-charges/rts-202504.pdf>; EIA-176 residential deliveries by company, 2025, from PUDL table `core_eia176__yearly_gas_disposition_by_consumer`.
- Revenue requirements read in December 2026: Niagara Mohawk, Cases 24-E-0322 and 24-G-0323, Joint Proposal of April 25, 2025, Appendix 2, Schedule 9, p. 1 (p. 187 of the file "Appendix 2, Schedule 5 - Appendix 2, Schedule 16"), <https://documents.dps.ny.gov/public/Common/ViewDoc.aspx?DocRefId=%7B40E76D96-0000-C33F-A3FB-C49D9EBFB4F5%7D>; ConEd, Case 25-E-0072, "2025 Filing Letter and Attachments" (January 31, 2025), PSC No. 10 Electricity Leaf 351 (p. 104 of the file), <https://documents.dps.ny.gov/public/Common/ViewDoc.aspx?DocRefId=%7B00EFBD94-0000-CEA9-A6B4-9B7344F9CB39%7D>, and Leaf 17 of the tariff, <https://www.coned.com/-/media/files/coned/documents/rates/electric/historical/psc-10/tariff/sc-202602.pdf>.
- National Fuel, New York Division rate summary, December 2025, p. 2: <https://www.nationalfuel.com/wp-content/uploads/documents/NY-Dec25.pdf>.
