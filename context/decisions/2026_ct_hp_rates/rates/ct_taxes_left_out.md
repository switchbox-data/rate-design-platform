# Connecticut: the gross earnings tax is left out of Eversource's tariffs

Every tariff the platform builds holds before-tax rates ([charge_decisions.md, Taxes](../../../methods/data_prep/tariffs/charge_decisions.md#taxes)). Until December 2026 the Connecticut Eversource (CL&P) tariffs and revenue requirements included the gross earnings tax (GET). This file records how it was taken out, the source for each figure, and how to add it back. Tracked in Linear RDP-319.

## The tax

Eversource's rate exhibit in PURA Docket 26-05-10 (Exhibit CLP-RATES-2, extract [exhibit_clp_rates_2_residential.md](../../../sources/exhibit_clp_rates_2_residential.md)) shows a "GET Adj. (6.8%)" on two residential charges only: the customer charge and the distribution charge. Transmission, the Conservation Adjustment Mechanism, Renewable Energy, the Systems Benefits Charge, the Competitive Transition Assessment, FMCC and generation have no GET adjustment.

The tax is 6.8% of what is billed, so a rate with GET is the rate before GET divided by 0.932:

| Proposed Rate 1 (Exh 2.4 R1, Rate Year) | Proposed | GET adj. | Proposed + GET |
| --------------------------------------- | -------- | -------- | -------------- |
| Customer charge ($/month)               | 11.52    | 0.84     | 12.36          |
| Distribution ($/kWh)                    | 0.11367  | 0.00829  | 0.12196        |

11.52 / 0.932 = 12.36 and 0.11367 / 0.932 = 0.12196. The tariff book prints the Proposed + GET figures.

Current rates carry the tax as well. Exh 2.1 takes GET out of current-rate revenue from the customer charge, distribution, Electric System Improvements and the Revenue Decoupling Mechanism, for Rates 1, 5 and 7, before it allocates the increase. That exhibit uses the company-wide average GET rate for 2025, 7.396292%, which blends the residential rate with the higher rate on other classes. The platform uses the residential 6.8% for current rates, the rate the same exhibit applies to the proposed residential rates.

## What changed

| Input                                                                               | With GET                                                    | Before GET                                         | Basis                                                                                    |
| ----------------------------------------------------------------------------------- | ----------------------------------------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| Current Rate 1 (`ct_eversource_monthly_rates_2025.yaml`)                            | $9.62; $0.05844; ESI $0.01911 and $0.01967                  | $8.96584; $0.05446608; $0.01781052 and $0.01833244 | × 0.932, `UTILITY_EMBEDDED_REVENUE_TAXES` in `fetch_monthly_rates.py`                    |
| Current Rate 5 (`ct_eversource_elecheat_...`)                                       | $23.75; $0.03847                                            | $22.135; $0.03585404                               | Same                                                                                     |
| Current Rate 7 (`ct_eversource_tou_...`)                                            | $9.62; $0.05513                                             | $8.96584; $0.05138116                              | Same                                                                                     |
| Proposed Rate 1 (`ct_eversource_rate1_proposed_monthly_rates_ry1.yaml`, tariff)     | $12.36; $0.12196                                            | $11.52; $0.11367                                   | Printed in Exh 2.4 R1                                                                    |
| Rate 6 (`ct_eversource_rate6_monthly_rates_2025.yaml`, tariff)                      | $30.95; $0.09431; $0.07517                                  | $28.8454; $0.08789692; $0.07005844                 | × 0.932. Exhibit CLP-RATES-6 gives only the with-GET figures                             |
| Rate 6 variants (`ratemc`, `fixed_ratemc`, `_trans`, `_mfc0_trans`)                 | $30.95 or $57.13; distribution $0.04152, $0.05537, $0.00258 | $28.8454 or $53.24516; distribution × 0.932        | × 0.932 on the fixed charge and the distribution component of each block                 |
| Synapse TOU (`ct_eversource_synapse_tou`)                                           | $30.95; distribution by period                              | $28.8454; distribution × 0.932                     | × 0.932 on distribution only; Whited's Table 5 gives billed rates (see below)            |
| Test-year delivery revenue requirement (`ct_eversource_rate_case_test_year.yaml`)   | $714,416,964.74                                             | $665,836,611.14                                    | × 0.932                                                                                  |
| Rate-year delivery revenue requirement (`ct_eversource_rate_case_rate_year_1.yaml`) | $1,427,326,050                                              | $1,330,300,970                                     | Printed: Proposed column of Exh 2.4, R1 $1,139,699.00k + R5 $189,480.13k + R7 $1,121.84k |
| Rate 1, 5 and 7 test-year files                                                     | $614,065,520.87; $99,778,890; $572,553.87                   | $572,309,065.45; $92,993,925.48; $533,620.21       | × 0.932                                                                                  |

The riders and the supply price in each tariff are unchanged. The Electric System Improvements top-up budget falls with its rate; the other top-up budgets do not move.

`ct_eversource_default`, `ct_eversource_elecheat_default` and `ct_eversource_tou_default` were regenerated from the monthly-rate files. The eight custom tariffs are written by hand. `ct_eversource_tariff_summary.yaml` still holds their filed, with-GET components, and `tests/test_ct_eversource_custom_tariffs.py` checks each JSON against it: fixed charge × 0.932, and each rate less 6.8% of its distribution component.

## Judgment calls

- **Rate 6 uses × 0.932, not the exhibit's 1.068.** Exhibit CLP-RATES-6 builds the $30.95 customer charge as the marginal customer cost, $28.98, times 1.068. Rate 1's exhibit divides by 0.932 instead. The tax is 6.8% of the billed amount, so a billed $30.95 leaves $28.85, not $28.98. Using × 0.932 for both rates keeps Rate 6 revenue neutral with proposed Rate 1 before tax, as it is with tax. The same applies to the marginal-cost components ($0.00258 becomes $0.00240, where the exhibit's own before-GET figure is $0.00242).
- **Rate 5's proposed customer charge.** Exh 2.4 shows $30.00 with no GET adjustment and loads all of Rate 5's GET on the distribution charge ($0.08842 to $0.0971). Rate 5's proposed rates are not in the library. Its rate-year revenue requirement uses the printed Proposed column.
- **Current rates at 6.8%, not 7.396%.** The statute taxes earnings from residential transmission and distribution at 6.8% and other earnings at 8.5% (CGS §12-264(c)); the 7.396% average blends the two. See above. Exh 2.1's figure for Rate 1 current distribution revenue without GET is $751,679.37k at the average rate, against $756,519.57k at 6.8%.
- **Synapse TOU.** The rates come from Whited's direct testimony for OCC in Docket 26-05-10 (October 21, 2026), Table 5 on printed page 36. Its distribution column is billed, with-GET rates, on two points in the testimony:
  - The customer charge is "the Company's estimated marginal customer cost, at $30.95" (p. 34, lines 3–5). That is Rate 6's proposed billed charge; Table 4 (p. 23) lists it next to Rate 1's $12.36, which Eversource's exhibit shows as $11.52 / 0.932.
  - The volumetric rates are marginal costs "scaled … up by an equal percentage to arrive at rates sufficient to recover the Rate 1 distribution revenue requirement" (p. 34, lines 9–11), and the rate is meant to be "revenue neutral with Rate 1" (p. 29, line 10). Rate 1's revenue at its billed rates includes GET.

  So only the distribution column is multiplied by 0.932. The transmission column ($0.121434 on-peak, $0.036675 off-peak) is left as given, like the default tariffs' transmission charges. The supply column is not subject to GET and is also unchanged. The delivery file's per-kWh rates equal distribution × 0.932 plus transmission (summer on-peak 0.658974 × 0.932 + 0.121434 = 0.735598). The supply file adds Table 5's supply column to those rates.

## Not covered

- **United Illuminating.** `ct_ui` has charge decisions but no monthly-rate file or tariff in the library. Before one is built, find which UI charges carry GET.
- **Gas.** The tax on gas companies is 4% of residential gross earnings (CGS §12-265(b)). PURA's Yankee Gas decision (Docket 24-12-01, reconsideration March 2026) allows GET on both distribution and purchased gas adjustment revenue at a composite rate, so the gas rates carry it. No document found gives the share for each residential charge, so the CNG, SCG, Yankee and Norwich tariffs are left as fetched (Norwich, a municipal, pays no GET).
- **Transmission.** The statute taxes transmission earnings too (CGS §12-264(c)), and a summary of PURA's 2026 RAM hearing says the retail transmission adjustment clause is "GET affected". The rate exhibit puts no GET adjustment on transmission, and no filing found shows the share, so the transmission charge is left as fetched.

Rates left as fetched have the same value before and after tax.

## Adding the tax back

Divide the customer charge and distribution revenue (and Electric System Improvements at current rates) by 0.932. Nothing else in the delivery or supply bill carries GET.

## Results that used the old inputs

Nothing was re-run for this change. Every derived Eversource tariff in `config/tariffs/electric/` (`*_calibrated`, `ct_eversource_hp_*`, `ct_eversource_non-hp_*`, `ct_eversource_icos_*`) and `ct_eversource_hp_vs_non-hp.yaml` came from the with-GET inputs, as did every batch before this change. The filed testimony's figures are on the with-GET basis.
