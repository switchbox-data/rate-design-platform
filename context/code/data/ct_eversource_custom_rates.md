# CT Eversource custom rates (Docket 26-05-10)

Hand-encoded proposed CL&P/Eversource residential tariffs from **PURA Docket 26-05-10**, used for
heat-pump rate-design analysis. Two tariffs are defined as delivery + `_supply` JSON pairs under
`rate_design/hp_rates/ct/config/tariffs/electric/`, each with a matching rev-requirement top-up YAML
under `rate_design/hp_rates/ct/config/rev_requirement/top-ups/monthly_rates/`:

| Tariff key                     | What it is                                                              |
| ------------------------------ | ----------------------------------------------------------------------- |
| `ct_eversource_rate6`          | Proposed **Rate 6** (Optional Residential Space Heating) — the HP rate. |
| `ct_eversource_rate1_proposed` | Proposed **Rate 1** (Residential) — a matched comparison baseline.      |

These are **distinct** from the current-vintage `ct_eversource` default (fetched from RateAcuity, see
[`ct_tariff_fetch.md`](ct_tariff_fetch.md)). The current default is left untouched.

> [!NOTE]
> The matching **revenue-requirement** targets (what CAIRO calibrates to) live in a separate set of
> whole-residential-class files documented in
> [`ct_eversource_class_rev_requirement.md`](ct_eversource_class_rev_requirement.md).

> [!WARNING]
> **Do not use these tariffs as a CAIRO pre-calc (calibration) target.** They are fixed,
> hand-encoded rates at filed values with **no calibrated class revenue requirement**. CAIRO's
> pre-calc mode scales all volumetric rates proportionally to hit a target revenue requirement
> (see [`tariff_generation_pipeline.md`](tariff_generation_pipeline.md), "CAIRO calibration"),
> which would rescale these away from their filed values and destroy the point of the comparison.
> Use them **only in fixed / bill-calc runs**, where the encoded rates are applied as-is.

## Gross earnings tax is left out

The tariff JSONs and the two top-up YAMLs hold rates **before the 6.8% gross earnings tax (GET)**,
like every tariff on the platform
([`ct_taxes_left_out.md`](../../decisions/2026_ct_hp_rates/rates/ct_taxes_left_out.md)). Everything
below this section, and `ct_eversource_tariff_summary.yaml`, gives the **filed, with-GET** figures and
their provenance. To get from a filed figure to the JSON:

- fixed charge × 0.932;
- each volumetric rate less 6.8% of its **distribution** component (the riders and transmission carry
  no GET).

`tests/test_ct_eversource_custom_tariffs.py` checks every JSON against the summary file this way.

| Tariff key                               | Fixed charge, filed → JSON | Delivery rates in the JSON ($/kWh)                                                           |
| ---------------------------------------- | -------------------------- | -------------------------------------------------------------------------------------------- |
| `ct_eversource_rate1_proposed`           | 12.36 → 11.52              | 0.15506 (distribution 0.12196 → 0.11367, printed in Exh 2.4)                                 |
| `ct_eversource_rate6`                    | 30.95 → 28.8454            | Block 1 0.129287, Block 2 0.111448 (distribution 0.09431 → 0.08789692, 0.07517 → 0.07005844) |
| `ct_eversource_rate6_ratemc`             | 30.95 → 28.8454            | Block 1 0.129287, Block 2 0.080087                                                           |
| `ct_eversource_rate6_fixed_ratemc`       | 57.13 → 53.24516           | Block 1 0.092995, Block 2 0.043795                                                           |
| `ct_eversource_rate6_ratemc_trans`       | 30.95 → 28.8454            | Block 1 0.129287, Block 2 0.037907                                                           |
| `ct_eversource_rate6_fixed_ratemc_trans` | 57.13 → 53.24516           | Block 1 0.092995, Block 2 0.001615                                                           |
| `ct_eversource_rate6_ratemc_mfc0_trans`  | 30.95 → 28.8454            | Block 1 0.129287, Block 2 0.001615                                                           |
| `ct_eversource_synapse_tou`              | 30.95 → 28.8454            | 0.036707, 0.121721, 0.183266, 0.735598 by period                                             |

Exhibit CLP-RATES-6 builds Rate 6 by multiplying before-GET unit costs by 1.068 (`$28.98 × 1.068 =
$30.95`). The platform multiplies the filed figure by 0.932 instead (`$28.8454`), the same convention
as Rate 1, because GET is 6.8% of the billed amount. The decision file gives the reasoning.

## Why a proposed Rate 1 exists

Downstream analysis needs to decompose the **delivery bill (inclusive of transmission)** for Rate 1
vs Rate 6 on a _matched_ basis. Rate 6 is defined in the filed exhibits entirely as a set of deltas
against the proposed Rate 1 (same customer class, same rate case), so the only components that differ
between the two are the **customer charge** and the **core distribution energy charge**. Every other
component — transmission, CTA, public benefits (SBC/CAM/RE), FMCC-Delivery, and the supply commodity —
is identical and cancels in the Rate 6 − Rate 1 delta. Encoding a proposed Rate 1 on the _same filed
vintage_ lets us attribute bill differences to distribution rate design rather than to a vintage
mismatch.

## Decisions

- **Filed 2026 delivery vintage.** All delivery components of both rates come from the filed rate-case
  exhibits (`CLP-RATES-3` filed tariff, `CLP-RATES-2.4` rate build, `CLP-RATES-6` Rate 6 worksheet),
  not from RateAcuity. Docket 26-05-10 is a **distribution** case: it changes only distribution + the
  customer charge; transmission, public benefits, and supply are pass-throughs printed at filing
  vintage.
- **ESI and RDM rolled into distribution.** In the proposed rates the Electric System Improvement
  (ESI) mechanism sunsets and its capital, plus NBFMCC/SBC capital, roll into base distribution;
  the revenue decoupling mechanism (RDM/RAM) continues but its revenue is set inside base distribution.
  We therefore **zero ESI and RDM** in the top-up YAMLs (this also fixes an ESI double-count in the
  earlier draft).
- **SBC included as a real bill component.** The System Benefits Charge (`-$0.00196/kWh`, a credit) is
  **included** here because these are bill-calc / comparison tariffs and we encode what customers
  actually pay. (The current `ct_eversource` RateAcuity top-up instead drops SBC via
  `exclude_eligibility`, which is a BAT-classification choice, not a billing one.)
- **CTA and FMCC-Delivery keep filed values, including negatives.** `CTA = $0.00496`,
  `FMCC-Delivery = -$0.01911`; the negative credit nets into the delivery revenue requirement rather
  than being floored at zero.
- **Supply from Genability 2025 seasonal commodity.** The rate case does not set supply, so both
  tariffs reuse the same bundled supply commodity as `ct_eversource_default_supply.json`:
  `$0.1119/kWh` (Jan–Jun) and `$0.09748/kWh` (Jul–Dec).
- **Distinct rate key.** The comparison Rate 1 is keyed `ct_eversource_rate1_proposed`; the current
  `ct_eversource` default is not modified.

## Rate structure

### Shared delivery riders (flat, identical for both rates)

| Rider                             | Rate ($/kWh) |
| --------------------------------- | ------------ |
| Transmission                      | 0.05050      |
| Competitive Transition Assessment | 0.00496      |
| Systems Benefits Charge (credit)  | -0.00196     |
| Conservation Adjustment Mechanism | 0.00600      |
| Renewable Energy                  | 0.00100      |
| FMCC-Delivery (credit)            | -0.01911     |
| **Sum (derived)**                 | **0.04139**  |

ESI and RDM are `0` (rolled into distribution). Sum of shared riders = `0.05050 + 0.00496 - 0.00196

- 0.00600 + 0.00100 - 0.01911 = 0.04139/kWh` (**derived**).

### Rate 6 (`ct_eversource_rate6`)

- **Customer charge:** $30.95/month.
- **Distribution:** winter (Nov–Mar) tiered `$0.09431` (≤700 kWh) / `$0.07517` (>700 kWh);
  non-heating (Apr–Oct) flat `$0.09431`.
- **Delivery energy** = distribution + `0.04139` riders (**derived**):

| Season / block        | Delivery ($/kWh) | + supply → supply-JSON ($/kWh) |
| --------------------- | ---------------- | ------------------------------ |
| Winter ≤700 (Jan–Mar) | 0.13570          | 0.24760 (+0.1119)              |
| Winter >700 (Jan–Mar) | 0.11656          | 0.22846 (+0.1119)              |
| Non-heating (Apr–Jun) | 0.13570          | 0.24760 (+0.1119)              |
| Non-heating (Jul–Oct) | 0.13570          | 0.23318 (+0.09748)             |
| Winter ≤700 (Nov–Dec) | 0.13570          | 0.23318 (+0.09748)             |
| Winter >700 (Nov–Dec) | 0.11656          | 0.21404 (+0.09748)             |

The delivery JSON has 2 periods (winter tiered / non-heating flat); the supply JSON has 4 periods
because the seasonal distribution block (winter tier) and the seasonal supply commodity (Jan–Jun vs
Jul–Dec) cut the year differently.

### Rate 1 (`ct_eversource_rate1_proposed`)

- **Customer charge:** $12.36/month.
- **Distribution:** flat `$0.12196/kWh` (incl. GET, ESI/RDM folded in).
- **Delivery energy** = `0.12196 + 0.04139 = 0.16335/kWh` (**derived**, flat all year):

| Period  | Delivery ($/kWh) | + supply → supply-JSON ($/kWh) |
| ------- | ---------------- | ------------------------------ |
| Jan–Jun | 0.16335          | 0.27525 (+0.1119)              |
| Jul–Dec | 0.16335          | 0.26083 (+0.09748)             |

## Per-number provenance

Every value is traced to its source exhibit (under `context/sources/`), the specific location, and
the derivation where the exhibit itself derives it. Values we compute are marked **derived** with the
arithmetic shown from cited components.

| Component                         | Value                                     | Source (exhibit + location)                                                                                                         | Derivation / notes                                                                                                                                                                                  |
| --------------------------------- | ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Rate 6 customer charge            | $30.95/mo                                 | `exhibit_clp_rates_6.md` p. 2, lines 48/50/52; also p. 3 line 159                                                                   | Marginal customer cost $28.98 × 1.0680 GET = $30.95                                                                                                                                                 |
| Rate 6 distribution Block 1       | $0.09431/kWh                              | `exhibit_clp_rates_6.md` p. 2, lines 66–68, 77; also p. 3 line 167                                                                  | Class EC RR $796,054,171 / RY billed kWh 8,440,783,007 = $0.09431                                                                                                                                   |
| Rate 6 winter >700 kWh            | $0.07517/kWh                              | `exhibit_clp_rates_6.md` p. 2, lines 69–70, 78; also p. 3 line 167                                                                  | Block 1 $0.09431 + discount ($0.01914) = $0.07517                                                                                                                                                   |
| Rate 1 customer charge            | $12.36/mo                                 | `exhibit_clp_rates_6.md` p. 3 line 171; `exhibit_clp_rates_2_residential.md` line 72, 184                                           | CLP-RATES-2.4 Proposed+GET; = pre-GET $11.52 / (1 − 0.068). (MRCC-tab $11.09 discrepancy flagged in exhibit line 184.)                                                                              |
| Rate 1 distribution               | $0.12196/kWh                              | `exhibit_clp_rates_6.md` p. 3 line 172, 184; `exhibit_clp_rates_2_residential.md` line 167                                          | Value the filed Rate 6 exhibit uses for the Rate 1 all-hours distribution charge. CLP-RATES-2.4 functional summary shows 12.2915¢ pre-GET / 13.1886¢ +GET (slightly different normalization basis). |
| Transmission                      | $0.05050/kWh                              | `exhibit_clp_rates_3_residential_tariffs.md` lines 34, 128                                                                          | Filed tariff line; current = proposed (pass-through)                                                                                                                                                |
| Competitive Transition Assessment | $0.00496/kWh                              | `exhibit_clp_rates_3_residential_tariffs.md` lines 28, 122                                                                          | Filed tariff line                                                                                                                                                                                   |
| Systems Benefits Charge (credit)  | -$0.00196/kWh                             | `exhibit_clp_rates_3_residential_tariffs.md` lines 40, 134                                                                          | Filed tariff line                                                                                                                                                                                   |
| Conservation Adjustment Mechanism | $0.00600/kWh                              | `exhibit_clp_rates_3_residential_tariffs.md` lines 41, 135                                                                          | Filed tariff line                                                                                                                                                                                   |
| Renewable Energy                  | $0.00100/kWh                              | `exhibit_clp_rates_3_residential_tariffs.md` line 42                                                                                | Filed tariff line                                                                                                                                                                                   |
| FMCC-Delivery (credit)            | -$0.01911/kWh                             | `exhibit_clp_rates_3_residential_tariffs.md` lines 43, 137                                                                          | Filed tariff line                                                                                                                                                                                   |
| ESI / RDM                         | 0                                         | `exhibit_clp_revreq_1.md` lines 111, 137, 215, 217, 219                                                                             | ESI sunsets and its capital + NBFMCC/SBC capital roll into base distribution; RDM continues inside base distribution. Rate effective July 1, 2027.                                                  |
| Generation (reference only)       | $0.12791/kWh                              | `exhibit_clp_rates_3_residential_tariffs.md` lines 49, 143                                                                          | Not used — supply comes from Genability                                                                                                                                                             |
| FMCC-Generation (reference only)  | -$0.00150/kWh                             | `exhibit_clp_rates_3_residential_tariffs.md` lines 51, 145                                                                          | Not used — supply comes from Genability                                                                                                                                                             |
| Supply commodity                  | 0.1119 / 0.09748                          | Genability masterTariffId 614 via `utils/data_prep/tariffs/electric/fetch_monthly_rates.py` (calendar 2025, day-weighted per month) | Encoded in `ct_eversource_monthly_rates_2025.yaml` `add_to_srr`; reconstructable as `ct_eversource_default_supply.json` energy − `ct_eversource_default.json` delivery energy                       |
| **Shared riders sum**             | **0.04139**                               | derived                                                                                                                             | transmission + CTA + SBC + CAM + RE + FMCC-Del                                                                                                                                                      |
| **Rate 1 delivery energy**        | **0.16335**                               | derived                                                                                                                             | 0.12196 + 0.04139                                                                                                                                                                                   |
| **Rate 6 delivery, Block 1**      | **0.13570**                               | derived                                                                                                                             | 0.09431 + 0.04139                                                                                                                                                                                   |
| **Rate 6 delivery, winter >700**  | **0.11656**                               | derived                                                                                                                             | 0.07517 + 0.04139                                                                                                                                                                                   |
| **Rate 1 supply-JSON periods**    | **0.27525 / 0.26083**                     | derived                                                                                                                             | 0.16335 + 0.1119 / 0.16335 + 0.09748                                                                                                                                                                |
| **Rate 6 supply-JSON periods**    | **0.24760 / 0.22846 / 0.23318 / 0.21404** | derived                                                                                                                             | delivery block + seasonal supply component (see Rate 6 table)                                                                                                                                       |

## Transmission vintage note

The filed transmission rate is **$0.05050/kWh** (`exhibit_clp_rates_3_residential_tariffs.md` line 34,
matching CLP-RATES-2.4). The current-vintage RateAcuity top-up
(`ct_eversource_monthly_rates_2025.yaml`) instead carries transmission at **0.03401** (winter) /
**0.04433** (summer). This is **not** a bucketing error: distribution and the customer charge match
exactly across the two sources; only the pass-through riders differ, because they reset periodically
(transmission via the Company's Transmission Adjustment Clause, FMCC via reconciliation). The gap is a
~1-year vintage difference — the rate-case testimony is dated **July 14, 2026** (`exhibit_clp_rates_1`)
with a **July 1, 2027** rate effective date (`exhibit_clp_revreq_1.md` line 215), whereas the
RateAcuity fetch reflects calendar-2025 effective rates. For the matched Rate 1 vs Rate 6 comparison we
take transmission (and all riders) as a single filed-2026 set so the two rates share the same vintage.

## Rate 6 variants (RATE=MC and FIXED+RATE=MC)

Two additional Rate 6 variants modify how the winter Block 2 discount and/or fixed charge are set
relative to the filed Rate 6 above. Both come from modified copies of the Exhibit CLP-RATES-6
worksheet in
[Google Sheets](https://docs.google.com/spreadsheets/d/1fJgtMgTGnVaeymypZjOeb9xvc1kcmN28/edit)
(tabs described below). The same shared-riders adder (`$0.04139/kWh`) and Genability supply
commodity (`$0.1119` Jan–Jun, `$0.09748` Jul–Dec) apply.

### What each adjustment does

The filed Rate 6 sets the winter Block 2 distribution rate at `$0.07517/kWh` via a two-step
build: (A) marginal cost subtotal `$0.04152` (Unit FC Recovery w/GET `$0.03894` + MC Energy w/GET
`$0.00258`), plus (B) a reduced reconciliation adjustment `$0.03365` (the residual above MC
`$0.05279` × coincidence-factor ratio 63.7%). The variants modify steps (A) and (B):

- **RATE=MC**: Sets the coincidence-factor adjustment to **0%**, zeroing the reconciliation
  adjustment. Winter Block 2 = marginal cost subtotal `$0.04152`. Customer charge and Block 1
  are unchanged.
- **FIXED+RATE=MC**: Moves the **Marginal Facilities Cost** (`$24.51/mo`) from the volumetric
  rate into the fixed customer charge (raising it from `$30.95` to `$57.13`), AND sets
  coincidence-factor to 0% (RATE=MC). Block 1 drops from `$0.09431` to `$0.05537`; winter
  Block 2 = MC Energy w/GET only `$0.00258` (the FC recovery is now in the fixed charge).

### Source spreadsheet tabs

| Variant        | Tab name                                | gid          |
| -------------- | --------------------------------------- | ------------ |
| RATE=MC        | `CLP-RATES-6, 2 of 3 (RATE=MC)`         | `1354576119` |
| FIXED+RATE=MC  | `CLP-RATES-6, 2 of 3 (FIXED + RATE=MC)` | `1176698813` |
| RATE=MC, MFC=0 | `CLP-RATES-6, 2 of 3 (RATE=MC, MFC=0)`  | `386826584`  |

### Rate 6 RATE=MC (`ct_eversource_rate6_ratemc`)

- **Customer charge:** $30.95/month (unchanged).
- **Distribution:** winter (Nov–Mar) tiered `$0.09431` (≤700 kWh) / `$0.04152` (>700 kWh);
  non-heating (Apr–Oct) flat `$0.09431`.
- **Delivery energy** = distribution + `0.04139` riders:

| Season / block        | Delivery ($/kWh) | + supply → supply-JSON ($/kWh) |
| --------------------- | ---------------- | ------------------------------ |
| Winter ≤700 (Jan–Mar) | 0.13570          | 0.24760 (+0.1119)              |
| Winter >700 (Jan–Mar) | 0.08291          | 0.19481 (+0.1119)              |
| Non-heating (Apr–Jun) | 0.13570          | 0.24760 (+0.1119)              |
| Non-heating (Jul–Oct) | 0.13570          | 0.23318 (+0.09748)             |
| Winter ≤700 (Nov–Dec) | 0.13570          | 0.23318 (+0.09748)             |
| Winter >700 (Nov–Dec) | 0.08291          | 0.18039 (+0.09748)             |

### Rate 6 FIXED+RATE=MC (`ct_eversource_rate6_fixed_ratemc`)

- **Customer charge:** $57.13/month.
- **Distribution:** winter (Nov–Mar) tiered `$0.05537` (≤700 kWh) / `$0.00258` (>700 kWh);
  non-heating (Apr–Oct) flat `$0.05537`.
- **Delivery energy** = distribution + `0.04139` riders:

| Season / block        | Delivery ($/kWh) | + supply → supply-JSON ($/kWh) |
| --------------------- | ---------------- | ------------------------------ |
| Winter ≤700 (Jan–Mar) | 0.09676          | 0.20866 (+0.1119)              |
| Winter >700 (Jan–Mar) | 0.04397          | 0.15587 (+0.1119)              |
| Non-heating (Apr–Jun) | 0.09676          | 0.20866 (+0.1119)              |
| Non-heating (Jul–Oct) | 0.09676          | 0.19424 (+0.09748)             |
| Winter ≤700 (Nov–Dec) | 0.09676          | 0.19424 (+0.09748)             |
| Winter >700 (Nov–Dec) | 0.04397          | 0.14145 (+0.09748)             |

### Per-number provenance (variants)

| Component                                  | Value        | Source                                      | Derivation                                                          |
| ------------------------------------------ | ------------ | ------------------------------------------- | ------------------------------------------------------------------- |
| RATE=MC: Distribution Block 2 winter       | $0.04152/kWh | Spreadsheet tab `RATE=MC`, cell E27         | = Unit FC Recovery w/GET $0.03894 + MC Energy w/GET $0.00258        |
| RATE=MC: Coinc. factor adj.                | 0.0%         | Spreadsheet tab `RATE=MC`, cell H38         | Set to 0%, zeroing reconciliation adj                               |
| FIXED+RATE=MC: Customer charge             | $57.13/mo    | Spreadsheet tab `FIXED + RATE=MC`, cell E12 | = ($28.98 MCC + $24.51 MFC) × 1.068 GET                             |
| FIXED+RATE=MC: Distribution Block 1        | $0.05537/kWh | Spreadsheet tab `FIXED + RATE=MC`, cell E25 | = EC RR $467,385,662 / RY kWh 8,440,783,007                         |
| FIXED+RATE=MC: Distribution Block 2 winter | $0.00258/kWh | Spreadsheet tab `FIXED + RATE=MC`, cell E28 | = MC Energy w/GET only (FC recovery in fixed charge, recon adj = 0) |
| **RATE=MC delivery Block 2**               | **0.08291**  | derived                                     | 0.04152 + 0.04139                                                   |
| **FIXED+RATE=MC delivery Block 1**         | **0.09676**  | derived                                     | 0.05537 + 0.04139                                                   |
| **FIXED+RATE=MC delivery Block 2**         | **0.04397**  | derived                                     | 0.00258 + 0.04139                                                   |

## Rate 6 MC-trans variants (RATE=MC TX=MC and FIXED+RATE=MC TX=MC)

Two further variants replace the **transmission rider** on winter Block 2 with the **marginal cost of
bulk transmission**, while keeping everything else identical to the parent RATE=MC / FIXED+RATE=MC
tariffs. The idea: above 700 kWh of winter heating consumption, the customer should pay only the
marginal cost of the transmission capacity their incremental load requires, rather than the embedded
average transmission rider.

### Marginal cost of transmission

The marginal cost is derived from the **AESC 2024 avoided PTF cost** (Synapse, AESC 2024 study):
$69/kW-yr in 2024 dollars (see `context/methods/marginal_costs/ct_bulk_transmission_marginal_cost.md`
and `utils/data_prep/marginal_costs/inputs/isone.py`: `AESC_2024_AVOIDED_PTF_KW_YEAR = 69.0`).

To convert to a flat $/kWh rate in 2026 dollars:

1. **CPI inflate** from 2024 to 2026: `$69 × (CPI_2026 / CPI_2024) = $69 × (331.28 / 313.70) = $72.87/kW-yr`.
   CPI annual averages from FRED CPIAUCSL, fetched via `data/fred/cpi/` pipeline
   (`s3://data.sb/fred/cpi/cpiaucsl_2019_2026_20261009.parquet`).
2. **Divide by 8,760 hours**: `$72.87 / 8760 = $0.00832/kWh`.

This flat rate replaces the filed transmission rider (`$0.05050`) **only on winter Block 2** (>700 kWh
in Nov–Mar). Block 1 and non-heating months keep the filed transmission rider unchanged.

### Rider decomposition on Block 2

For these variants, the Block 2 riders break down as:

| Component         | Filed rider | MC-trans rider |
| ----------------- | ----------- | -------------- |
| Transmission      | 0.05050     | **0.00832**    |
| Other (CTA+SBC+…) | -0.00911    | -0.00911       |
| **Riders total**  | **0.04139** | **-0.00079**   |

### Rate 6 RATE=MC, TX=MC (`ct_eversource_rate6_ratemc_trans`)

- **Customer charge:** $30.95/month (unchanged from RATE=MC).
- **Distribution:** same as RATE=MC: winter tiered `$0.09431` (≤700 kWh) / `$0.04152` (>700 kWh);
  non-heating flat `$0.09431`.
- **Delivery energy** = distribution + riders (Block 2 uses mc-trans riders):

| Season / block        | Delivery ($/kWh) | + supply → supply-JSON ($/kWh) |
| --------------------- | ---------------- | ------------------------------ |
| Winter ≤700 (Jan–Mar) | 0.13570          | 0.24760 (+0.1119)              |
| Winter >700 (Jan–Mar) | 0.04073          | 0.15263 (+0.1119)              |
| Non-heating (Apr–Jun) | 0.13570          | 0.24760 (+0.1119)              |
| Non-heating (Jul–Oct) | 0.13570          | 0.23318 (+0.09748)             |
| Winter ≤700 (Nov–Dec) | 0.13570          | 0.23318 (+0.09748)             |
| Winter >700 (Nov–Dec) | 0.04073          | 0.13821 (+0.09748)             |

### Rate 6 FIXED+RATE=MC, TX=MC (`ct_eversource_rate6_fixed_ratemc_trans`)

- **Customer charge:** $57.13/month (unchanged from FIXED+RATE=MC).
- **Distribution:** same as FIXED+RATE=MC: winter tiered `$0.05537` (≤700 kWh) / `$0.00258` (>700 kWh);
  non-heating flat `$0.05537`.
- **Delivery energy** = distribution + riders (Block 2 uses mc-trans riders):

| Season / block        | Delivery ($/kWh) | + supply → supply-JSON ($/kWh) |
| --------------------- | ---------------- | ------------------------------ |
| Winter ≤700 (Jan–Mar) | 0.09676          | 0.20866 (+0.1119)              |
| Winter >700 (Jan–Mar) | 0.00179          | 0.11369 (+0.1119)              |
| Non-heating (Apr–Jun) | 0.09676          | 0.20866 (+0.1119)              |
| Non-heating (Jul–Oct) | 0.09676          | 0.19424 (+0.09748)             |
| Winter ≤700 (Nov–Dec) | 0.09676          | 0.19424 (+0.09748)             |
| Winter >700 (Nov–Dec) | 0.00179          | 0.09927 (+0.09748)             |

### Per-number provenance (MC-trans variants)

| Component                                | Value         | Source                                       | Derivation                                                           |
| ---------------------------------------- | ------------- | -------------------------------------------- | -------------------------------------------------------------------- |
| AESC 2024 avoided PTF                    | $69/kW-yr     | `inputs/isone.py`, AESC 2024 study (Synapse) | Direct value, 2024 dollars                                           |
| CPI 2024 annual avg                      | 313.698167    | FRED CPIAUCSL, `data/fred/cpi/` pipeline     | Annual average of monthly CPIAUCSL for 2024                          |
| CPI 2026 annual avg                      | 331.279875    | FRED CPIAUCSL, `data/fred/cpi/` pipeline     | Annual average of monthly CPIAUCSL for 2026                          |
| MC-trans ($/kWh, 2026$)                  | $0.00832/kWh  | derived                                      | $69 × (331.28 / 313.70) / 8760 = $0.00832                            |
| Block 2 riders_other                     | -$0.00911/kWh | derived                                      | shared_riders.total − shared_riders.transmission = 0.04139 − 0.05050 |
| Block 2 riders_total (mc-trans)          | -$0.00079/kWh | derived                                      | 0.00832 + (−0.00911) = −0.00079                                      |
| **RATE=MC TX=MC delivery Block 2**       | **0.04073**   | derived                                      | distribution 0.04152 + riders −0.00079                               |
| **FIXED+RATE=MC TX=MC delivery Block 2** | **0.00179**   | derived                                      | distribution 0.00258 + riders −0.00079                               |

## Rate 6 MC-trans, MFC=0 variant (RATE=MC, MFC=0, TX=MC)

A third variant combines the Block 2 TX=MC rider swap above with a different treatment of the
Marginal Facilities Cost (MFC, the Unit FC Recovery component): instead of collecting it
volumetrically (RATE=MC) or moving it into the fixed charge (FIXED+RATE=MC), this variant **drops
it entirely**. The fixed charge and Block 1/non-heating rates stay at the plain RATE=MC levels — the
MFC revenue is simply foregone on this tier's Block 2, rather than recovered elsewhere.

This comes from a third tab in the same
[Google Sheets](https://docs.google.com/spreadsheets/d/1fJgtMgTGnVaeymypZjOeb9xvc1kcmN28/edit)
workbook: `CLP-RATES-6, 2 of 3 (RATE=MC, MFC=0)`.

### What the adjustment does

Starting from the RATE=MC Block 2 build (marginal cost subtotal `$0.04152/kWh` = Unit FC Recovery
w/GET `$0.03894` + MC Energy w/GET `$0.00258`), this variant **zeroes the Unit FC Recovery term**
rather than keeping it in distribution (RATE=MC) or moving it to the fixed charge
(FIXED+RATE=MC). Winter Block 2 distribution becomes MC Energy only, `$0.00258/kWh`. The
transmission rider on Block 2 is then also swapped for the marginal cost of bulk transmission
(`$0.00832/kWh`, same derivation as the other MC-trans variants above), giving Block 2 riders_total
`-$0.00079/kWh`.

### Rate 6 RATE=MC, MFC=0, TX=MC (`ct_eversource_rate6_ratemc_mfc0_trans`)

- **Customer charge:** $30.95/month (unchanged from RATE=MC).
- **Distribution:** winter (Nov–Mar) tiered `$0.09431` (≤700 kWh) / `$0.00258` (>700 kWh, MFC
  dropped); non-heating (Apr–Oct) flat `$0.09431`.
- **Delivery energy** = distribution + riders (Block 2 uses mc-trans riders):

| Season / block        | Delivery ($/kWh) | + supply → supply-JSON ($/kWh) |
| --------------------- | ---------------- | ------------------------------ |
| Winter ≤700 (Jan–Mar) | 0.13570          | 0.24760 (+0.1119)              |
| Winter >700 (Jan–Mar) | 0.00179          | 0.11369 (+0.1119)              |
| Non-heating (Apr–Jun) | 0.13570          | 0.24760 (+0.1119)              |
| Non-heating (Jul–Oct) | 0.13570          | 0.23318 (+0.09748)             |
| Winter ≤700 (Nov–Dec) | 0.13570          | 0.23318 (+0.09748)             |
| Winter >700 (Nov–Dec) | 0.00179          | 0.09927 (+0.09748)             |

Block 2's delivery rate (`$0.00179`) is numerically identical to FIXED+RATE=MC TX=MC's Block 2 —
distribution is MC Energy only in both — but the fixed charge and Block 1/non-heating here stay at
RATE=MC's levels (`$30.95`/`$0.13570`) instead of FIXED+RATE=MC's (`$57.13`/`$0.09676`), so the MFC
revenue is not recovered anywhere in this variant.

### Per-number provenance (MFC=0 variant)

| Component                          | Value        | Source                           | Derivation                                       |
| ---------------------------------- | ------------ | -------------------------------- | ------------------------------------------------ |
| MFC=0: Distribution Block 2 winter | $0.00258/kWh | Spreadsheet tab `RATE=MC, MFC=0` | = MC Energy w/GET only; Unit FC Recovery dropped |
| **MFC=0, TX=MC delivery Block 2**  | **0.00179**  | derived                          | distribution 0.00258 + riders −0.00079           |

## Files

- `rate_design/hp_rates/ct/config/tariffs/electric/ct_eversource_rate6.json` (+ `_supply.json`)
- `rate_design/hp_rates/ct/config/tariffs/electric/ct_eversource_rate6_ratemc.json` (+ `_supply.json`)
- `rate_design/hp_rates/ct/config/tariffs/electric/ct_eversource_rate6_fixed_ratemc.json` (+ `_supply.json`)
- `rate_design/hp_rates/ct/config/tariffs/electric/ct_eversource_rate6_ratemc_trans.json` (+ `_supply.json`)
- `rate_design/hp_rates/ct/config/tariffs/electric/ct_eversource_rate6_fixed_ratemc_trans.json` (+ `_supply.json`)
- `rate_design/hp_rates/ct/config/tariffs/electric/ct_eversource_rate6_ratemc_mfc0_trans.json` (+ `_supply.json`)
- `rate_design/hp_rates/ct/config/tariffs/electric/ct_eversource_rate1_proposed.json` (+ `_supply.json`)
- `rate_design/hp_rates/ct/config/rev_requirement/top-ups/monthly_rates/ct_eversource_rate6_monthly_rates_2025.yaml`
- `rate_design/hp_rates/ct/config/rev_requirement/top-ups/monthly_rates/ct_eversource_rate1_proposed_monthly_rates_ry1.yaml`
