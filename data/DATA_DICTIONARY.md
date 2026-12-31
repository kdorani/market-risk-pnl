# Sample data dictionary

All files are **synthetic**, generated deterministically by `data/generate_sample_data.py`
(seed 20261124). Business date: **2026-11-24**. Schemas and primary keys are enforced by
`src/pnl_engine/schemas.py`.

## Position data (`data/source/position_data/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `positions.csv` | 18 | business_date, position_id | One row per trade: book, desk, product type, instrument, currency, **signed notional** (bonds: + long / − short; swaps: + receive fixed / − pay fixed; FX forwards: base-currency amount, + buy / − sell; equities: number of shares, + long / − short; equity options: number of contracts, + long / − short) |
| `bond_terms.csv` | 3 | business_date, instrument_id | Static fixed-rate bond terms: issue and maturity dates, coupon, frequency, day count, business-day convention, calendar, discount curve |
| `frn_terms.csv` | 2 | business_date, instrument_id | Static FRN terms: issue and maturity dates, index, spread (bp), reset frequency, fixing lag (business days), day count, business-day convention, calendar, **projection curve** and **discount curve** |
| `swap_terms.csv` | 3 | business_date, instrument_id | Swap terms (one row per swap trade): effective and maturity dates, fixed rate, fixed frequency and day count, floating index, spread, reset frequency, fixing lag, floating day count, business-day convention, calendar, projection and discount curve |
| `fx_forward_terms.csv` | 3 | business_date, instrument_id | FX forward terms (one row per trade): currency pair, base and quote currency, contract forward rate (quote per 1 base), delivery date, settlement type, base-currency and quote-currency discount curves. `currency` = the PV currency, which must be the base or the quote currency (USD in all three) |
| `equity_terms.csv` | 3 | business_date, instrument_id | Stock terms: equity_id (names the risk factor `EQ.<equity_id>.SPOT`), isin, issuer, price currency, exchange, country, sector, market cap, FRTB equity bucket (MAR21.72), and the FX pair converting the price currency to USD (empty for a USD stock). No `currency` column: the position's `currency` is the reporting currency |

Fixed-rate bonds:

| position | instrument | notional | coupon | freq | maturity | book |
|---|---|---|---|---|---|---|
| POS-0001 | DEMO-BOND-6.00-2031 | +10,000,000 | 6.00% | annual | 2031-11-15 (Sat, paid Mon 17th) | RATES_BOOK_A |
| POS-0002 | DEMO-BOND-3.50-2028 | −20,000,000 | 3.50% | semi-annual | 2028-11-15 | RATES_BOOK_B |
| POS-0003 | DEMO-BOND-4.25-2036 | +5,000,000 | 4.25% | semi-annual | 2036-08-15 | RATES_BOOK_A |

Floating-rate bonds (index `USD_SOFR_3M`, quarterly, fixed 2 business days before each period,
ACT/360, MODIFIED_FOLLOWING, USNY):

| position | instrument | notional | spread | issue → maturity | projection / discount curve | book |
|---|---|---|---|---|---|---|
| POS-0004 | DEMO-FRN-SOFR+45-2030 | +15,000,000 | +45bp | 2025-09-15 → 2030-09-15 | USD_SOFR / USD_SOFR | FRN_BOOK_C |
| POS-0005 | DEMO-FRN-SOFR+20-2028 | −8,000,000 | +20bp | 2025-10-20 → 2028-10-20 | USD_SOFR / USD_TSY | FRN_BOOK_C |

POS-0004 is a classic floater with little rate risk. POS-0005 is projected on SOFR but
discounted on Treasury, so it carries SOFR/Treasury basis risk.

Interest rate swaps (fixed leg semi-annual 30/360; floating leg `USD_SOFR_3M` quarterly ACT/360,
fixed 2 business days in advance, no spread; MODIFIED_FOLLOWING, USNY; projected and discounted on
USD_SOFR; no notional exchange):

| position | instrument | notional | direction | fixed rate | effective → maturity | book |
|---|---|---|---|---|---|---|
| POS-0006 | DEMO-IRS-REC-3.60-2030 | +25,000,000 | receive fixed | 3.60% | 2025-12-15 → 2030-12-15 | SWAPS_BOOK_D |
| POS-0007 | DEMO-IRS-PAY-3.85-2036 | −15,000,000 | pay fixed | 3.85% | 2026-08-20 → 2036-08-20 | SWAPS_BOOK_D |
| POS-0008 | DEMO-IRS-FWD-REC-3.40-2029 | +40,000,000 | receive fixed | 3.40% | 2027-06-15 → 2029-06-15 | SWAPS_BOOK_D |

POS-0006 is seasoned (its current floating coupon was fixed on 2026-09-11), POS-0007's current
coupon was fixed on 2026-11-18, and POS-0008 is forward-starting: no fixing and no accrued yet.

FX forwards (deliverable; each currency discounted on its OIS curve: EUR_ESTR, USD_SOFR, CAD_CORRA; desk
G10_FX; the notional is in the pair's **base** currency):

| position | instrument | notional | direction | contract rate | delivery | trade date | book |
|---|---|---|---|---|---|---|---|
| POS-0009 | DEMO-FXF-BUY-EURUSD-20270616 | +10,000,000 EUR | buy EUR / sell USD | 1.1650 | 2027-06-16 | 2026-09-14 | FX_BOOK_E |
| POS-0010 | DEMO-FXF-SELL-EURUSD-20271124 | −6,000,000 EUR | sell EUR / buy USD | 1.1795 | 2027-11-24 | 2026-11-20 | FX_BOOK_E |
| POS-0011 | DEMO-FXF-SELL-USDCAD-20270915 | −8,000,000 USD | sell USD / buy CAD | 1.3890 | 2027-09-15 | 2026-10-05 | FX_BOOK_F |

POS-0009 was struck below today's market forward (1.1705), so it is worth about +53k; POS-0010 was
traded four days ago close to the market forward (1.1789) and is worth about +3k. POS-0011 sold USD at
1.3890, above today's USDCAD forward (1.3785), and is worth about +82k CAD = +59k USD. Its PV is priced in
CAD and converted to USD at the spot.

Equities (desk EQUITY_CASH, book EQUITY_BOOK_G; the notional is a signed **number of shares**):

| position | instrument | shares | direction | price | price ccy | FRTB bucket | FX pair | USD value |
|---|---|---|---|---|---|---|---|---|
| POS-0012 | DEMO-EQ-TECH-US | +50,000 | long | 182.40 | USD | 8 (technology) | – | +9,120,000 |
| POS-0013 | DEMO-EQ-BANK-US | −60,000 | short | 74.15 | USD | 8 (financials) | – | −4,449,000 |
| POS-0014 | DEMO-EQ-ENERGY-CA | +120,000 | long | 48.60 | CAD | 7 (energy) | USDCAD | +4,180,645 |

Equity options (`equity_option_terms.csv`, 4 rows, key business_date + instrument_id: equity_id, option_type
CALL/PUT, exercise_style EUROPEAN, strike, expiry_date, contract_multiplier, price_currency, discount_curve_id,
settlement_type, exchange, frtb_bucket of the underlying, fx_pair). Desk EQUITY_DERIVATIVES, book
EQUITY_OPTIONS_BOOK_H; the notional is a signed **number of contracts** of 100 shares:

| position | instrument | contracts | option | strike | expiry | discount curve | implied vol | USD value |
|---|---|---|---|---|---|---|---|---|
| POS-0015 | DEMO-EQO-TECH-C190-20270618 | +400 | long call, tech | 190 USD | 2027-06-18 | USD_SOFR | 30.87% | +611,309 |
| POS-0016 | DEMO-EQO-BANK-P70-20270319 | −500 | short put, bank | 70 USD | 2027-03-19 | USD_SOFR | 25.87% | −105,797 |
| POS-0017 | DEMO-EQO-ENERGY-P46-20271217 | +600 | long put, CAD stock (USDCAD) | 46 CAD | 2027-12-17 | CAD_CORRA | 27.97% | +159,457 |
| POS-0018 | DEMO-EQO-TECH-C190-20261218 | −300 | short call, tech | 190 USD | 2026-12-18 | USD_SOFR | 34.00% | −105,676 |

POS-0017 hedges the cash holding POS-0014; POS-0018 expires in 24 days, so it has the largest gamma in the book.

## Sensitivities data (`data/source/sensitivities_data/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `frtb_sensitivities.csv` | 82 | business_date, position_id, risk_class, risk_type, bucket, risk_factor, vertex | FRTB SA **GIRR delta** per curve (`risk_factor` = `USD_TSY`, `USD_SOFR`, `EUR_ESTR` or `CAD_CORRA`, `bucket` = the curve's currency) and FRTB vertex (MAR21.8 vertices; MAR21.19 definition: forward 1bp bump of that curve only ÷ 0.0001, so **USD per unit of rate**). Only non-zero vertices are sent. POS-0005 and the FX forwards have one set per curve; the swaps only have SOFR rows. **FX delta** for the FX forwards: `risk_class` FX, `bucket` EUR or CAD (the non-USD currency), `risk_factor` EURUSD or USDCAD, `vertex` SPOT, MAR21.24 definition (forward 1% bump ÷ 0.01, so **USD per unit relative move**). **Equity delta** for the equities: `risk_class` EQ, `bucket` 7 or 8, `risk_factor` = equity_id, `vertex` SPOT, MAR21.21 definition (same 1% forward bump). POS-0014 also has an FX row (USDCAD). The options have GIRR rows on their discount curve, an EQ delta row and **equity vega** rows: `risk_class` EQ, `risk_type` VEGA, `vertex` 0.5Y / 1Y / 3Y / 5Y / 10Y (MAR21.12), `sensitivity_type` EQ_VEGA, unit `USD_VEGA_TIMES_VOL` (MAR21.25: vega per 1.00 of vol × the option's implied vol) |
| `fo_sensitivities.csv` | 182 | business_date, position_id, risk_factor_name, sensitivity_type | Front-office **DV01** (USD/bp, positive = loss) and **GAMMA** (USD/bp²) per curve bucket, under FO risk-factor names such as `USD.TSY.ZERO.5Y`, `USD.SOFR.ZERO.2Y`, `EUR.ESTR.ZERO.6M` and `CAD.CORRA.ZERO.1Y`; for the FX forwards also **FX_DELTA** (USD per 1% spot move) and **FX_GAMMA** (USD per (1%)²) on `EURUSD.SPOT` / `USDCAD.SPOT` (FX gamma is zero for EURUSD, +1,564 for POS-0011); for the equities **EQ_DELTA** and **EQ_GAMMA** on `<equity_id>.SPOT` (gamma zero), plus FX_DELTA / FX_GAMMA on `USDCAD.SPOT` for POS-0014; for the options also **VEGA** (USD per vol point) and **VOLGA** (USD per (vol point)²) on `<equity_id>.VOL.<tenor>`. **POS-0002 / 1Y DV01 is deliberately 3% stale** so the reconciliation has a break to find |

## Shocks data (`data/source/shocks_data/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `risk_factors.csv` | 64 | rf_id | Scenario risk factors `IR.USD.TSY.ZERO.{1M…30Y}`, `IR.USD.SOFR.ZERO.{1M…30Y}`, `IR.EUR.ESTR.ZERO.{1M…30Y}` and `IR.CAD.CORRA.ZERO.{1M…30Y}` (shock type ABSOLUTE, unit BP), and `FX.EURUSD.SPOT`, `FX.USDCAD.SPOT` (risk class FX, type FX_SPOT) and `EQ.DEMO_TECH_US.SPOT`, `EQ.DEMO_BANK_US.SPOT`, `EQ.DEMO_ENERGY_CA.SPOT` (risk class EQ, type EQ_SPOT), all with shock type **RELATIVE**, unit **PCT** and no curve or tenor; and the implied vols `EQ.<equity_id>.VOL.{1M,3M,6M,1Y,2Y}` (risk class EQ, type EQ_VOL, `curve_id` = `<equity_id>_VOL`, shock type **ABSOLUTE**, unit **PCT** = vol points) |
| `scenario_sets.csv` | 3 | business_date, scenario_set | Set metadata: window, horizon, number of scenarios, data origin |
| `scenario_shocks.csv` | 34,048 | business_date, scenario_set, scenario_id, rf_id | Long format, one row per scenario × risk factor (532 × 64). FX and equity rows are % moves (−1.5 = −1.5%); vol rows are vol-point moves (+2.5 = +2.5 points) |

The scenario sets:

* **VAR_1D:** 260 daily shocks dated 2025-11-10 to 2026-11-24. Level/slope/curvature factor
  model with Student-t tails; daily Treasury volatility about 5bp.
* **SVAR_1D:** 250 daily shocks dated 2022-03-01 onward. Volatility about 8–9bp, a small upward
  drift and three CPI-day style jumps (+28, +22, −30bp level). The dates are labels only: the
  shocks are synthetic, not real 2022 data. Use `data/convert_treasury_csv.py` to load real
  history.
* **SOFR shocks** (both historical sets) = Treasury shock + a SOFR/Treasury basis move: a common
  basis factor (about 0.8bp a day, 2bp in the stressed window) plus small tenor noise. The basis
  comes from its own random stream, so the Treasury shocks are the same as in release 0.2.
* **EUR ESTR and EURUSD shocks** (both historical sets) come from a third random stream, so every
  USD shock is the same as in release 0.4. EUR rates = 0.35 × (0.45 in the stressed window) the
  Treasury move plus their own level/slope/curvature moves (about 3–4bp a day, 6–7bp stressed).
  EURUSD moves about 0.4% a day (0.7% stressed, with jumps of −1.9%, +2.4% and −1.6%) and falls a
  little when US 2Y yields rise.
* **CAD CORRA and USDCAD shocks** come from a fourth stream. CAD rates = 0.6 × the Treasury move plus
  their own moves (about 4bp a day, 7bp stressed). USDCAD moves about 0.28% a day (0.44% stressed), rises
  with US 2Y yields and falls when EURUSD rises (correlation about −0.5: a broad USD move).
* **Equity shocks** come from a fifth stream: return = beta × a market factor + the stock's own move. The
  market factor falls when US 10Y yields rise and has two jumps in the stressed window (−4.0% and +5.5%).
  Daily moves are about 1.4–1.7% (2.4–2.8% stressed); the stocks are 0.37–0.51 correlated, and the CAD
  energy stock also loads −0.6 on USDCAD (oil up: stock up and CAD up).
* **Implied-vol shocks** come from a sixth stream (SEED+6): vol move = loading × (−leverage × the stock's % return
  + a common vol factor) + a small own move. Leverage 0.35 vol points per 1% (0.50 stressed), loadings 1.5 / 1.25 /
  1.0 / 0.8 / 0.6 from 1M to 2Y, so short-dated vols move most. The 6M vol moves about 0.8 points a day (1.8
  stressed) and is −0.72 correlated with its stock (−0.82 stressed); two vol jumps sit on the equity jump days.
* **STRESS_HYPO:** 22 hypothetical shocks:
  * parallel ±10/25/15/30, ±100 and +200bp (all four curves, FX, equities and vols unchanged)
  * a +300bp shock beyond the grid on purpose
  * bear steepener, bull flattener, a 2s10s twist and a belly hump
  * HYP_013: SOFR +25bp with Treasury unchanged (pure basis stress)
  * HYP_014: EURUSD −10%; HYP_015: EURUSD +25% (beyond the ±20% FX grid on purpose)
  * HYP_016: EUR rates −50bp, USD unchanged
  * HYP_017: USDCAD +10% (CAD weaker)
  * HYP_018: all stocks −30% (beyond the ±20% grid on purpose)
  * HYP_019: all stocks −10% with USDCAD +5% (shows the equity × FX cross term)
  * HYP_020: all stocks −20% with every vol +15 points (a crash with a vol spike: the stock × vol cross term)
  * HYP_021: every vol +10 points, stocks unchanged
  * HYP_022: all stocks +5% with every vol −5 points (a calm rally)

## Reference data (`data/source/reference/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `yield_curves.csv` | 44 | business_date, curve_id, tenor_label | `USD_TSY`, `USD_SOFR`, `EUR_ESTR` and `CAD_CORRA` continuously compounded zero curves, linear on zero rates |
| `fx_spot_rates.csv` | 2 | business_date, currency_pair | FX spot per pair: EURUSD = 1.1580 USD per EUR, USDCAD = 1.3950 CAD per USD |
| `equity_vol_surfaces.csv` | 15 | business_date, equity_id, tenor_label | ATM implied vol term structure per stock (`vol_surface_id` = `<equity_id>_VOL`, tenors 1M/3M/6M/1Y/2Y, decimal vols, `vol_type` ATM): DEMO_TECH_US 34.0 → 29.5%, DEMO_BANK_US 27.0 → 24.5%, DEMO_ENERGY_CA 31.0 → 27.5% |
| `equity_prices.csv` | 3 | business_date, equity_id | Share price and its currency: DEMO_TECH_US 182.40 USD, DEMO_BANK_US 74.15 USD, DEMO_ENERGY_CA 48.60 CAD |
| `holiday_calendars.csv` | 198 | calendar_id, holiday_date | `USNY`: US federal holidays 2020–2037, weekend-observed |
| `rate_fixings.csv` | 122 | index_id, fixing_date | Published `USD_SOFR_3M` fixings, every USNY business day from 2026-06-01 to 2026-11-24. The FRNs' current coupons use the 2026-09-11 (POS-0004) and 2026-10-16 (POS-0005) fixings; the swaps use 2026-09-11 (POS-0006) and 2026-11-18 (POS-0007) |
| `rf_name_mapping.csv` | 64 | source_system, source_risk_factor | Governed mapping from FO risk-factor names to engine `rf_id` (`EURUSD.SPOT` → `FX.EURUSD.SPOT`, `DEMO_TECH_US.SPOT` → `EQ.DEMO_TECH_US.SPOT`, `DEMO_TECH_US.VOL.6M` → `EQ.DEMO_TECH_US.VOL.6M`, ...) |

## Lineage columns added at ingestion

`_source_system`, `_source_object`, `_load_ts`, plus `run_id` on every warehouse table.
`run_metadata.json` records the SHA-256 of every source file.
