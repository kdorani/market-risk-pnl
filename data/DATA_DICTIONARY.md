# Sample data dictionary

All files are **synthetic**, generated deterministically by `data/generate_sample_data.py`
(seed 20261124). Business date: **2026-11-24**. Schemas and primary keys are enforced by
`src/pnl_engine/schemas.py`.

## Position data (`data/source/position_data/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `positions.csv` | 8 | business_date, position_id | One row per trade: book, desk, product type, instrument, currency, **signed notional** (bonds: + long / − short; swaps: + receive fixed / − pay fixed) |
| `bond_terms.csv` | 3 | business_date, instrument_id | Static fixed-rate bond terms: issue and maturity dates, coupon, frequency, day count, business-day convention, calendar, discount curve |
| `frn_terms.csv` | 2 | business_date, instrument_id | Static FRN terms: issue and maturity dates, index, spread (bp), reset frequency, fixing lag (business days), day count, business-day convention, calendar, **projection curve** and **discount curve** |
| `swap_terms.csv` | 3 | business_date, instrument_id | Swap terms (one row per swap trade): effective and maturity dates, fixed rate, fixed frequency and day count, floating index, spread, reset frequency, fixing lag, floating day count, business-day convention, calendar, projection and discount curve |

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

## Sensitivities data (`data/source/sensitivities_data/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `frtb_sensitivities.csv` | 47 | business_date, position_id, risk_class, risk_type, bucket, risk_factor, vertex | FRTB SA **GIRR delta** per curve (`risk_factor` = `USD_TSY` or `USD_SOFR`) and FRTB vertex (MAR21.8 vertices; MAR21.19 definition: forward 1bp bump of that curve only ÷ 0.0001, so **USD per unit of rate**). Only non-zero vertices are sent. POS-0005 has one set per curve; the swaps only have SOFR rows |
| `fo_sensitivities.csv` | 110 | business_date, position_id, risk_factor_name, sensitivity_type | Front-office **DV01** (USD/bp, positive = loss) and **GAMMA** (USD/bp²) per curve bucket, under FO risk-factor names such as `USD.TSY.ZERO.5Y` and `USD.SOFR.ZERO.2Y`. **POS-0002 / 1Y DV01 is deliberately 3% stale** so the reconciliation has a break to find |

## Shocks data (`data/source/shocks_data/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `risk_factors.csv` | 22 | rf_id | Scenario risk factors `IR.USD.TSY.ZERO.{1M…30Y}` and `IR.USD.SOFR.ZERO.{1M…30Y}` with shock type (ABSOLUTE) and unit (BP) |
| `scenario_sets.csv` | 3 | business_date, scenario_set | Set metadata: window, horizon, number of scenarios, data origin |
| `scenario_shocks.csv` | 11,506 | business_date, scenario_set, scenario_id, rf_id | Long format, one row per scenario × risk factor (523 × 22) |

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
* **STRESS_HYPO:** 13 hypothetical shocks:
  * parallel ±10/25/15/30, ±100 and +200bp (both curves)
  * a +300bp shock beyond the grid on purpose
  * bear steepener, bull flattener, a 2s10s twist and a belly hump
  * HYP_013: SOFR +25bp with Treasury unchanged (pure basis stress)

## Reference data (`data/source/reference/`)

| File | Rows | Key | Content |
|---|---|---|---|
| `yield_curves.csv` | 22 | business_date, curve_id, tenor_label | `USD_TSY` and `USD_SOFR` continuously compounded zero curves, linear on zero rates |
| `holiday_calendars.csv` | 198 | calendar_id, holiday_date | `USNY`: US federal holidays 2020–2037, weekend-observed |
| `rate_fixings.csv` | 122 | index_id, fixing_date | Published `USD_SOFR_3M` fixings, every USNY business day from 2026-06-01 to 2026-11-24. The FRNs' current coupons use the 2026-09-11 (POS-0004) and 2026-10-16 (POS-0005) fixings; the swaps use 2026-09-11 (POS-0006) and 2026-11-18 (POS-0007) |
| `rf_name_mapping.csv` | 22 | source_system, source_risk_factor | Governed mapping from FO risk-factor names to engine `rf_id` |

## Lineage columns added at ingestion

`_source_system`, `_source_object`, `_load_ts`, plus `run_id` on every warehouse table.
`run_metadata.json` records the SHA-256 of every source file.
