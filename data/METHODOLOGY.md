# Methodology

Notation: `V` = position PV (dirty, position currency); `s` = scenario; `x_{s,i}` = shock of risk
factor `i` in scenario `s` in canonical units (bp for rates, decimal relative move for an FX spot);
`PnL_s = V(shocked market_s) − V(base market)`.

## 1. Curve and bond pricing

**Curve.** Continuously compounded zero rates `z(t)` at pillars `t_1..t_n` (1M…30Y), linear in
`t`, flat outside the pillar range. Time is ACT/365F from the business date.

All interpolation goes through one weight matrix `W(grid, x)` with `f(x) = Wᵀ f(grid)`
(`curves.linear_interp_weights`). The same weights shift the curve: a shock vector `x_s` on the
pillars becomes `Δz_s(t) = Wᵀ x_s` at each cash-flow time. Because `W` is linear, a shocked curve
is exactly the interpolation of the shocked pillars.

**Bond.** The schedule is generated backward from maturity (12/frequency months, end-of-month
rule taken from maturity, short first stub at the issue date). Pay dates are adjusted FOLLOWING
on the bond's holiday calendar; accrual uses the unadjusted dates. Coupons follow ACT/ACT ICMA,
so a regular period pays exactly `c/f`. A cash flow counts if its pay date is after the business date.

```
V      = Σ_j CF_j · exp(−z(t_j) · t_j)                    (dirty)
V_s    = Σ_j CF_j · exp(−(z(t_j) + Δz_s(t_j)) · t_j)       (all scenarios in one matrix product)
AI     = N · c/f · days(last coupon, business date) / days(period)
clean  = V − AI
```

**Floating-rate bond (FRN).** Quarterly schedule generated backward from maturity, accrual
dates adjusted MODIFIED_FOLLOWING, ACT/360 accrual factor `τ_j`. Each coupon is fixed in advance
on the fixing date `f_j` = period start − 2 USNY business days. Two curves are used: the
**projection curve** `P` for forward rates and the **discount curve** `D` for discounting.

```
rate_j = fixing(f_j)                                  if f_j ≤ business date (published, from rate_fixings)
       = F_j = (DF_P(t_s,j) / DF_P(t_e,j) − 1) / τ_j    otherwise (simply compounded forward)
CF_j   = N · (rate_j + spread) · τ_j  (+ N at maturity)
V      = Σ_j CF_j · DF_D(t_pay,j)
AI     = N · (fixing + spread) · ACT/360(period start, business date)
```

`N·F_j·τ_j = N·(DF_P(t_s)/DF_P(t_e) − 1)`, so when `P = D`, the spread is zero and pay dates
equal accrual end dates, the coupons telescope and `V = N·DF(next period start)`: a floater is at
par on its reset date (`tests/test_floating_rate_bond.py::test_par_identity_zero_spread_same_curve`).
Two consequences for risk:

* **Single-curve FRN** (POS-0004): rate risk comes only from the already-fixed current coupon
  (discounted to the next reset) and the spread annuity, so the delta is small (about −135/bp on 15M).
* **Two-curve FRN** (POS-0005, SOFR projection, Treasury discount): forwards rise with SOFR and
  discount factors fall with Treasury. The two curve deltas are large and opposite (−1,354 vs
  +1,482/bp on −8M), so the position is mainly a SOFR/Treasury **basis** position.

**Interest rate swap.** Fixed leg against a floating leg on term SOFR 3M, no notional exchange.
The signed notional N gives the direction (+ receive fixed, − pay fixed). Both schedules are
generated backward from maturity; accrual and pay dates are adjusted MODIFIED_FOLLOWING.

```
fixed leg:     + N · K · τ_i                          (30/360, semi-annual)
floating leg:  − N · (rate_j + spread) · τ_j          (ACT/360, quarterly; rate_j = fixing or forward as for the FRN)
V        = Σ_i N K τ_i DF_D(t_i)  −  Σ_j N (rate_j + s) τ_j DF_D(t_j)
annuity  = Σ_i τ_i DF_D(t_i)
par rate = −PV(floating leg) / (N · annuity)          so  V = N · (K − par) · annuity
accrued  = N K τ(fixed start, today) − N (fixing + s) τ(float start, today)
```

With one curve and no spread the floating coupons telescope:
`PV(floating leg) = −N · [(1 + c₀τ₀) · DF(next reset) − DF(maturity)]`. A seasoned receiver swap
therefore has risk at the next reset (1M pillar here, positive delta) and at maturity (3Y/5Y),
and exactly zero delta at pillars that only the forwards touch (3M for POS-0006). Economically a
receiver swap is a long fixed-rate bond financed by a short FRN.

**FX forward.** Buy (N > 0) or sell (N < 0) N units of the base currency (EUR in EURUSD, USD in USDCAD)
against the quote currency at the contract rate K on the delivery date T. S = spot (quote per 1 base)
from `fx_spot_rates`. The formulas below give the PV in the quote currency (EURUSD case: USD).

```
DF_b = DF_EUR_ESTR(T),  DF_q = DF_USD_SOFR(T)
F    = S · DF_b / DF_q                              (covered interest parity: the at-market forward)
V    = N · (S · DF_b − K · DF_q)  =  N · DF_q · (F − K)
V_s  = N · (S (1 + r_s) · DF_b,s − K · DF_q,s)      (r_s = relative spot shock, decimal)
FX delta  ∂V/∂r = N · S · DF_b      (per unit relative move; per 1% = × 0.01); FX gamma = 0
rate deltas: EUR curve ≈ −N S DF_b T · 1bp,  USD curve ≈ +N K DF_q T · 1bp
```

**Position currency = base currency (USDCAD reported in USD).** The quote-currency PV is converted
at the spot, so in a scenario at the shocked spot:

```
V    = PV_quote / S = N · (DF_USD − K · DF_CAD / S)
V_s  = N · (DF_USD,s − K · DF_CAD,s / (S (1 + r_s)))
FX delta  = N · K · DF_CAD / S,   FX gamma = −2 · N · K · DF_CAD / S     (per unit relative move)
```

The PV is convex in the spot (1 / (1 + r)), so second-order Taylor leaves a third-order error and the
FRTB forward-bump delta differs from the central delta by γ · 0.01 / 2 (1% for POS-0011).

Each leg is a zero-coupon bond in its own currency, so a parallel move of both curves nearly
cancels and the rate risk is the EUR–USD differential at T. The only non-linearity in r is the
**cross term** with the base curve: `N S r (DF_b,s − DF_b)`. Simplifications: the spot lag (T+2)
is ignored (both DFs are read from the business date) and no cross-currency basis is applied.

**Equity (cash).** Q = signed number of shares (+ long, − short), S = share price in its trading
currency (`equity_prices`), X = FX spot converting it to USD (only for a foreign stock).

```
V    = Q · S                               (stock trades in USD)
V    = Q · S / X                           (pair quoted USD<ccy>, e.g. USDCAD for a CAD stock)
V_s  = Q · S (1 + a_s) / (X (1 + b_s))     (a_s, b_s = relative equity and FX shocks, decimal)
equity delta ∂V/∂a = V, equity gamma = 0
FX delta ∂V/∂b ≈ −V,  FX gamma = +2V,  cross-gamma ∂²V/∂a∂b = −V   (CAD stock reported in USD)
```

A domestic stock is exactly linear in its price, so every method reproduces full revaluation. A
foreign stock adds FX risk, FX gamma and an equity × FX cross-gamma. No feed carries the cross-gamma,
so Taylor and the ladders miss it: a −10% price move with USDCAD +5% has a cross term of +19,908 on
POS-0014. Dividends, repo / stock-borrow cost and corporate actions are ignored.

**European equity option (Black-Scholes).** Q = signed number of contracts × multiplier (100), K = strike,
T = (expiry − today) / 365, DF = e^(−r(T) T) on the price currency's OIS curve, σ = σ(T) the ATM implied
vol at expiry (vol term structure from `equity_vol_surfaces`, linear in T between pillars, flat outside),
no dividends so F = S / DF:

```
d1 = (ln(F / K) + σ² T / 2) / (σ √T),   d2 = d1 − σ √T
call = S N(d1) − K DF N(d2),   put = K DF N(−d2) − S N(−d1)        (per share)
V    = Q × price  (converted at the shocked FX spot for the CAD stock, as for the cash equity)
V_s  = Q × BS( S (1 + a_s), K, T, max(σ + v_s × 1e-4, 1e-4), e^(−(r + r_s × 1e-4) T) )
```

`a_s` is the stock's relative shock, `v_s` the implied-vol shock at T in bp of vol (the vol pillars'
shocks interpolated to T with the same weights as σ), `r_s` the rate shock at T in bp. Greeks of the whole
position (price currency):

| greek | formula | POS-0015 (long 400 calls) |
|---|---|---|
| delta (per unit relative move) | Q N(d1) S (call), Q (N(d1) − 1) S (put) | 3.74M (37,429 per 1%) |
| gamma (per unit²) | Q S φ(d1) / (σ √T) | 12.54M (1,254 per (1%)²) |
| vega (per vol point) | Q S φ(d1) √T / 100 | 21,855 |
| volga (per vol point²) | vega × d1 d2 / σ / 100 | −4.6 |
| vanna (per unit relative × vol point) | −Q S φ(d1) d2 / σ / 100 | 18,776 |
| rho (per bp) | Q K T DF N(d2) × 1e-4 (call) | 177 |

**Vanna** is a cross-gamma between two risk factors (stock and vol), so neither feed carries it and a
diagonal Taylor expansion and the ladders miss it; the stock × vol grid captures it. Because stocks and
their vols move in opposite directions (the leverage effect), the vanna term is usually negative on a
long call's loss days. Simplifications: European exercise, ATM vol for every strike (no smile, no
sticky-strike / sticky-delta modelling), no dividends or borrow cost, and an instantaneous shock (no theta
over the 1-day horizon). Shocked vols are floored at 1e-4 (0.01 vol point).

Shocks are applied per curve: each curve's pillars have their own scenario risk factors
(`IR.USD.TSY.ZERO.*`, `IR.USD.SOFR.ZERO.*`, `IR.EUR.ESTR.ZERO.*`, `IR.CAD.CORRA.ZERO.*`), so a scenario
moves `P` and `D` independently. FX spots (`FX.EURUSD.SPOT`, `FX.USDCAD.SPOT`) and share prices (`EQ.<equity_id>.SPOT`) are **relative** risk factors: the source quotes the move
in percent (`RELATIVE/PCT`), and step 05 converts it to a decimal return (× 0.01). Implied vols
(`EQ.<equity_id>.VOL.<tenor>`, 1M…2Y) are **absolute** risk factors on a vol curve (`curve_id` =
`<equity_id>_VOL`): the source quotes vol points (`ABSOLUTE/PCT`), and step 05 converts them to bp of
vol (× 100), the same factor that turns a rate in percent into bp.

## 2. Sensitivities and their conventions

| | Definition | Basis |
|---|---|---|
| Engine delta | `(V(+1bp) − V(−1bp)) / 2` per pillar; FX / equity spot: `(V(+1%) − V(−1%)) / 0.02` | curve pillars, FX and equity spots (= scenario risk factors) |
| Engine gamma | `V(+1bp) − 2V + V(−1bp)` per bp²; FX / equity spot: `(V(+1%) − 2V + V(−1%)) / 0.01²` | curve pillars, FX and equity spots |
| FRTB GIRR delta (MAR21.19) | `(V(r_k + 0.0001) − V(r_k)) / 0.0001` | FRTB vertices 0.25Y…30Y of **one curve at a time** (triangular bump on the vertex grid); a two-curve FRN gets one set per curve |
| FRTB FX delta (MAR21.24) | `(V(1.01 · S) − V(S)) / 0.01` | one per currency pair (`risk_class` FX, `bucket` = the non-USD currency: EUR for EURUSD, CAD for USDCAD; `vertex` SPOT). Measured on the pair as quoted |
| FRTB equity delta (MAR21.21) | `(V(1.01 · S) − V(S)) / 0.01` | one per issuer (`risk_class` EQ, `bucket` = MAR21.72 bucket 1–13, `risk_factor` = equity_id, `vertex` SPOT); repo risk factors not produced |
| FO DV01 | `−(V(+1bp) − V(−1bp)) / 2` (positive = loss) | FO buckets (FO names, mapped via Reference) |
| FO gamma | diagonal key-rate gamma per bp² | FO buckets |
| FRTB equity vega (MAR21.25) | `vega × σ`, vega = `(V(σ_k + 1bp) − V(σ_k)) / 1bp` per vertex k (triangular basis on the vertex grid), σ = the option's implied vol | option-maturity vertices 0.5Y, 1Y, 3Y, 5Y, 10Y (MAR21.12); `risk_class` EQ, `risk_type` VEGA, same bucket and risk_factor as the delta |
| FO FX / equity delta and gamma | per 1% spot move / per (1%)² | FO names `EURUSD.SPOT`, `USDCAD.SPOT`, `<equity_id>.SPOT` |
| FO vega / volga | per vol point / per (vol point)² | FO names `<equity_id>.VOL.<tenor>` |

Canonicalisation (`frtb.SENSITIVITY_CONVENTIONS`): FRTB GIRR × 1e-4, FO DV01 × −1, FO gamma × 1,
FRTB FX and equity delta × 1, FO FX and equity delta × 100, FO FX and equity gamma × 1e4, FO vega × 0.01,
FO volga × 1e-4, and FRTB vega × 1e-4 **÷ σ**. FRTB vega is the only conversion that needs market data: the
engine divides by the option's implied vol at expiry (`scaling_vol_fn` → `VOL_SCALED_SENSITIVITIES`); without
it the canonical value is null and the reconciliation reports the row as missing. The canonical unit always
follows the risk factor's canonical shock unit, so `PnL ≈ δ · x` holds for rates (per bp × bp), vols (per bp
of vol × bp of vol) and spots (per unit × decimal return) alike. An unknown `(source, type, unit)` combination fails data-quality checks
rather than being guessed.

**Reconciliation (step 06).** The FRTB feed is compared with engine vertex deltas (same basis, same forward
bump; FRTB FX and equity deltas with an engine forward 1% bump; FRTB vegas, divided by σ, with an engine forward
1bp-of-vol bump per vega vertex). FO is compared with engine pillar deltas and
gammas. Tolerance = max(USD 0.50 per canonical unit, 1% of the engine value). Small differences come from rounding and from forward vs central
differences (about γ/2 per bp).

## 3. Risk-factor mapping

* **Curve pillar → scenario risk factor:** interpolation weights (identity here because the pillars coincide).
* **Position → risk factors:** the pillars with a non-zero weight for any of the position's cash-flow times.
* **Sensitivity risk factor → scenario risk factor:**
  * FRTB vertex `v` on curve `c` maps to the scenario risk factors of curve `c` with weights `W(scenario tenors, v)`. For example, a 15Y vertex would get 0.5 × 10Y + 0.5 × 20Y; 5Y maps one-to-one.
  * FRTB FX delta on pair `p` maps one-to-one to `FX.p.SPOT` (rule `FX_SPOT_PAIR`).
  * FRTB equity delta on issuer `e` maps one-to-one to `EQ.e.SPOT` (rule `EQ_SPOT_ISSUER`).
  * FRTB equity vega on issuer `e` and vertex k maps to the pillars of `e`'s vol curve with linear weights
    in time (rules `EQ_VOL_EXACT_TENOR` / `EQ_VOL_TENOR_INTERPOLATION`): 0.5Y → 6M, 1Y → 1Y, 3Y/5Y/10Y → 2Y
    (flat). An option shorter than 0.5Y has all its vega on the 0.5Y vertex, so Taylor shocks it with the 6M
    vol although it moves with the 1M vol (POS-0018).
  * FO names map through the governed `rf_name_mapping` table. An unmapped name stops the run.

## 4. The four PnL methods

### 4.1 Full revaluation
`PnL_s = V_s − V`. This is the benchmark. It costs one pricing per scenario and position, done
as one vectorised NumPy product per position.

### 4.2 Taylor (sensitivity-based)
```
PnL_s ≈ Σ_k δ_k · x̃_{s,k}  +  ½ Σ_b γ_b · x̂_{s,b}²
x̃_{s,k} = Σ_i w_{k,i} x_{s,i}      (scenario shocks mapped to FRTB vertex k)
x̂_{s,b} = Σ_i w_{b,i} x_{s,i}      (scenario shocks mapped to FO bucket b)
```
It runs as a Spark join and aggregation. Known error sources:

* **Third and higher order terms:** small for bonds, large for options: a short 1-month call (POS-0018)
  has a gamma that changes fast with the stock, so on the −30% crash Taylor shows a 437k loss where the real
  PnL is a 106k gain (a short call can at most earn its premium); its VaR is +10.8% in Taylor.
* **Forward-bump deltas:** FRTB equity delta is `δ + γ × 0.01 / 2` (+1.7% for POS-0015), so Taylor's delta
  term is biased by the gamma on every scenario.
* **Vanna (stock × vol cross-gamma):** ignored. On HYP_020 (stock −20%, vol +15 points) it is −123k for
  POS-0015.
* **Cross-gammas `γ_{ij}`:** ignored with a diagonal gamma. A cash flow between two pillars has
  `∂²V/∂z_i∂z_j ≠ 0`. On a +200bp parallel shift of the 2036 bond this costs about USD 9k.
* **Basis mismatch:** FRTB has no 7Y vertex, so a scenario whose 7Y shock is not linear
  between 5Y and 10Y is mis-measured. This causes the +2.4% VaR difference on the 2036 bond.
  The same effect at the short end hits the single-curve FRN: its main exposure is the current
  coupon paid in about 3 weeks (1M pillar), while the first FRTB vertex is 3M (+4.5% VaR).
* **Mapping errors grow in hedged books:** the 10Y payer swap (POS-0007) has +1,670 per bp at
  7Y, reported on the 5Y and 10Y vertices. Inside the swap book, whose exposures largely cancel,
  that one term explains almost all of Taylor's −4.1% VaR gap (correlation 0.99 with the error).
* **Cross-curve gamma:** for the two-curve FRN, `∂²V/∂z_P∂z_D ≠ 0` (a higher forward is
  discounted at a lower DF). On +200bp on both curves Taylor gives +18.2k against +25.5k.
  `tests/test_methods.py::test_vertex_basis_mapping_error_for_kinked_shock` shows it in isolation.

### 4.3 Grid
Pre-computed once: `G(u) = V(all exposed RFs shifted by u) − V` at nodes `u ∈ {−250…+250}` bp.
A scenario's coordinate is its DV01-weighted average shock:
```
u_s = Σ_i w_i x_{s,i},   w_i = δ_i / Σ_j δ_j        (equal weights if Σδ ≈ 0)
PnL_s ≈ interp(G, u_s)
```

**One axis per curve.** An instrument that depends on two curves (the two-curve FRN) gets a 2-D
grid, `G(u, v) = V(curve-1 RFs + u, curve-2 RFs + v) − V` on the node × node lattice (23 × 23 =
529 revaluations). Coordinates are computed per curve, with weights normalised within each
curve, and the PnL is interpolated bilinearly (`interp2_with_flag`). Two reasons:

* With one combined axis, the weights `δ_i / Σδ` blow up when the curve deltas nearly cancel
  (Σδ ≈ +128 against ±1,400 per curve), and a basis move cannot be represented at all.
* The 2-D grid contains the cross-curve convexity, so it is exact on any pair of parallel curve
  moves that falls on the nodes.

Single-curve instruments keep the 1-D grid, so their results do not change.

**FX spot axis (3-D grid).** A risk factor with `RELATIVE` shocks gets its own axis named
`RELATIVE_SHIFT:<rf_id>` with relative nodes (`grid.relative_nodes`, −20%…+20%), and its coordinate
is simply its own shock. An FX forward therefore has a 3-D grid, spot × EUR curve × USD curve
(17 × 23 × 23 = 8,993 revaluations; spot × USD curve × CAD curve for USDCAD), interpolated trilinearly (`interpn_with_flag`: a weighted sum
of the 8 corners of the cell). It contains the spot × rate cross term, which no ladder or diagonal
Taylor sees: spot −10% with EUR −100bp gives −1,087,980 on POS-0009, against −1,081,558 for the sum
of the two single moves. Grid sizes grow as `n^axes`, so three axes is the limit (`MAX_GRID_AXES`).
Equities use the same relative axes: a US stock has a 1-D grid on its price, the CAD stock a 2-D
grid, price × USDCAD (17 × 17), interpolated bilinearly. Bilinear interpolation reproduces the
equity × FX cross term exactly; what remains is the chord error of the curved USDCAD axis.

**Implied-vol axis (equity options).** An option's vol pillars share one parallel-shift axis on the vol
curve, `PARALLEL_SHIFT_BP:<equity_id>_VOL`, with its own nodes (`grid.vol_nodes_bp`, −1500…+1500bp of vol =
±15 vol points); the coordinate is the vega-weighted average vol shock. For one option the vega of each
pillar is proportional to its interpolation weight at T, so the coordinate is exactly the vol shift at
expiry (the same holds for its discount-curve axis): the grid loses nothing by compressing the vol curve,
and its only error is interpolation. A US option therefore has a 3-D grid, stock × vol × discount curve
(17 × 17 × 23 = 6,647 revaluations), which contains vanna.

**Axis budget.** At most three axes (`MAX_GRID_AXES`). `limit_grid_axes` keeps every spot and vol axis and
fills the remaining places with the curve axes of largest absolute delta; dropped axes are ignored by the
grid. Only the option on the CAD stock is affected: stock × USDCAD × vol, without the CAD curve (rho about
86 USD per bp).

* **First order is preserved:** `(Σδ) · u_s = Σ δ_i x_{s,i}`.
* **Parallel convexity is exact:** it comes from the revaluations.
* **Curve shape is compressed into one number.** That is visible on twist scenarios.
* **Linear interpolation adds a chord error** of about `G'' h² / 8` for node spacing `h`, which is
  why the nodes are dense near zero (5–10bp).
* **Points outside the node range are extrapolated linearly and flagged** (policy `LINEAR_FLAG`;
  `ERROR` and `FLAT_FLAG` are also available). Linear extrapolation of a convex profile overstates
  losses.

### 4.4 Ladder
Pre-computed once per risk factor `i`: `L_i(u) = V(RF i shifted by u, all others at base) − V`.
```
PnL_s ≈ Σ_i interp(L_i, x_{s,i})
```
It captures each factor's own non-linearity exactly at the nodes. It misses interactions between
factors (cross-gamma), so on large parallel moves it diverges like diagonal-gamma Taylor. The
two-curve FRN shows this most clearly, because its main convexity is the SOFR × Treasury cross
term, which no single-factor ladder sees. FX spot ladders use relative shifts
(`ladder.relative_shifts`); for an FX forward the spot ladder is an exact straight line, so even a
+25% move beyond the last node is extrapolated exactly. For the USDCAD forward (convex in the spot)
the 1% node spacing leaves a chord error of up to γ h² / 8 ≈ 196 USD between nodes. Implied-vol ladders use
the vol shifts (`ladder.vol_shifts_bp`); they capture vega and volga but not vanna, so a ladder understates a
long call's loss on days when the stock falls and the vol rises (−2.2% VaR for POS-0015).

## 5. Risk measures

* **Aggregation:** vectors are summed scenario by scenario at POSITION, BOOK, DESK and PORTFOLIO
  level. VaR is computed on the summed vector and never by adding VaRs.
* **VaR (historical simulation, KTH_WORST):** the k-th largest loss with `k = ⌈N(1−α)⌉`. For
  α = 99% that is the 3rd worst of 260 (VaR) or of 250 (SVaR). `NUMPY_LINEAR` uses an
  interpolated quantile instead.
* **ES 97.5%:** the mean of the `⌈N · 2.5%⌉` worst outcomes (7 of 260).
* **10-day VaR:** √10 × 1-day, for reporting only. Overlapping 10-day shocks are a planned option.
* **Method accuracy (step 10):** mean and max absolute difference vs full revaluation, VaR
  difference, Spearman correlation and the two-sample KS statistic. Zones use the FRTB PLA
  thresholds (green when Spearman ≥ 0.80 and KS ≤ 0.09; red when Spearman < 0.70 or KS > 0.12).
  This is an analogy only: the real PLA test compares front-office hypothetical PnL with
  risk-theoretical PnL over 250 days.
