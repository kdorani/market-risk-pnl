"""European equity option (listed call or put on a single stock), priced with Black-Scholes.

Sign convention: ``notional`` is the signed NUMBER OF CONTRACTS: + long (you bought the option
and paid the premium), - short (you sold it and received the premium). One contract is on
``contract_multiplier`` shares (100 for a standard listed option), so the position holds

    Q = notional * contract_multiplier       options on single shares (signed)

Black-Scholes with no dividends (q = 0), per share, in the stock's trading currency:

    DF = exp(-r T)                            r = zero rate of the discount curve at expiry T
    F  = S / DF                               forward price of the stock
    d1 = (ln(F / K) + sigma^2 T / 2) / (sigma sqrt(T)),   d2 = d1 - sigma sqrt(T)
    call = DF (F N(d1) - K N(d2)) = S N(d1) - K DF N(d2)
    put  = DF (K N(-d2) - F N(-d1)) = K DF N(-d2) - S N(-d1)

    PV (price currency)    = Q * option price
    PV (position currency) = converted at the shocked FX spot exactly like a cash equity
                             (divide by USDCAD for a TSX stock reported in USD)

* S     = equity spot price (reference table equity_prices), shocked RELATIVE: S (1 + r_eq)
* sigma = ATM implied vol at expiry (reference table equity_vol_surfaces, linear in time, flat
          outside the pillars), shocked ABSOLUTE in bp of vol: sigma + x * 0.0001
          (1 vol point = 0.01 = 100bp of vol). Floored at VOL_FLOOR so a large down-shock cannot
          make it negative.
* r     = zero rate at expiry on the discount curve, shocked ABSOLUTE in bp

Risk: four kinds of risk factor - the stock price (delta, gamma), the implied vol at expiry (vega,
volga), the stock x vol interaction (vanna: a cross-gamma that a diagonal Taylor expansion and
ladders miss), and the discount rate (rho, small). A CAD stock adds the USDCAD spot.

Simplifications (documented): European exercise only (no early exercise), no dividends or
borrow cost, a single ATM vol per expiry (no smile or skew: every strike uses the ATM vol), and
an instantaneous shock (no time decay / theta over the 1-day horizon).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import numpy as np

from ..curves import BP, MarketState, ScenarioShocks, linear_interp_weights
from .base import Instrument

VOL_FLOOR = 1e-4  # decimal: 0.01 vol point. Shocked vols below this are floored
_ERF = np.frompyfunc(math.erf, 1, 1)


def norm_cdf(x) -> np.ndarray:
    """Standard normal cumulative distribution N(x) (exact, via math.erf)."""
    x = np.asarray(x, dtype=float)
    return 0.5 * (1.0 + np.asarray(_ERF(x / math.sqrt(2.0)), dtype=float))


def norm_pdf(x) -> np.ndarray:
    x = np.asarray(x, dtype=float)
    return np.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def black_scholes(spot, strike, t, vol, df, is_call: bool) -> np.ndarray:
    """Black-Scholes price per share (q = 0); every argument except ``is_call`` may be an array."""
    spot, vol, df = (np.asarray(a, dtype=float) for a in (spot, vol, df))
    fwd = spot / df
    sd = vol * math.sqrt(t)
    d1 = (np.log(fwd / strike) + 0.5 * sd * sd) / sd
    d2 = d1 - sd
    if is_call:
        return df * (fwd * norm_cdf(d1) - strike * norm_cdf(d2))
    return df * (strike * norm_cdf(-d2) - fwd * norm_cdf(-d1))


@dataclass
class EquityOption(Instrument):
    product_type: ClassVar[str] = "EQUITY_OPTION"

    position_id: str
    trade_id: str
    instrument_id: str
    currency: str  # position / reporting currency (USD)
    notional: float  # signed number of contracts: + long, - short
    equity_id: str  # underlying stock, e.g. DEMO_TECH_US
    option_type: str  # CALL or PUT
    strike: float  # in the price currency, per share
    expiry_date: date
    contract_multiplier: float  # shares per contract (100)
    price_currency: str  # currency the stock (and the option) trades in
    discount_curve_id: str  # OIS curve of the price currency (USD_SOFR, CAD_CORRA)
    exercise_style: str = "EUROPEAN"
    fx_pair: str | None = None  # pair converting price ccy -> position ccy (None if they are equal)
    frtb_bucket: str | None = None  # FRTB SA equity bucket of the underlying (MAR21.72)

    def __post_init__(self) -> None:
        if isinstance(self.fx_pair, float):  # NaN from a CSV / pandas row
            self.fx_pair = None
        self.option_type = str(self.option_type).upper()
        if self.option_type not in ("CALL", "PUT"):
            raise ValueError(f"{self.position_id}: option_type must be CALL or PUT, got {self.option_type!r}")
        if str(self.exercise_style).upper() != "EUROPEAN":
            raise ValueError(f"{self.position_id}: only EUROPEAN exercise is implemented")
        if self.strike <= 0 or self.contract_multiplier <= 0:
            raise ValueError(f"{self.position_id}: strike and contract multiplier must be positive")
        if self.price_currency == self.currency:
            if self.fx_pair:
                raise ValueError(f"{self.position_id}: no FX pair needed for a {self.currency} underlying")
        elif self.fx_pair not in (self.currency + self.price_currency, self.price_currency + self.currency):
            raise ValueError(f"{self.position_id}: fx_pair must convert {self.price_currency} to "
                             f"{self.currency}, got {self.fx_pair!r}")

    # ------------------------------------------------------------------ static helpers
    @property
    def is_call(self) -> bool:
        return self.option_type == "CALL"

    @property
    def direction(self) -> str:
        return f"{'LONG' if self.notional > 0 else 'SHORT'}_{self.option_type}"

    @property
    def quantity(self) -> float:
        """Signed number of options on single shares: contracts x multiplier."""
        return self.notional * self.contract_multiplier

    @property
    def spot_rf(self) -> str:
        return MarketState.equity_spot_rf(self.equity_id)

    @property
    def fx_rf(self) -> str | None:
        return MarketState.fx_spot_rf(self.fx_pair) if self.fx_pair else None

    @property
    def divides_by_fx(self) -> bool:
        """True when the pair is quoted <position ccy><price ccy> (USDCAD): divide by X."""
        return bool(self.fx_pair) and self.fx_pair.startswith(self.currency)

    def curve_ids(self) -> list[str]:
        return [self.discount_curve_id]

    def time_to_expiry(self, market: MarketState) -> float:
        t = (self.expiry_date - market.valuation_date).days / 365.0
        if t <= 0:
            raise ValueError(f"{self.position_id}: option already expired ({self.expiry_date})")
        return t

    def implied_vol(self, market: MarketState) -> float:
        """ATM implied vol at expiry (decimal), read from the underlying's vol term structure."""
        return float(market.equity_vol(self.equity_id).vol(np.array([self.time_to_expiry(market)]))[0])

    # ------------------------------------------------------------------ pricing core
    def _pv(self, market: MarketState, eq_return, fx_return, rate_shift_bp, vol_shift_bp) -> np.ndarray:
        """PV in the position currency for vectors of (relative stock move, relative FX move,
        discount-rate shift at expiry in bp, implied-vol shift at expiry in bp of vol)."""
        t = self.time_to_expiry(market)
        spot = market.equity_spot(self.equity_id) * (1.0 + np.asarray(eq_return, float))
        z = market.curve(self.discount_curve_id).zero_rate(np.array([t]))[0]
        df = np.exp(-(z + np.asarray(rate_shift_bp, float) * BP) * t)
        vol = np.maximum(self.implied_vol(market) + np.asarray(vol_shift_bp, float) * BP, VOL_FLOOR)
        value = self.quantity * black_scholes(spot, self.strike, t, vol, df, self.is_call)
        if not self.fx_pair:
            return value
        fx = market.fx_spot(self.fx_pair) * (1.0 + np.asarray(fx_return, float))
        return value / fx if self.divides_by_fx else value * fx

    def _at_expiry(self, market: MarketState, tenors: np.ndarray, node_shocks: np.ndarray) -> np.ndarray:
        """Node shocks (n_scen, n_nodes) on a tenor grid -> shift at expiry (n_scen,)."""
        w = linear_interp_weights(np.asarray(tenors, float), [self.time_to_expiry(market)])  # (n_nodes, 1)
        return (np.atleast_2d(node_shocks) @ w)[:, 0]

    def present_value(self, market: MarketState) -> float:
        z = np.zeros(1)
        return float(self._pv(market, z, z, z, z)[0])

    def revalue(self, market: MarketState, shocks: ScenarioShocks) -> np.ndarray:
        eq = shocks.matrix([self.spot_rf])[:, 0]  # canonical: decimal relative move
        fx = shocks.matrix([self.fx_rf])[:, 0] if self.fx_rf else np.zeros_like(eq)
        curve = market.curve(self.discount_curve_id)
        rate = self._at_expiry(market, curve.tenors, market.node_shock_matrix(self.discount_curve_id, shocks))
        vc = market.equity_vol(self.equity_id)
        vol = self._at_expiry(market, vc.tenors, market.vol_node_shock_matrix(self.equity_id, shocks))
        return self._pv(market, eq, fx, rate, vol)

    def pv_with_basis_shifts(self, market: MarketState, basis_tenors: np.ndarray, shifts_bp: np.ndarray,
                             curve_id: str | None = None) -> np.ndarray:
        """PV when the discount curve is shifted by ``shifts_bp`` given on ``basis_tenors``
        (FRTB GIRR vertex bumps); stock, FX and vol unchanged."""
        shifts = np.atleast_2d(shifts_bp)
        zero = np.zeros(shifts.shape[0])
        if curve_id not in (None, self.discount_curve_id):
            return self._pv(market, zero, zero, zero, zero)
        return self._pv(market, zero, zero, self._at_expiry(market, basis_tenors, shifts), zero)

    def pv_with_vol_basis_shifts(self, market: MarketState, basis_tenors: np.ndarray,
                                 shifts_bp: np.ndarray) -> np.ndarray:
        """PV when the implied vol term structure is shifted by ``shifts_bp`` (bp of vol) given on
        ``basis_tenors`` (FRTB vega vertex bumps); everything else unchanged."""
        shifts = np.atleast_2d(shifts_bp)
        zero = np.zeros(shifts.shape[0])
        return self._pv(market, zero, zero, zero, self._at_expiry(market, basis_tenors, shifts))

    def risk_factor_ids(self, market: MarketState) -> list[str]:
        """Stock price first, then the FX spot (foreign stock), the vol pillars and the curve
        pillars that the expiry date interpolates between."""
        out = [self.spot_rf] + ([self.fx_rf] if self.fx_rf else [])
        t = np.array([self.time_to_expiry(market)])
        vc = market.equity_vol(self.equity_id)
        for tenors, (rf_ids, weights) in ((vc.tenors, market.vol_node_rf[self.equity_id]),
                                          (market.curve(self.discount_curve_id).tenors,
                                           market.curve_node_rf[self.discount_curve_id])):
            node_used = linear_interp_weights(tenors, t)[:, 0] > 0
            rf_used = (weights[node_used] != 0).any(axis=0)
            out += [rf for rf, used in zip(rf_ids, rf_used, strict=True) if used and rf not in out]
        return out

    # ------------------------------------------------------------------ reporting
    def forward_price(self, market: MarketState) -> float:
        """F = S / DF(T): the stock's forward price at expiry (no dividends)."""
        t = self.time_to_expiry(market)
        df = float(market.curve(self.discount_curve_id).discount_factor(np.array([t]))[0])
        return market.equity_spot(self.equity_id) / df

    def greeks(self, market: MarketState) -> dict[str, float]:
        """Analytic Black-Scholes greeks for the whole position, in the PRICE currency.

        delta_shares   = Q N(d1) (call) or Q (N(d1) - 1) (put): shares of stock that hedge the option
        cash_delta     = delta_shares x S = dPV / d(relative move), per 100% move
        gamma_rel      = Q S^2 phi(d1) / (S sigma sqrt T) = d2PV / d(rel)^2
        vega_per_volpt = Q S phi(d1) sqrt(T) / 100      (PV change for +1 vol point)
        volga_per_volpt2 = vega d1 d2 / sigma / 100 per vol point^2
        vanna_rel_volpt = d2PV / (d(rel) d(vol pt)) = -Q S phi(d1) d2 / sigma / 100
        theta_per_day  = calendar-day time decay (reported only; the engine shocks are instantaneous)
        """
        t = self.time_to_expiry(market)
        s, k, q = market.equity_spot(self.equity_id), self.strike, self.quantity
        df = float(market.curve(self.discount_curve_id).discount_factor(np.array([t]))[0])
        r = -math.log(df) / t
        vol = self.implied_vol(market)
        sd = vol * math.sqrt(t)
        d1 = (math.log(s / (k * df)) + 0.5 * sd * sd) / sd
        d2 = d1 - sd
        nd1, pd1 = float(norm_cdf(d1)), float(norm_pdf(d1))
        delta = nd1 if self.is_call else nd1 - 1.0
        vega = q * s * pd1 * math.sqrt(t)  # per unit of vol (1.00 = 100 vol points)
        theta_year = (-q * s * pd1 * vol / (2 * math.sqrt(t))
                      + (-1 if self.is_call else 1) * q * r * k * df * float(norm_cdf(d2 if self.is_call else -d2)))
        return {
            "d1": d1, "d2": d2, "implied_vol": vol, "forward": s / df,
            "delta_shares": q * delta, "cash_delta": q * delta * s,
            "gamma_rel": q * s * pd1 / sd,
            "vega_per_volpt": vega / 100.0,
            "volga_per_volpt2": vega * d1 * d2 / vol / 1e4,
            "vanna_rel_volpt": -q * s * pd1 * d2 / vol / 100.0,
            "theta_per_day": theta_year / 365.0,
        }

    def intrinsic_value(self, market: MarketState) -> float:
        """Q x max(S - K, 0) for a call, Q x max(K - S, 0) for a put (price currency)."""
        s = market.equity_spot(self.equity_id)
        return self.quantity * max(s - self.strike if self.is_call else self.strike - s, 0.0)

    def valuation_details(self, market: MarketState) -> dict:
        pv = self.present_value(market)
        nan = float("nan")
        return {
            "dirty_pv": pv, "accrued_interest": 0.0, "clean_pv": pv,  # an option accrues nothing
            "clean_price_per_100": nan, "dirty_price_per_100": nan, "macaulay_duration_years": nan,
            "current_coupon_rate": nan, "n_future_cashflows": 0,
            "final_maturity_years": self.time_to_expiry(market),
            # same idea as a forward: contract level (strike) vs the market level (forward price)
            "fixed_rate": self.strike, "par_rate": self.forward_price(market),
        }
