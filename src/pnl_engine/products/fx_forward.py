"""Outright FX forward (deliverable), e.g. buy EUR 10m / sell USD at 1.1750 for delivery in 6M,
or sell USD 8m / buy CAD at 1.3890.

Sign convention: ``notional`` is the signed amount of the BASE currency (the first currency
of the pair, EUR in EURUSD) from the holder's point of view.
    notional > 0  ->  BUY base  at the contract rate K (receive EUR, pay USD)
    notional < 0  ->  SELL base at the contract rate K (pay EUR, receive USD)

The pricing formula gives the PV in the QUOTE currency (USD for EURUSD, CAD for USDCAD):

    PV_quote = N * ( S * DF_base(T) - K * DF_quote(T) )

* S       = FX spot (quote per 1 base, e.g. USD per EUR) from the reference table fx_spot_rates
* DF_base = discount factor on the base-currency curve (EUR_ESTR), DF_quote on the quote curve
  (USD_SOFR), both read at the delivery date T
* N * S * DF_base(T) is the EUR leg converted to USD at today's spot; N * K * DF_quote(T) is the
  USD leg. At inception K is set to the market forward F, so the PV starts at zero:

    F = S * DF_base(T) / DF_quote(T)          (covered interest parity)
    PV_quote = N * DF_quote(T) * (F - K)

The position currency must be one of the two currencies of the pair:
* position currency = quote (EURUSD reported in USD): PV = PV_quote. Linear in S.
* position currency = base (USDCAD reported in USD): PV = PV_quote / S
      = N * ( DF_base(T) - K * DF_quote(T) / S )
  The CAD leg is converted back to USD at the (shocked) spot, so the PV is convex in S:
  FX gamma = -2 * N * K * DF_quote / S  per unit relative move squared.

Risk: three risk dimensions - FX spot (relative shock), the base curve and the quote curve
(absolute shocks in bp). Reported in the quote currency the PV is linear in S (FX gamma zero);
reported in the base currency it is convex in S. Further curvature comes from the discount
factors and the spot x rate cross term.

Simplifications (documented): the spot date lag (T+2) is ignored (discount factors are read
from the valuation date), and no cross-currency basis curve is used.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import numpy as np
import pandas as pd

from ..curves import BP, MarketState, ScenarioShocks, linear_interp_weights
from .base import Instrument


@dataclass
class FxForward(Instrument):
    product_type: ClassVar[str] = "FX_FORWARD"

    position_id: str
    trade_id: str
    instrument_id: str
    currency: str  # position / PV currency: the quote (EURUSD -> USD) or the base (USDCAD -> USD)
    notional: float  # signed BASE currency amount: + buy base, - sell base
    currency_pair: str  # e.g. EURUSD (quote currency per 1 unit of base currency)
    base_currency: str
    quote_currency: str
    forward_rate: float  # contract rate K, quote per 1 base
    delivery_date: date
    base_discount_curve_id: str
    quote_discount_curve_id: str

    def __post_init__(self) -> None:
        if self.currency_pair != f"{self.base_currency}{self.quote_currency}":
            raise ValueError(f"{self.position_id}: pair {self.currency_pair} != "
                             f"{self.base_currency}+{self.quote_currency}")
        if self.currency not in (self.base_currency, self.quote_currency):
            raise ValueError(f"{self.position_id}: position currency {self.currency} must be one of "
                             f"the pair's currencies {self.base_currency}/{self.quote_currency}")
        if self.forward_rate <= 0:
            raise ValueError(f"{self.position_id}: forward rate must be positive")

    @property
    def direction(self) -> str:
        return f"BUY_{self.base_currency}" if self.notional > 0 else f"SELL_{self.base_currency}"

    @property
    def reports_in_base(self) -> bool:
        """True when the PV is reported in the base currency (USDCAD in USD): divide by spot."""
        return self.currency == self.base_currency and self.currency != self.quote_currency

    @property
    def spot_rf(self) -> str:
        return MarketState.fx_spot_rf(self.currency_pair)

    def curve_ids(self) -> list[str]:
        return list(dict.fromkeys([self.base_discount_curve_id, self.quote_discount_curve_id]))

    # ------------------------------------------------------------------ pricing core
    def time_to_delivery(self, market: MarketState) -> float:
        t = (self.delivery_date - market.valuation_date).days / 365.0
        if t <= 0:
            raise ValueError(f"{self.position_id}: forward already delivered ({self.delivery_date})")
        return t

    def _pv(self, market: MarketState, spot_return: np.ndarray, base_shift_bp: np.ndarray,
            quote_shift_bp: np.ndarray) -> np.ndarray:
        """PV in the position currency for vectors of (relative spot move, base-curve shift at T,
        quote-curve shift at T).""" #([0], [])
        t = self.time_to_delivery(market)
        zb = market.curve(self.base_discount_curve_id).zero_rate(np.array([t]))[0]
        zq = market.curve(self.quote_discount_curve_id).zero_rate(np.array([t]))[0]
        spot = market.fx_spot(self.currency_pair) * (1.0 + np.asarray(spot_return, float))
        df_base = np.exp(-(zb + np.asarray(base_shift_bp, float) * BP) * t)
        df_quote = np.exp(-(zq + np.asarray(quote_shift_bp, float) * BP) * t)
        pv_quote = self.notional * (spot * df_base - self.forward_rate * df_quote) #pv for each scenario
        return pv_quote / spot if self.reports_in_base else pv_quote
        # return shape: (n_scenario, ): pv for each scenario
        # _pv(market, [0], [0], [0]) is present value

    def _shift_at_t(self, market: MarketState, curve_id: str, node_shocks_bp: np.ndarray) -> np.ndarray:
        """Curve node shocks (n_scen, n_nodes) -> shift at the delivery time (n_scen,)."""
        curve = market.curve(curve_id)
        w = linear_interp_weights(curve.tenors, [self.time_to_delivery(market)])  # (n_nodes, 1)
        return (np.atleast_2d(node_shocks_bp) @ w)[:, 0]

    def pv_with_basis_shifts(
        self, market: MarketState, basis_tenors: np.ndarray, shifts_bp: np.ndarray,
        curve_id: str | None = None,
    ) -> np.ndarray:
        """PV when ``curve_id`` (or both curves, if None) is shifted by ``shifts_bp`` given on
        ``basis_tenors``; spot unchanged. Used for FRTB GIRR vertex bumps."""
        shifts = np.atleast_2d(shifts_bp)
        n = shifts.shape[0]
        at_t = (shifts @ linear_interp_weights(np.asarray(basis_tenors, float),
                                               [self.time_to_delivery(market)]))[:, 0]
        zero = np.zeros(n)
        base = at_t if curve_id in (None, self.base_discount_curve_id) else zero
        quote = at_t if curve_id in (None, self.quote_discount_curve_id) else zero
        return self._pv(market, zero, base, quote)

    def present_value(self, market: MarketState) -> float:
        z = np.zeros(1)
        return float(self._pv(market, z, z, z)[0])

    def revalue(self, market: MarketState, shocks: ScenarioShocks) -> np.ndarray:
        spot_return = shocks.matrix([self.spot_rf])[:, 0]  # canonical: decimal relative move # (2,):
        # spot_return.shape: (n_scenarios, )
        base = self._shift_at_t(market, self.base_discount_curve_id,
                                market.node_shock_matrix(self.base_discount_curve_id, shocks))  # (2,)
        # market.node_shock_matrix(self.base_discount_curve_id, shocks).shape: (n_scenarios, n_nodes)
        # base.shape: (n_scenarios, )
        quote = self._shift_at_t(market, self.quote_discount_curve_id,
                                 market.node_shock_matrix(self.quote_discount_curve_id, shocks))
        return self._pv(market, spot_return, base, quote)

    def risk_factor_ids(self, market: MarketState) -> list[str]:
        """FX spot first, then the curve risk factors the delivery date interpolates between."""
        out = [self.spot_rf]
        t = np.array([self.time_to_delivery(market)])
        for curve_id in self.curve_ids():
            curve = market.curve(curve_id)
            node_used = linear_interp_weights(curve.tenors, t)[:, 0] > 0 # mask [False True True False ...]
            rf_ids, weights = market.curve_node_rf[curve_id]
            rf_used = (weights[node_used] != 0).any(axis=0)
            out += [rf for rf, used in zip(rf_ids, rf_used, strict=True) if used and rf not in out]
        return out

    # ------------------------------------------------------------------ reporting
    def discount_factors(self, market: MarketState) -> dict[str, float]:
        t = np.array([self.time_to_delivery(market)])
        return {"df_base": float(market.curve(self.base_discount_curve_id).discount_factor(t)[0]),
                "df_quote": float(market.curve(self.quote_discount_curve_id).discount_factor(t)[0])}

    def market_forward_rate(self, market: MarketState) -> float:
        """At-market forward F = S * DF_base / DF_quote: the K that would make the PV zero."""
        d = self.discount_factors(market)
        return market.fx_spot(self.currency_pair) * d["df_base"] / d["df_quote"]

    def fx_delta(self, market: MarketState) -> float:
        """Analytic dPV / d(relative spot move), in the position currency per 100% move:
        N * S * DF_base(T) when reported in the quote currency, N * K * DF_quote(T) / S when
        reported in the base currency."""
        d, spot = self.discount_factors(market), market.fx_spot(self.currency_pair)
        if self.reports_in_base:
            return self.notional * self.forward_rate * d["df_quote"] / spot
        return self.notional * spot * d["df_base"]

    def fx_gamma(self, market: MarketState) -> float:
        """Analytic d2PV / d(relative spot move)^2: 0 in the quote currency, -2 N K DF_quote / S
        in the base currency (the quote leg is converted at 1 / (S (1 + r)))."""
        if not self.reports_in_base:
            return 0.0
        return -2.0 * self.notional * self.forward_rate * self.discount_factors(market)["df_quote"] / market.fx_spot(self.currency_pair)

    def cashflows(self, market: MarketState) -> pd.DataFrame:
        """Two cash flows on the delivery date, both expressed in the position currency.
        The leg in the other currency is converted at today's spot, so pv = amount * DF holds;
        ``coupon_rate`` holds the conversion rate used (1.0 for the leg already in that currency)."""
        t = self.time_to_delivery(market)
        spot = market.fx_spot(self.currency_pair)
        to_ccy = (1.0, 1.0 / spot) if self.reports_in_base else (spot, 1.0)  # (base leg, quote leg)
        rows = []
        legs = ((f"BASE_{self.base_currency}", self.notional * to_ccy[0], self.base_discount_curve_id, to_ccy[0]),
                (f"QUOTE_{self.quote_currency}", -self.notional * self.forward_rate * to_ccy[1],
                 self.quote_discount_curve_id, to_ccy[1]))
        for leg, amount, curve_id, rate in legs:
            curve = market.curve(curve_id)
            df = float(curve.discount_factor(np.array([t]))[0])
            rows.append({
                "leg": leg, "period_start": market.valuation_date, "period_end": self.delivery_date,
                "pay_date": self.delivery_date, "fixing_date": None, "rate_type": "FX",
                "coupon_rate": rate,  # FX rate used to express the leg in the position currency
                "accrual_factor": np.nan, "coupon": 0.0, "principal": amount, "amount": amount,
                "t_years": t, "zero_rate": float(curve.zero_rate(np.array([t]))[0]),
                "discount_factor": df, "pv": amount * df,
            })
        return pd.DataFrame(rows)

    def valuation_details(self, market: MarketState) -> dict:
        pv = self.present_value(market)
        return {
            "dirty_pv": pv,
            "accrued_interest": 0.0,  # nothing accrues on a forward
            "clean_pv": pv,
            "clean_price_per_100": float("nan"),
            "dirty_price_per_100": float("nan"),
            "macaulay_duration_years": float("nan"),
            "current_coupon_rate": float("nan"),
            "n_future_cashflows": 2,
            "final_maturity_years": self.time_to_delivery(market),
            # same idea as for a swap: contract rate vs the rate that would make the PV zero
            "fixed_rate": self.forward_rate,
            "par_rate": self.market_forward_rate(market),
        }
