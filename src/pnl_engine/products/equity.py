"""Cash equity (a long or short holding of listed shares).

Sign convention: ``notional`` is the signed NUMBER OF SHARES: + long (you own the shares),
- short (you borrowed and sold them, and must buy them back).

    PV (price currency)    = Q * S
    PV (position currency) = Q * S                   if the stock trades in the position currency
                           = Q * S / X               if X is quoted as <position ccy><price ccy>,
                                                     e.g. USDCAD for a TSX stock reported in USD
                           = Q * S * X               if X is quoted as <price ccy><position ccy>,
                                                     e.g. EURUSD for a euro stock reported in USD

* S = equity spot price (reference table equity_prices), shocked RELATIVE: S (1 + r_eq)
* X = FX spot (reference table fx_spot_rates), shocked RELATIVE: X (1 + r_fx)

Risk:
* equity delta  = dPV / d(r_eq) = PV                 (per unit relative move; per 1% = PV / 100)
* equity gamma  = 0                                  (linear in the price)
* for a foreign stock also FX risk: delta = -PV for USDCAD quoting (PV / (1 + r_fx)),
  FX gamma = +2 PV, and an equity x FX cross-gamma (-PV) that a diagonal Taylor misses.

A cash equity has no cash flows, maturity or interest-rate risk. Dividends, repo / borrow
cost and corporate actions are ignored (documented simplifications).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

import numpy as np

from ..curves import MarketState, ScenarioShocks
from .base import Instrument


@dataclass
class Equity(Instrument):
    product_type: ClassVar[str] = "EQUITY"

    position_id: str
    trade_id: str
    instrument_id: str
    currency: str  # position / reporting currency (USD)
    notional: float  # signed number of shares: + long, - short
    equity_id: str  # issuer / underlying key, e.g. DEMO_TECH_US; also names its risk factor
    price_currency: str  # currency the shares trade in
    fx_pair: str | None = None  # pair converting price ccy -> position ccy (None if they are equal)
    frtb_bucket: str | None = None  # FRTB SA equity bucket (MAR21.72), e.g. "8"

    def __post_init__(self) -> None:
        if isinstance(self.fx_pair, float):  # NaN from a CSV / pandas row
            self.fx_pair = None
        if self.price_currency == self.currency:
            if self.fx_pair:
                raise ValueError(f"{self.position_id}: no FX pair needed for a {self.currency} stock")
        elif self.fx_pair not in (self.currency + self.price_currency, self.price_currency + self.currency):
            raise ValueError(f"{self.position_id}: fx_pair must convert {self.price_currency} to "
                             f"{self.currency}, got {self.fx_pair!r}")

    @property
    def direction(self) -> str:
        return "LONG" if self.notional > 0 else "SHORT"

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

    # ------------------------------------------------------------------ pricing core
    def _pv(self, market: MarketState, eq_return: np.ndarray, fx_return: np.ndarray) -> np.ndarray:
        """PV in the position currency for vectors of relative equity and FX moves."""
        value = self.notional * market.equity_spot(self.equity_id) * (1.0 + np.asarray(eq_return, float))
        if not self.fx_pair:
            return value
        fx = market.fx_spot(self.fx_pair) * (1.0 + np.asarray(fx_return, float))
        return value / fx if self.divides_by_fx else value * fx

    def present_value(self, market: MarketState) -> float:
        z = np.zeros(1)
        return float(self._pv(market, z, z)[0])

    def revalue(self, market: MarketState, shocks: ScenarioShocks) -> np.ndarray:
        eq = shocks.matrix([self.spot_rf])[:, 0]  # canonical: decimal relative move
        fx = shocks.matrix([self.fx_rf])[:, 0] if self.fx_rf else np.zeros_like(eq)
        return self._pv(market, eq, fx)

    def risk_factor_ids(self, market: MarketState) -> list[str]:
        return [self.spot_rf] + ([self.fx_rf] if self.fx_rf else [])

    # ------------------------------------------------------------------ reporting
    def market_value_local(self, market: MarketState) -> float:
        """Q * S in the price currency."""
        return self.notional * market.equity_spot(self.equity_id)

    def equity_delta(self, market: MarketState) -> float:
        """dPV / d(relative equity move) = PV (position currency per 100% move)."""
        return self.present_value(market)

    def fx_delta(self, market: MarketState) -> float:
        """dPV / d(relative FX move): -PV when dividing by X (USDCAD), +PV when multiplying."""
        if not self.fx_pair:
            return 0.0
        return -self.present_value(market) if self.divides_by_fx else self.present_value(market)

    def valuation_details(self, market: MarketState) -> dict:
        pv = self.present_value(market)
        nan = float("nan")
        return {
            "dirty_pv": pv, "accrued_interest": 0.0, "clean_pv": pv,  # no accrual on shares
            "clean_price_per_100": nan, "dirty_price_per_100": nan, "macaulay_duration_years": nan,
            "current_coupon_rate": nan, "n_future_cashflows": 0, "final_maturity_years": nan,
            "fixed_rate": nan, "par_rate": nan,
        }
