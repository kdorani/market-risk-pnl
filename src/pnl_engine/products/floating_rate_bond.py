"""Floating-rate bond (FRN) on a term index, with separate projection and discount curves.

Coupon for period j:   N * (index_rate_j + spread) * tau_j     paid at the (adjusted) period end
* index_rate_j is the published fixing if its fixing date is on/before the valuation date,
  otherwise the simple forward rate implied by the projection curve:
      F_j = (DF_p(t_start) / DF_p(t_end) - 1) / tau_j
* principal is repaid at maturity; PV = sum(amount_j * DF_d(t_pay_j)).

With projection = discount curve and no spread, the bond is worth about par at each reset, so
its rate risk is concentrated in the current (already fixed) coupon. With different curves,
the bond has opposite deltas on the two curves, i.e. basis risk.

Simplifications (documented): term-rate fixing in advance (e.g. term SOFR 3M); no
compounding-in-arrears, caps/floors or amortisation; forwards use the accrual dates.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import ClassVar

import numpy as np
import pandas as pd

from ..conventions import generate_periods, normalize_day_count, year_fraction
from ..curves import BP, MarketState, ScenarioShocks, linear_interp_weights
from .base import Instrument


@dataclass
class FloatingRateBond(Instrument):
    product_type: ClassVar[str] = "FLOATING_RATE_BOND"

    position_id: str
    trade_id: str
    instrument_id: str
    currency: str
    notional: float  # signed face amount: + long, - short
    index_id: str  # e.g. USD_SOFR_3M
    spread_bp: float  # quoted margin over the index, in bp
    reset_frequency: int  # resets (= coupons) per year
    fixing_lag_days: int  # business days between fixing date and period start
    issue_date: date
    maturity_date: date
    day_count: str
    business_day_convention: str
    calendar_id: str
    projection_curve_id: str
    discount_curve_id: str
    _schedule_cache: dict = field(default_factory=dict, repr=False, compare=False)

    def __post_init__(self) -> None:
        self.day_count = normalize_day_count(self.day_count)
        if self.day_count == "ACT/ACT_ICMA":
            raise ValueError(f"{self.position_id}: ACT/ACT_ICMA is not supported for FRNs")

    def curve_ids(self) -> list[str]:
        return list(dict.fromkeys([self.projection_curve_id, self.discount_curve_id]))

    # ------------------------------------------------------------------ schedule
    def _schedule(self, market: MarketState) -> pd.DataFrame:
        """Contractual schedule (market-independent apart from known fixings), cached."""
        vd = market.valuation_date
        if vd in self._schedule_cache:
            return self._schedule_cache[vd]
        cal = market.calendar(self.calendar_id)
        rows = []
        for start, end in generate_periods(self.issue_date, self.maturity_date, self.reset_frequency):
            a_start = cal.adjust(start, self.business_day_convention)
            a_end = cal.adjust(end, self.business_day_convention)
            if a_end <= vd:
                continue
            fixing_date = cal.add_business_days(a_start, -self.fixing_lag_days)
            fixed = fixing_date <= vd
            rows.append({
                "period_start": a_start,
                "period_end": a_end,
                "pay_date": a_end,
                "fixing_date": fixing_date,
                "rate_type": "FIXED" if fixed else "FORWARD",
                "fixing_rate": market.fixing(self.index_id, fixing_date) if fixed else np.nan,
                "accrual_factor": year_fraction(a_start, a_end, self.day_count),
                "t_start": (a_start - vd).days / 365.0,
                "t_end": (a_end - vd).days / 365.0,
                "t_years": (a_end - vd).days / 365.0,
                "principal": self.notional if end == self.maturity_date else 0.0,
            })
        if not rows:
            raise ValueError(f"{self.position_id}: FRN has no future cash flows at {vd}")
        self._schedule_cache[vd] = pd.DataFrame(rows)
        return self._schedule_cache[vd]

    # ------------------------------------------------------------------ pricing core
    @staticmethod
    def _shift_fn(basis_tenors: np.ndarray | None, shifts_bp: np.ndarray | None, n_scen: int):
        """Return f(t) -> decimal shifts of shape (n_scen, len(t))."""
        if basis_tenors is None or shifts_bp is None:
            return lambda t: np.zeros((n_scen, len(t)))
        shifts = np.atleast_2d(shifts_bp)
        return lambda t: shifts @ linear_interp_weights(basis_tenors, t) * BP

    def _pv(self, market: MarketState, proj_shift, disc_shift, n_scen: int) -> np.ndarray:
        s = self._schedule(market)
        n_notional, spread = self.notional, self.spread_bp * BP
        tau = s["accrual_factor"].to_numpy()
        fixed = (s["rate_type"] == "FIXED").to_numpy()
        amounts = np.zeros((n_scen, len(s)))
        amounts[:, fixed] = n_notional * (s["fixing_rate"].to_numpy()[fixed] + spread) * tau[fixed]
        flt = ~fixed
        if flt.any():
            ts, te = s["t_start"].to_numpy()[flt], s["t_end"].to_numpy()[flt]
            pc = market.curve(self.projection_curve_id)
            df_s = np.exp(-(pc.zero_rate(ts) + proj_shift(ts)) * ts)
            df_e = np.exp(-(pc.zero_rate(te) + proj_shift(te)) * te)
            # N * F * tau = N * (DF_s / DF_e - 1)
            amounts[:, flt] = n_notional * (df_s / df_e - 1.0) + n_notional * spread * tau[flt]
        amounts = amounts + s["principal"].to_numpy()
        t_pay = s["t_years"].to_numpy()
        dc = market.curve(self.discount_curve_id)
        df_d = np.exp(-(dc.zero_rate(t_pay) + disc_shift(t_pay)) * t_pay)
        return (amounts * df_d).sum(axis=1)

    def pv_with_basis_shifts(
        self, market: MarketState, basis_tenors: np.ndarray, shifts_bp: np.ndarray,
        curve_id: str | None = None,
    ) -> np.ndarray:
        """PV when ``curve_id`` (or every curve the FRN uses, if None) is shifted by
        ``shifts_bp`` given on ``basis_tenors``. Used for FRTB vertex bumps."""
        shifts = np.atleast_2d(shifts_bp)
        n = shifts.shape[0]
        on = self._shift_fn(basis_tenors, shifts, n)
        off = self._shift_fn(None, None, n)
        proj = on if curve_id in (None, self.projection_curve_id) else off
        disc = on if curve_id in (None, self.discount_curve_id) else off
        return self._pv(market, proj, disc, n)

    def present_value(self, market: MarketState) -> float:
        zero = self._shift_fn(None, None, 1)
        return float(self._pv(market, zero, zero, 1)[0])

    def revalue(self, market: MarketState, shocks: ScenarioShocks) -> np.ndarray:
        n = shocks.n_scenarios
        pc, dc = market.curve(self.projection_curve_id), market.curve(self.discount_curve_id)
        proj = self._shift_fn(pc.tenors, market.node_shock_matrix(self.projection_curve_id, shocks), n)
        disc = self._shift_fn(dc.tenors, market.node_shock_matrix(self.discount_curve_id, shocks), n)
        return self._pv(market, proj, disc, n)

    def risk_factor_ids(self, market: MarketState) -> list[str]:
        s = self._schedule(market)
        flt = (s["rate_type"] == "FORWARD").to_numpy()
        times = {
            self.projection_curve_id: np.concatenate([s["t_start"].to_numpy()[flt], s["t_end"].to_numpy()[flt]]),
            self.discount_curve_id: s["t_years"].to_numpy(),
        }
        if self.projection_curve_id == self.discount_curve_id:
            times = {self.discount_curve_id: np.concatenate(list(times.values()))}
        out: list[str] = []
        for curve_id, t in times.items():
            if len(t) == 0:
                continue
            curve = market.curve(curve_id)
            node_used = linear_interp_weights(curve.tenors, t).sum(axis=1) > 0
            rf_ids, weights = market.curve_node_rf[curve_id]
            rf_used = (weights[node_used] != 0).any(axis=0)
            out += [rf for rf, used in zip(rf_ids, rf_used, strict=True) if used and rf not in out]
        return out

    # ------------------------------------------------------------------ reporting
    def _current_period(self, market: MarketState) -> pd.Series | None:
        s = self._schedule(market)
        cur = s[(s["period_start"] <= market.valuation_date) & (s["rate_type"] == "FIXED")]
        return cur.iloc[0] if len(cur) else None

    def accrued_interest(self, market: MarketState) -> float:
        cur = self._current_period(market)
        if cur is None:
            return 0.0
        frac = year_fraction(cur["period_start"], market.valuation_date, self.day_count)
        return self.notional * (cur["fixing_rate"] + self.spread_bp * BP) * frac

    def cashflows(self, market: MarketState) -> pd.DataFrame:
        s = self._schedule(market).copy()
        pc, dc = market.curve(self.projection_curve_id), market.curve(self.discount_curve_id)
        ts, te = s["t_start"].clip(lower=0).to_numpy(), s["t_end"].to_numpy()
        fwd = (pc.discount_factor(ts) / pc.discount_factor(te) - 1.0) / s["accrual_factor"].to_numpy()
        index_rate = np.where(s["rate_type"] == "FIXED", s["fixing_rate"], fwd)
        s["coupon_rate"] = index_rate + self.spread_bp * BP
        s["coupon"] = self.notional * s["coupon_rate"] * s["accrual_factor"]
        s["amount"] = s["coupon"] + s["principal"]
        s["zero_rate"] = dc.zero_rate(s["t_years"].to_numpy())
        s["discount_factor"] = dc.discount_factor(s["t_years"].to_numpy())
        s["pv"] = s["amount"] * s["discount_factor"]
        return s[["period_start", "period_end", "pay_date", "fixing_date", "rate_type", "coupon_rate",
                  "accrual_factor", "coupon", "principal", "amount", "t_years", "zero_rate",
                  "discount_factor", "pv"]]

    def valuation_details(self, market: MarketState) -> dict:
        dirty = self.present_value(market)
        accrued = self.accrued_interest(market)
        clean = dirty - accrued
        cf = self.cashflows(market)
        cur = self._current_period(market)
        return {
            "dirty_pv": dirty,
            "accrued_interest": accrued,
            "clean_pv": clean,
            "clean_price_per_100": 100.0 * clean / self.notional,
            "dirty_price_per_100": 100.0 * dirty / self.notional,
            # cash-flow weighted time of the projected flows (not a rate duration for an FRN)
            "macaulay_duration_years": float((cf["t_years"] * cf["pv"]).sum() / dirty) if dirty else float("nan"),
            "current_coupon_rate": float(cur["fixing_rate"] + self.spread_bp * BP) if cur is not None else float("nan"),
            "n_future_cashflows": int(len(cf)),
            "final_maturity_years": float(cf["t_years"].max()),
        }
