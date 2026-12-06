"""Vanilla fixed-for-floating interest rate swap (no notional exchange).

Sign convention: ``notional`` is signed from the holder's point of view.
    notional > 0  ->  RECEIVE fixed, pay floating   (behaves like a long fixed-rate bond)
    notional < 0  ->  PAY fixed, receive floating   (behaves like a short fixed-rate bond)

Fixed leg coupon i:     + N * K * tau_i                         (fixed_day_count)
Floating leg coupon j:  - N * (index_rate_j + spread) * tau_j   (float_day_count)
* index_rate_j is the published fixing if its fixing date is on/before the valuation date,
  otherwise the simple forward rate from the projection curve:
      F_j = (DF_p(t_start) / DF_p(t_end) - 1) / tau_j
* every coupon is paid at its adjusted period end and discounted on the discount curve.

PV = PV(fixed leg) + PV(floating leg). The par rate is the fixed rate that makes the PV zero:
      par = -PV(floating leg) / (N * annuity),   annuity = sum(tau_i * DF_d(t_i)) over fixed periods.

Simplifications (documented): term-rate index fixed in advance (e.g. term SOFR 3M), not
compounded SOFR in arrears; no payment lag, stubs follow the bond rule (short first period).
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
class InterestRateSwap(Instrument):
    product_type: ClassVar[str] = "INTEREST_RATE_SWAP"

    position_id: str
    trade_id: str
    instrument_id: str
    currency: str
    notional: float  # signed: + receive fixed, - pay fixed
    effective_date: date
    maturity_date: date
    fixed_rate: float  # decimal, e.g. 0.036
    fixed_frequency: int  # fixed coupons per year
    fixed_day_count: str
    float_index_id: str  # e.g. USD_SOFR_3M
    float_spread_bp: float
    float_reset_frequency: int  # floating coupons (= resets) per year
    fixing_lag_days: int
    float_day_count: str
    business_day_convention: str
    calendar_id: str
    projection_curve_id: str
    discount_curve_id: str
    _schedule_cache: dict = field(default_factory=dict, repr=False, compare=False)

    def __post_init__(self) -> None:
        self.fixed_day_count = normalize_day_count(self.fixed_day_count)
        self.float_day_count = normalize_day_count(self.float_day_count)
        for dc in (self.fixed_day_count, self.float_day_count):
            if dc == "ACT/ACT_ICMA":
                raise ValueError(f"{self.position_id}: ACT/ACT_ICMA is not supported for swaps")

    @property
    def direction(self) -> str:
        return "RECEIVE_FIXED" if self.notional > 0 else "PAY_FIXED"

    def curve_ids(self) -> list[str]:
        return list(dict.fromkeys([self.projection_curve_id, self.discount_curve_id]))

    # ------------------------------------------------------------------ schedule
    def _schedule(self, market: MarketState) -> pd.DataFrame:
        """Future periods of both legs (one row per coupon), market-independent apart from
        known fixings, cached per valuation date."""
        vd = market.valuation_date
        if vd in self._schedule_cache:
            return self._schedule_cache[vd]
        cal = market.calendar(self.calendar_id)
        rows = []
        legs = (("FIXED", self.fixed_frequency, self.fixed_day_count),
                ("FLOAT", self.float_reset_frequency, self.float_day_count))
        for leg, freq, dc in legs:
            for start, end in generate_periods(self.effective_date, self.maturity_date, freq):
                a_start = cal.adjust(start, self.business_day_convention)
                a_end = cal.adjust(end, self.business_day_convention)
                if a_end <= vd:
                    continue
                if leg == "FIXED":
                    fixing_date, rate_type, rate = None, "FIXED", self.fixed_rate
                else:
                    fixing_date = cal.add_business_days(a_start, -self.fixing_lag_days)
                    known = fixing_date <= vd
                    rate_type = "FIXED" if known else "FORWARD"
                    rate = market.fixing(self.float_index_id, fixing_date) if known else np.nan
                rows.append({
                    "leg": leg,
                    "period_start": a_start,
                    "period_end": a_end,
                    "pay_date": a_end,
                    "fixing_date": fixing_date,
                    "rate_type": rate_type,
                    "fixing_rate": rate,  # fixed leg: the swap rate; float leg: the index fixing
                    "accrual_factor": year_fraction(a_start, a_end, dc),
                    "t_start": (a_start - vd).days / 365.0,
                    "t_end": (a_end - vd).days / 365.0,
                    "t_years": (a_end - vd).days / 365.0,
                })
        if not rows:
            raise ValueError(f"{self.position_id}: swap has no future cash flows at {vd}")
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

    def _amounts(self, market: MarketState, proj_shift, n_scen: int) -> np.ndarray:
        """Signed coupon amounts, shape (n_scen, n_rows): + received, - paid."""
        s = self._schedule(market)
        n_notional, spread = self.notional, self.float_spread_bp * BP
        tau = s["accrual_factor"].to_numpy()
        is_fixed_leg = (s["leg"] == "FIXED").to_numpy()
        known = (s["rate_type"] == "FIXED").to_numpy()
        amounts = np.zeros((n_scen, len(s)))
        # fixed leg: receive N * K * tau (N > 0 receives, N < 0 pays)
        amounts[:, is_fixed_leg] = n_notional * self.fixed_rate * tau[is_fixed_leg]
        # floating leg, current period: the published fixing
        kf = ~is_fixed_leg & known
        amounts[:, kf] = -n_notional * (s["fixing_rate"].to_numpy()[kf] + spread) * tau[kf]
        # floating leg, future periods: forward from the projection curve
        fw = ~is_fixed_leg & ~known
        if fw.any():
            ts, te = s["t_start"].to_numpy()[fw], s["t_end"].to_numpy()[fw]
            pc = market.curve(self.projection_curve_id)
            df_s = np.exp(-(pc.zero_rate(ts) + proj_shift(ts)) * ts)
            df_e = np.exp(-(pc.zero_rate(te) + proj_shift(te)) * te)
            # N * F * tau = N * (DF_s / DF_e - 1)
            amounts[:, fw] = -(n_notional * (df_s / df_e - 1.0) + n_notional * spread * tau[fw])
        return amounts

    def _discount(self, market: MarketState, disc_shift) -> np.ndarray:
        t_pay = self._schedule(market)["t_years"].to_numpy()
        dc = market.curve(self.discount_curve_id)
        return np.exp(-(dc.zero_rate(t_pay) + disc_shift(t_pay)) * t_pay)

    def _pv(self, market: MarketState, proj_shift, disc_shift, n_scen: int) -> np.ndarray:
        return (self._amounts(market, proj_shift, n_scen) * self._discount(market, disc_shift)).sum(axis=1)

    def pv_with_basis_shifts(
        self, market: MarketState, basis_tenors: np.ndarray, shifts_bp: np.ndarray,
        curve_id: str | None = None,
    ) -> np.ndarray:
        """PV when ``curve_id`` (or every curve the swap uses, if None) is shifted by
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
        fw = ((s["leg"] == "FLOAT") & (s["rate_type"] == "FORWARD")).to_numpy()
        times = {
            self.projection_curve_id: np.concatenate([s["t_start"].to_numpy()[fw], s["t_end"].to_numpy()[fw]]),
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
    def leg_pvs(self, market: MarketState) -> dict[str, float]:
        """PV of each leg (signed) and the fixed-leg annuity sum(tau * DF)."""
        s = self._schedule(market)
        zero = self._shift_fn(None, None, 1)
        pv_rows = (self._amounts(market, zero, 1) * self._discount(market, zero))[0]
        fixed = (s["leg"] == "FIXED").to_numpy()
        df = self._discount(market, zero)[0]
        return {"fixed_leg_pv": float(pv_rows[fixed].sum()), "float_leg_pv": float(pv_rows[~fixed].sum()),
                "annuity": float((s["accrual_factor"].to_numpy()[fixed] * df[fixed]).sum())}

    def par_rate(self, market: MarketState) -> float:
        """Fixed rate that would make the remaining swap worth zero today."""
        legs = self.leg_pvs(market)
        return -legs["float_leg_pv"] / (self.notional * legs["annuity"])

    def _current_periods(self, market: MarketState) -> pd.DataFrame:
        s = self._schedule(market)
        return s[s["period_start"] <= market.valuation_date]

    def accrued_interest(self, market: MarketState) -> float:
        """Fixed-leg accrual minus floating-leg accrual for the periods already running."""
        total = 0.0
        vd = market.valuation_date
        for r in self._current_periods(market).itertuples():
            if r.leg == "FIXED":
                total += self.notional * self.fixed_rate * year_fraction(r.period_start, vd, self.fixed_day_count)
            elif r.rate_type == "FIXED":
                rate = r.fixing_rate + self.float_spread_bp * BP
                total -= self.notional * rate * year_fraction(r.period_start, vd, self.float_day_count)
        return total

    def cashflows(self, market: MarketState) -> pd.DataFrame:
        s = self._schedule(market).copy()
        pc, dc = market.curve(self.projection_curve_id), market.curve(self.discount_curve_id)
        ts, te = s["t_start"].clip(lower=0).to_numpy(), s["t_end"].to_numpy()
        fwd = (pc.discount_factor(ts) / pc.discount_factor(te) - 1.0) / s["accrual_factor"].to_numpy()
        is_float = s["leg"] == "FLOAT"
        index_rate = np.where(s["rate_type"] == "FIXED", s["fixing_rate"], fwd)
        s["coupon_rate"] = np.where(is_float, index_rate + self.float_spread_bp * BP, self.fixed_rate)
        sign = np.where(is_float, -1.0, 1.0)
        s["coupon"] = sign * self.notional * s["coupon_rate"] * s["accrual_factor"]
        s["principal"] = 0.0
        s["amount"] = s["coupon"]
        s["zero_rate"] = dc.zero_rate(s["t_years"].to_numpy())
        s["discount_factor"] = dc.discount_factor(s["t_years"].to_numpy())
        s["pv"] = s["amount"] * s["discount_factor"]
        return s[["leg", "period_start", "period_end", "pay_date", "fixing_date", "rate_type", "coupon_rate",
                  "accrual_factor", "coupon", "principal", "amount", "t_years", "zero_rate",
                  "discount_factor", "pv"]]

    def valuation_details(self, market: MarketState) -> dict:
        dirty = self.present_value(market)
        accrued = self.accrued_interest(market)
        cf = self.cashflows(market)
        cur = self._current_periods(market)
        cur_float = cur[(cur["leg"] == "FLOAT") & (cur["rate_type"] == "FIXED")]
        return {
            "dirty_pv": dirty,
            "accrued_interest": accrued,
            "clean_pv": dirty - accrued,
            # a swap has no price per 100; its "rate" view is the par rate vs the contract rate
            "clean_price_per_100": float("nan"),
            "dirty_price_per_100": float("nan"),
            "macaulay_duration_years": float("nan"),
            "current_coupon_rate": (float(cur_float["fixing_rate"].iloc[0] + self.float_spread_bp * BP)
                                    if len(cur_float) else float("nan")),
            "n_future_cashflows": int(len(cf)),
            "final_maturity_years": float(cf["t_years"].max()),
            "fixed_rate": self.fixed_rate,
            "par_rate": self.par_rate(market),
        }
