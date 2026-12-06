"""Interest rate swap: pricing identities, sign convention, accrued and risk."""

from datetime import date

import numpy as np
import pytest

from pnl_engine.curves import ScenarioShocks
from pnl_engine.frtb import GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS
from pnl_engine.methods import (
    build_parallel_grid,
    bumped_rf_sensitivities,
    frtb_vertex_deltas,
    full_revaluation_pnl,
)
from pnl_engine.products import InterestRateSwap, build_instrument

from .conftest import TENORS, VAL_DATE
from .test_floating_rate_bond import two_curve_market

SOFR_RF = [f"IR.USD.SOFR.ZERO.{t}" for t in TENORS]
FIXINGS = {"USD_SOFR_3M": {date(2026, 9, 11): 0.0398, date(2026, 11, 18): 0.0388}}


def make_swap(**overrides) -> InterestRateSwap:
    kw = dict(
        position_id="POS-0006", trade_id="TRD-IRS-0006", instrument_id="DEMO-IRS-REC-3.60-2030",
        currency="USD", notional=25_000_000.0, effective_date=date(2025, 12, 15),
        maturity_date=date(2030, 12, 15), fixed_rate=0.036, fixed_frequency=2, fixed_day_count="30/360",
        float_index_id="USD_SOFR_3M", float_spread_bp=0.0, float_reset_frequency=4, fixing_lag_days=2,
        float_day_count="ACT/360", business_day_convention="MODIFIED_FOLLOWING", calendar_id="USNY",
        projection_curve_id="USD_SOFR", discount_curve_id="USD_SOFR",
    )
    kw.update(overrides)
    return InterestRateSwap(**kw)


def forward_start(**overrides) -> InterestRateSwap:
    return make_swap(effective_date=date(2027, 6, 15), maturity_date=date(2029, 6, 15), **overrides)


def test_float_leg_telescopes_to_discount_factors():
    """Single curve, no spread, forward start: float leg PV = -N * (DF(start) - DF(end))."""
    m = two_curve_market(FIXINGS)
    sw = forward_start()
    sofr = m.curve("USD_SOFR")
    sched = sw.cashflows(m)
    flt = sched[sched.leg == "FLOAT"]
    t0, t1 = flt.iloc[0], flt.iloc[-1]
    t_start = (t0.period_start - VAL_DATE).days / 365.0
    df_s = sofr.discount_factor(np.array([t_start]))[0]
    df_e = sofr.discount_factor(np.array([t1.t_years]))[0]
    assert sw.leg_pvs(m)["float_leg_pv"] == pytest.approx(-sw.notional * (df_s - df_e), rel=1e-12)


def test_swap_struck_at_par_is_worth_zero():
    m = two_curve_market(FIXINGS)
    par = forward_start().par_rate(m)
    assert forward_start(fixed_rate=par).present_value(m) == pytest.approx(0.0, abs=1e-6)
    assert 0.02 < par < 0.06


def test_receive_and_pay_are_mirror_images():
    m = two_curve_market(FIXINGS)
    rec, pay = make_swap(), make_swap(notional=-25_000_000.0)
    assert rec.direction == "RECEIVE_FIXED" and pay.direction == "PAY_FIXED"
    assert pay.present_value(m) == pytest.approx(-rec.present_value(m), rel=1e-12)
    assert pay.accrued_interest(m) == pytest.approx(-rec.accrued_interest(m), rel=1e-12)


def test_seasoned_swap_uses_fixing_and_accrues_both_legs():
    m = two_curve_market(FIXINGS)
    sw = make_swap()
    cf = sw.cashflows(m)
    cur_float = cf[(cf.leg == "FLOAT") & (cf.rate_type == "FIXED")].iloc[0]
    assert cur_float.fixing_date == date(2026, 9, 11) and cur_float.coupon_rate == pytest.approx(0.0398)
    # fixed: 2026-06-15 -> 11-24 on 30/360 = 159 days; float: 2026-09-15 -> 11-24 = 70 days ACT/360
    expected = 25e6 * 0.036 * 159 / 360 - 25e6 * 0.0398 * 70 / 360
    assert sw.accrued_interest(m) == pytest.approx(expected)
    assert cf["pv"].sum() == pytest.approx(sw.present_value(m))


def test_missing_fixing_raises():
    with pytest.raises(KeyError, match="Missing fixing"):
        make_swap().present_value(two_curve_market({}))


def test_receiver_loses_when_rates_rise_and_risk_is_on_one_curve():
    m = two_curve_market(FIXINGS)
    sw = make_swap()
    rf = sw.risk_factor_ids(m)
    assert all(".SOFR." in r for r in rf)
    d = bumped_rf_sensitivities(sw, m, rf).set_index("rf_id").delta_per_bp
    # rule of thumb: about -N x annuity x 1bp (a bit less: zero rates are continuously
    # compounded and the current float coupon is already fixed)
    annuity = sw.leg_pvs(m)["annuity"]
    assert d.sum() < 0
    assert d.sum() == pytest.approx(-25e6 * annuity * 1e-4, rel=0.15)
    v = frtb_vertex_deltas(sw, m, "USD_SOFR", GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS)
    assert v.delta_per_bp.sum() == pytest.approx(d.sum(), rel=1e-3)
    assert frtb_vertex_deltas(sw, m, "USD_TSY", GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS).delta_per_bp.abs().max() == 0


def test_one_dimensional_grid_is_exact_on_parallel_moves():
    m = two_curve_market(FIXINGS)
    sw = make_swap()
    rf = sw.risk_factor_ids(m)
    d = bumped_rf_sensitivities(sw, m, rf).delta_per_bp.to_numpy()
    grid = build_parallel_grid(sw, m, rf, d, [-100, -50, 0, 50, 100], rf_axes=[m.curve_of_rf(r) for r in rf])
    assert grid.pnl.ndim == 1
    sc = ScenarioShocks(SOFR_RF, np.array([[50.0] * 11, [-100.0] * 11]))
    assert grid.apply(sc)[0] == pytest.approx(full_revaluation_pnl(sw, m, sc), abs=1e-6)


def test_registry_builds_swap_from_terms_row():
    row = {"position_id": "P", "trade_id": "T", "instrument_id": "I", "product_type": "INTEREST_RATE_SWAP",
           "currency": "USD", "notional": "-15000000", "effective_date": "2026-08-20", "maturity_date": "2036-08-20",
           "fixed_rate": "0.0385", "fixed_frequency": "2", "fixed_day_count": "30/360",
           "float_index_id": "USD_SOFR_3M", "float_spread_bp": "0", "float_reset_frequency": "4",
           "fixing_lag_days": "2", "float_day_count": "ACT/360", "business_day_convention": "MODIFIED_FOLLOWING",
           "calendar_id": "USNY", "projection_curve_id": "USD_SOFR", "discount_curve_id": "USD_SOFR"}
    sw = build_instrument(row)
    assert isinstance(sw, InterestRateSwap) and sw.direction == "PAY_FIXED" and sw.fixed_frequency == 2
