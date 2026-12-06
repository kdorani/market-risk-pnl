"""Floating-rate bond (FRN): pricing identities, two-curve risk and the 2-D revaluation grid."""

from datetime import date

import numpy as np
import pytest

from pnl_engine.conventions import HolidayCalendar
from pnl_engine.curves import MarketState, ScenarioShocks, ZeroCurve
from pnl_engine.frtb import GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS, tenor_label_to_years
from pnl_engine.methods import (
    build_parallel_grid,
    bumped_rf_sensitivities,
    frtb_vertex_deltas,
    full_revaluation_pnl,
    interp2_with_flag,
)
from pnl_engine.products import FloatingRateBond, build_instrument

from .conftest import TENORS, VAL_DATE, ZEROS

SOFR_ZEROS = [0.0393, 0.0390, 0.0383, 0.0368, 0.0352, 0.0347, 0.0350, 0.0360, 0.0375, 0.0408, 0.0410]
TSY_RF = [f"IR.USD.TSY.ZERO.{t}" for t in TENORS]
SOFR_RF = [f"IR.USD.SOFR.ZERO.{t}" for t in TENORS]
ALL_RF = TSY_RF + SOFR_RF
FIXINGS = {"USD_SOFR_3M": {date(2026, 9, 11): 0.0398, date(2026, 10, 16): 0.0391}}
NODES = [-100, -50, -20, -10, -5, 0, 5, 10, 20, 50, 100]


def two_curve_market(fixings=FIXINGS) -> MarketState:
    tenors = np.array([tenor_label_to_years(t) for t in TENORS])
    curves = {"USD_TSY": ZeroCurve("USD_TSY", "USD", tuple(TENORS), tenors, np.array(ZEROS)),
              "USD_SOFR": ZeroCurve("USD_SOFR", "USD", tuple(TENORS), tenors, np.array(SOFR_ZEROS))}
    node_rf = {"USD_TSY": (TSY_RF, np.eye(len(TENORS))), "USD_SOFR": (SOFR_RF, np.eye(len(TENORS)))}
    cal = HolidayCalendar.from_dates("USNY", [date(2026, 11, 26), date(2026, 12, 25), date(2027, 1, 1)])
    return MarketState(VAL_DATE, curves, {"USNY": cal}, node_rf, fixings)


def make_frn(**overrides) -> FloatingRateBond:
    kw = dict(
        position_id="POS-0005", trade_id="TRD-FRN-0005", instrument_id="DEMO-FRN-SOFR+20-2028",
        currency="USD", notional=-8_000_000.0, index_id="USD_SOFR_3M", spread_bp=20.0,
        reset_frequency=4, fixing_lag_days=2, issue_date=date(2025, 10, 20),
        maturity_date=date(2028, 10, 20), day_count="ACT/360",
        business_day_convention="MODIFIED_FOLLOWING", calendar_id="USNY",
        projection_curve_id="USD_SOFR", discount_curve_id="USD_TSY",
    )
    kw.update(overrides)
    return FloatingRateBond(**kw)


def shocks(tsy_bp: list[float], sofr_bp: list[float]) -> ScenarioShocks:
    """One scenario per pair: a parallel move of the Treasury curve and of the SOFR curve."""
    rows = [[t] * len(TENORS) + [s] * len(TENORS) for t, s in zip(tsy_bp, sofr_bp, strict=True)]
    return ScenarioShocks(ALL_RF, np.array(rows, dtype=float))


def test_par_identity_zero_spread_same_curve():
    """A zero-spread FRN projected and discounted on the same curve, starting after today,
    is worth exactly notional x DF(start): every forward coupon telescopes away."""
    m = two_curve_market()
    start = date(2026, 12, 21)
    frn = make_frn(notional=1_000_000.0, spread_bp=0.0, issue_date=start, maturity_date=date(2029, 12, 21),
                   discount_curve_id="USD_SOFR")
    t0 = (start - VAL_DATE).days / 365.0
    df_start = float(m.curve("USD_SOFR").discount_factor(np.array([t0]))[0])
    assert frn.present_value(m) == pytest.approx(1_000_000.0 * df_start, rel=1e-12)


def test_current_coupon_uses_published_fixing_and_accrues_act360():
    m = two_curve_market()
    frn = make_frn()
    cf = frn.cashflows(m)
    first = cf.iloc[0]
    assert first["rate_type"] == "FIXED" and first["fixing_date"] == date(2026, 10, 16)
    assert first["coupon_rate"] == pytest.approx(0.0391 + 0.0020)
    assert (cf["rate_type"].iloc[1:] == "FORWARD").all()
    # accrued from 2026-10-20 to 2026-11-24 = 35 days, ACT/360, short position -> negative
    assert frn.accrued_interest(m) == pytest.approx(-8_000_000 * 0.0411 * 35 / 360)
    assert cf["pv"].sum() == pytest.approx(frn.present_value(m))


def test_missing_fixing_raises():
    with pytest.raises(KeyError, match="Missing fixing"):
        make_frn().present_value(two_curve_market(fixings={}))


def test_two_curve_frn_has_offsetting_basis_deltas():
    """Projection on SOFR, discounting on Treasury: SOFR and Treasury deltas are large and
    opposite, so the net parallel delta is small but a basis move is not."""
    m = two_curve_market()
    frn = make_frn()
    rf = frn.risk_factor_ids(m)
    assert any(".SOFR." in r for r in rf) and any(".TSY." in r for r in rf)
    s = bumped_rf_sensitivities(frn, m, rf).set_index("rf_id").delta_per_bp
    sofr, tsy = s.filter(like=".SOFR.").sum(), s.filter(like=".TSY.").sum()
    assert sofr < -1000 and tsy > 1000
    assert abs(sofr + tsy) < 0.15 * abs(sofr)
    # FRTB GIRR: one set of vertex deltas per curve, each bumping only its own curve
    by_curve = {c: frtb_vertex_deltas(frn, m, c, GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS).delta_per_bp.sum()
                for c in frn.curve_ids()}
    assert by_curve["USD_SOFR"] == pytest.approx(sofr, rel=1e-3)
    assert by_curve["USD_TSY"] == pytest.approx(tsy, rel=1e-3)


def test_single_curve_frn_has_little_rate_risk():
    m = two_curve_market()
    frn = make_frn(notional=15_000_000.0, discount_curve_id="USD_SOFR")
    s = bumped_rf_sensitivities(frn, m, frn.risk_factor_ids(m))
    fixed_equiv = 15_000_000.0 * 1.9 * 1e-4  # a 2Y fixed bond would carry ~2,850 per bp
    assert abs(s.delta_per_bp.sum()) < 0.1 * fixed_equiv


def test_two_dimensional_grid_is_exact_on_curve_parallel_moves():
    m = two_curve_market()
    frn = make_frn()
    rf = frn.risk_factor_ids(m)
    d = bumped_rf_sensitivities(frn, m, rf).delta_per_bp.to_numpy()
    grid = build_parallel_grid(frn, m, rf, d, NODES, rf_axes=[m.curve_of_rf(r) for r in rf])
    assert len(grid.axis_names) == 2 and grid.pnl.shape == (len(NODES), len(NODES))
    sc = shocks([10.0, -20.0, 7.5], [-5.0, 20.0, 12.5])  # last one sits between nodes
    pnl, coord, flag = grid.apply(sc)
    assert coord.shape == (3, 2)
    full = full_revaluation_pnl(frn, m, sc)
    assert pnl[:2] == pytest.approx(full[:2], abs=1e-6)  # on grid nodes: exact
    assert pnl[2] == pytest.approx(full[2], rel=1e-3)    # bilinear between nodes
    assert not flag.any()
    # a pure basis move (SOFR +25, TSY flat) loses money for the short FRN
    assert grid.apply(shocks([0.0], [25.0]))[0][0] < 0


def test_interp2_bilinear_and_extrapolation_flag():
    x, y = np.array([0.0, 1.0]), np.array([0.0, 2.0])
    v = np.array([[0.0, 2.0], [1.0, 3.0]])  # v = x + y
    z, out = interp2_with_flag(x, y, v, np.array([0.5, 2.0]), np.array([1.0, 1.0]))
    assert z == pytest.approx([1.5, 3.0]) and out.tolist() == [False, True]
    with pytest.raises(ValueError):
        interp2_with_flag(x, y, v, np.array([2.0]), np.array([1.0]), policy="ERROR")


def test_registry_builds_frn_from_terms_row():
    row = {"position_id": "P", "trade_id": "T", "instrument_id": "I", "product_type": "FLOATING_RATE_BOND",
           "currency": "USD", "notional": 1e6, "index_id": "USD_SOFR_3M", "spread_bp": "45",
           "reset_frequency": "4", "fixing_lag_days": "2", "issue_date": date(2025, 9, 15),
           "maturity_date": date(2030, 9, 15), "day_count": "ACT/360",
           "business_day_convention": "MODIFIED_FOLLOWING", "calendar_id": "USNY",
           "projection_curve_id": "USD_SOFR", "discount_curve_id": "USD_SOFR"}
    inst = build_instrument(row)
    assert isinstance(inst, FloatingRateBond) and inst.spread_bp == 45.0 and inst.reset_frequency == 4
