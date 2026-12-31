"""European equity option: Black-Scholes pricing, greeks, FRTB vega and the spot x vol grid."""

from datetime import date

import numpy as np
import pytest

from pnl_engine.curves import MarketState, ScenarioShocks, VolCurve, ZeroCurve
from pnl_engine.frtb import EQ_VEGA_VERTEX_LABELS, EQ_VEGA_VERTEX_TENORS, tenor_label_to_years
from pnl_engine.methods import (
    apply_ladders,
    build_ladders,
    build_parallel_grid,
    bumped_rf_sensitivities,
    frtb_eq_deltas,
    frtb_eq_vegas,
    full_revaluation_pnl,
    limit_grid_axes,
)
from pnl_engine.products import EquityOption, build_instrument

from .conftest import TENORS, VAL_DATE

SOFR = [0.0393, 0.0390, 0.0383, 0.0368, 0.0352, 0.0347, 0.0350, 0.0360, 0.0375, 0.0408, 0.0410]
SOFR_RFS = [f"IR.USD.SOFR.ZERO.{t}" for t in TENORS]
VOL_TENORS = ["1M", "3M", "6M", "1Y", "2Y"]
VOL_RFS = [f"EQ.DEMO_TECH_US.VOL.{t}" for t in VOL_TENORS]
SPOT_RF = "EQ.DEMO_TECH_US.SPOT"
REL_NODES = [-0.20, -0.10, -0.05, -0.02, -0.01, 0.0, 0.01, 0.02, 0.05, 0.10, 0.20]
VOL_NODES = [-1500, -1000, -500, -200, -100, 0, 100, 200, 500, 1000, 1500]


def opt_market(spot: float = 182.40, vols=(0.34, 0.32, 0.31, 0.30, 0.295)) -> MarketState:
    t = np.array([tenor_label_to_years(x) for x in TENORS])
    vt = np.array([tenor_label_to_years(x) for x in VOL_TENORS])
    curve = ZeroCurve("USD_SOFR", "USD", tuple(TENORS), t, np.array(SOFR))
    vc = VolCurve("DEMO_TECH_US_VOL", "DEMO_TECH_US", tuple(VOL_TENORS), vt, np.array(vols))
    return MarketState(VAL_DATE, {"USD_SOFR": curve}, {}, {"USD_SOFR": (SOFR_RFS, np.eye(len(TENORS)))}, {}, {},
                       {SPOT_RF}, {"DEMO_TECH_US": spot}, {"DEMO_TECH_US": vc},
                       {"DEMO_TECH_US": (VOL_RFS, np.eye(len(VOL_TENORS)))})


def call(**kw) -> EquityOption:
    args = dict(position_id="POS-0015", trade_id="TRD-EQO-0015", instrument_id="DEMO-EQO-TECH-C190-20270618",
                currency="USD", notional=400.0, equity_id="DEMO_TECH_US", option_type="CALL", strike=190.0,
                expiry_date=date(2027, 6, 18), contract_multiplier=100.0, price_currency="USD",
                discount_curve_id="USD_SOFR", frtb_bucket="8")
    args.update(kw)
    return EquityOption(**args)


def test_put_call_parity_and_intrinsic_bounds():
    m = opt_market()
    c, p = call(), call(option_type="PUT")
    t = c.time_to_expiry(m)
    df = m.curve("USD_SOFR").discount_factor([t])[0]
    # C - P = Q (S - K DF): forward contract on 40,000 shares
    assert c.present_value(m) - p.present_value(m) == pytest.approx(40_000 * (182.40 - 190.0 * df))
    assert c.present_value(m) > max(c.intrinsic_value(m), 0.0) and p.present_value(m) > p.intrinsic_value(m)
    assert call(notional=-400.0).present_value(m) == pytest.approx(-c.present_value(m))  # short = minus long
    assert c.implied_vol(m) == pytest.approx(np.interp(t, [0.5, 1.0], [0.31, 0.30]))


def test_risk_factors_and_bumped_greeks_match_black_scholes():
    m, c = opt_market(), call()
    rfs = c.risk_factor_ids(m)
    assert rfs == [SPOT_RF, "EQ.DEMO_TECH_US.VOL.6M", "EQ.DEMO_TECH_US.VOL.1Y",
                   "IR.USD.SOFR.ZERO.6M", "IR.USD.SOFR.ZERO.1Y"]
    g = c.greeks(m)
    s = bumped_rf_sensitivities(c, m, rfs).set_index("rf_id")
    assert s.loc[SPOT_RF, "delta_per_bp"] == pytest.approx(g["cash_delta"], rel=1e-3)
    assert s.loc[SPOT_RF, "gamma_per_bp2"] == pytest.approx(g["gamma_rel"], rel=1e-3)
    vega_bp = s.loc[["EQ.DEMO_TECH_US.VOL.6M", "EQ.DEMO_TECH_US.VOL.1Y"], "delta_per_bp"].sum()
    assert vega_bp * 100 == pytest.approx(g["vega_per_volpt"], rel=1e-4)  # 1 vol point = 100bp of vol
    assert s.loc["IR.USD.SOFR.ZERO.6M", "delta_per_bp"] > 0  # long call: rho > 0


def test_frtb_vega_is_vega_times_implied_vol_on_the_option_vertices():
    m, c = opt_market(), call()
    v = frtb_eq_vegas(c, m, EQ_VEGA_VERTEX_LABELS, EQ_VEGA_VERTEX_TENORS)
    assert list(v.vertex) == ["0.5Y", "1Y"]  # 0.56Y expiry splits between the 0.5Y and 1Y vertices
    assert v.vega_per_bp.sum() * 100 == pytest.approx(c.greeks(m)["vega_per_volpt"], rel=1e-4)
    assert np.allclose(v.frtb_value, v.vega_per_bp * 1e4 * c.implied_vol(m))
    short = call(expiry_date=date(2026, 12, 18), notional=-300.0)  # 1 month: everything on 0.5Y
    vs = frtb_eq_vegas(short, m, EQ_VEGA_VERTEX_LABELS, EQ_VEGA_VERTEX_TENORS)
    assert list(vs.vertex) == ["0.5Y"] and vs.vega_per_bp.iloc[0] < 0
    # FRTB delta is a forward 1% bump: central delta + gamma x 0.01 / 2
    d = frtb_eq_deltas(c, m).delta_per_unit.iloc[0]
    assert d == pytest.approx(c.greeks(m)["cash_delta"] + c.greeks(m)["gamma_rel"] * 0.005, rel=2e-3)


def test_vol_is_floored_and_shocked_vol_reprices_like_black_scholes():
    m, c = opt_market(), call()
    up = c.revalue(m, ScenarioShocks(VOL_RFS, [[500.0] * 5]))[0]  # +5 vol points on every pillar
    assert up == pytest.approx(call().present_value(opt_market(vols=(0.39, 0.37, 0.36, 0.35, 0.345))))
    floored = c.revalue(m, ScenarioShocks(VOL_RFS, [[-5000.0] * 5]))[0]  # -50 points -> floor
    # out of the money with (almost) no vol: worth (almost) nothing, but never NaN or negative
    assert 0.0 <= floored < 1.0


def test_three_dimensional_grid_is_exact_on_nodes_and_sees_vanna():
    m, c = opt_market(), call()
    rfs = c.risk_factor_ids(m)
    d = bumped_rf_sensitivities(c, m, rfs).delta_per_bp.to_numpy()
    axes = [m.axis_of_rf(r) for r in rfs]
    assert axes == [SPOT_RF, "DEMO_TECH_US_VOL", "DEMO_TECH_US_VOL", "USD_SOFR", "USD_SOFR"]
    grid = build_parallel_grid(c, m, rfs, d, [-50.0, 0.0, 50.0], axes, {SPOT_RF}, REL_NODES,
                               {"DEMO_TECH_US_VOL": VOL_NODES})
    assert grid.axis_names == [f"RELATIVE_SHIFT:{SPOT_RF}", "PARALLEL_SHIFT_BP:DEMO_TECH_US_VOL",
                               "PARALLEL_SHIFT_BP:USD_SOFR"]
    assert grid.pnl.shape == (11, 11, 3)
    sh = ScenarioShocks(rfs, [[-0.20, 1500.0, 1500.0, 0.0, 0.0]])  # crash + vol spike, on grid nodes
    full = full_revaluation_pnl(c, m, sh)[0]
    assert grid.apply(sh)[0][0] == pytest.approx(full)
    shifts = {SPOT_RF: REL_NODES, **{r: VOL_NODES for r in rfs[1:3]}}
    lad = apply_ladders(build_ladders(c, m, rfs, [-50.0, 0.0, 50.0], shifts), sh)[0][0]
    assert abs(lad - full) > 50_000  # the ladders add spot and vol moves: no vanna


def test_axis_budget_drops_the_smallest_curve():
    axes = ["EQ.X.SPOT", "FX.USDCAD.SPOT", "X_VOL", "X_VOL", "CAD_CORRA", "CAD_CORRA"]
    keep, dropped = limit_grid_axes(axes, np.array([1e6, -2e5, 300.0, 50.0, -80.0, -5.0]), {"CAD_CORRA"})
    assert dropped == ["CAD_CORRA"] and keep.tolist() == [True, True, True, True, False, False]
    keep, dropped = limit_grid_axes(axes[:4], np.ones(4), {"CAD_CORRA"})
    assert dropped == [] and keep.all()
    with pytest.raises(ValueError, match="non-curve"):
        limit_grid_axes(["A", "B", "C", "D"], np.ones(4), set())


def test_registry_and_validation():
    row = dict(position_id="P", trade_id="T", instrument_id="I", product_type="EQUITY_OPTION", currency="USD",
               notional=600, equity_id="DEMO_ENERGY_CA", option_type="put", strike=46.0, expiry_date="2027-12-17",
               contract_multiplier=100, price_currency="CAD", discount_curve_id="CAD_CORRA",
               exercise_style="EUROPEAN", fx_pair="USDCAD", frtb_bucket=7)
    inst = build_instrument(row)
    assert isinstance(inst, EquityOption) and inst.option_type == "PUT" and inst.frtb_bucket == "7"
    assert inst.divides_by_fx and inst.quantity == 60_000 and inst.direction == "LONG_PUT"
    with pytest.raises(ValueError, match="EUROPEAN"):
        call(exercise_style="AMERICAN")
    with pytest.raises(ValueError, match="CALL or PUT"):
        call(option_type="STRADDLE")
    with pytest.raises(ValueError, match="expired"):
        call(expiry_date=date(2026, 11, 1)).present_value(opt_market())
