"""Cash equity: linear in its own price; a foreign stock adds FX risk, FX gamma and a cross-gamma."""

import numpy as np
import pytest

from pnl_engine.curves import MarketState, ScenarioShocks
from pnl_engine.methods import (
    apply_ladders,
    build_ladders,
    build_parallel_grid,
    bumped_rf_sensitivities,
    frtb_eq_deltas,
    frtb_fx_deltas,
    full_revaluation_pnl,
)
from pnl_engine.products import Equity, build_instrument

from .conftest import VAL_DATE

TECH_RF, ENERGY_RF, FX_RF = "EQ.DEMO_TECH_US.SPOT", "EQ.DEMO_ENERGY_CA.SPOT", "FX.USDCAD.SPOT"
REL_NODES = [-0.20, -0.10, -0.05, -0.02, -0.01, 0.0, 0.01, 0.02, 0.05, 0.10, 0.20]


def eq_market(usdcad: float = 1.3950) -> MarketState:
    return MarketState(VAL_DATE, {}, {}, {}, {}, {"USDCAD": usdcad}, {TECH_RF, ENERGY_RF, FX_RF},
                       {"DEMO_TECH_US": 182.40, "DEMO_ENERGY_CA": 48.60})


def tech(**kw) -> Equity:
    args = dict(position_id="POS-0012", trade_id="TRD-EQ-0012", instrument_id="DEMO-EQ-TECH-US", currency="USD",
                notional=50_000.0, equity_id="DEMO_TECH_US", price_currency="USD", frtb_bucket="8")
    args.update(kw)
    return Equity(**args)


def energy(**kw) -> Equity:
    args = dict(position_id="POS-0014", trade_id="TRD-EQ-0014", instrument_id="DEMO-EQ-ENERGY-CA", currency="USD",
                notional=120_000.0, equity_id="DEMO_ENERGY_CA", price_currency="CAD", fx_pair="USDCAD",
                frtb_bucket="7")
    args.update(kw)
    return Equity(**args)


def test_pv_is_shares_times_price_and_short_is_negative():
    m = eq_market()
    assert tech().present_value(m) == pytest.approx(50_000 * 182.40)
    assert tech(notional=-50_000.0).present_value(m) == pytest.approx(-50_000 * 182.40)
    assert tech().risk_factor_ids(m) == [TECH_RF] and tech().direction == "LONG"


def test_domestic_stock_is_exactly_linear_and_all_deltas_agree():
    m, e = eq_market(), tech()
    pnl = full_revaluation_pnl(e, m, ScenarioShocks([TECH_RF], [[-0.30], [0.05]]))
    assert pnl == pytest.approx(np.array([-0.30, 0.05]) * e.present_value(m))
    s = bumped_rf_sensitivities(e, m, e.risk_factor_ids(m)).iloc[0]
    assert s.delta_per_bp == pytest.approx(e.present_value(m)) and abs(s.gamma_per_bp2) < 1e-3
    assert frtb_eq_deltas(e, m).delta_per_unit.iloc[0] == pytest.approx(e.present_value(m))


def test_cad_stock_is_converted_at_the_shocked_usdcad():
    m, e = eq_market(), energy()
    assert e.divides_by_fx and e.risk_factor_ids(m) == [ENERGY_RF, FX_RF]
    assert e.present_value(m) == pytest.approx(120_000 * 48.60 / 1.3950)
    pnl = full_revaluation_pnl(e, m, ScenarioShocks([ENERGY_RF, FX_RF], [[-0.10, 0.05]]))[0]
    assert pnl == pytest.approx(120_000 * 48.60 * 0.9 / (1.3950 * 1.05) - e.present_value(m))


def test_cad_stock_fx_gamma_and_cross_gamma():
    m, e = eq_market(), energy()
    pv = e.present_value(m)
    s = bumped_rf_sensitivities(e, m, e.risk_factor_ids(m)).set_index("rf_id")
    assert s.loc[ENERGY_RF, "delta_per_bp"] == pytest.approx(pv)
    assert s.loc[FX_RF, "delta_per_bp"] == pytest.approx(-pv, rel=2e-4)  # PV / (1 + r): -PV, plus h^2 noise
    assert s.loc[FX_RF, "gamma_per_bp2"] == pytest.approx(2 * pv, rel=1e-3)
    # FRTB forward bump = central delta + gamma x 0.01 / 2
    assert frtb_fx_deltas(e, m).delta_per_unit.iloc[0] == pytest.approx(-pv + pv * 0.01, rel=1e-3)
    # cross-gamma d2PV / (d r_eq d r_fx) = -PV: a joint move is not the sum of the single moves
    h = 0.01
    rows = [[h, h], [h, -h], [-h, h], [-h, -h]]
    pp, pm, mp, mm = e.revalue(m, ScenarioShocks([ENERGY_RF, FX_RF], rows))
    assert (pp - pm - mp + mm) / (4 * h * h) == pytest.approx(-pv, rel=1e-3)


def test_two_dimensional_relative_grid_sees_the_cross_term_ladders_do_not():
    m, e = eq_market(), energy()
    rfs = e.risk_factor_ids(m)
    d = bumped_rf_sensitivities(e, m, rfs).delta_per_bp.to_numpy()
    axes = [m.axis_of_rf(r) for r in rfs]
    grid = build_parallel_grid(e, m, rfs, d, [0.0], axes, set(rfs), REL_NODES)
    assert grid.axis_names == [f"RELATIVE_SHIFT:{ENERGY_RF}", f"RELATIVE_SHIFT:{FX_RF}"]
    assert grid.pnl.shape == (11, 11)
    sh = ScenarioShocks(rfs, [[-0.10, 0.05]])  # both on grid nodes
    full = full_revaluation_pnl(e, m, sh)[0]
    assert grid.apply(sh)[0][0] == pytest.approx(full)
    lad = apply_ladders(build_ladders(e, m, rfs, [0.0], {r: REL_NODES for r in rfs}), sh)[0][0]
    assert abs(lad - full) > 10_000  # misses the -PV x (-10%) x (+5%) cross term (~21k)


def test_registry_and_validation():
    row = dict(position_id="P", trade_id="T", instrument_id="I", product_type="EQUITY", currency="USD",
               notional=120_000, equity_id="DEMO_ENERGY_CA", price_currency="CAD", fx_pair="USDCAD",
               frtb_bucket=7)
    inst = build_instrument(row)
    assert isinstance(inst, Equity) and inst.frtb_bucket == "7"
    assert build_instrument({**row, "price_currency": "USD", "fx_pair": float("nan")}).fx_pair is None
    with pytest.raises(ValueError, match="fx_pair"):
        energy(fx_pair=None)
    with pytest.raises(ValueError, match="no FX pair"):
        tech(fx_pair="USDCAD")
