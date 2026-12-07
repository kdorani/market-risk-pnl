"""FX forward: covered interest parity, sign convention, FX / rate risk and the 3-D grid."""

from datetime import date

import numpy as np
import pytest

from pnl_engine.conventions import HolidayCalendar
from pnl_engine.curves import MarketState, ScenarioShocks, ZeroCurve
from pnl_engine.frtb import GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS, tenor_label_to_years
from pnl_engine.methods import (
    apply_ladders,
    build_ladders,
    build_parallel_grid,
    bumped_rf_sensitivities,
    frtb_fx_deltas,
    frtb_vertex_deltas,
    full_revaluation_pnl,
    interp2_with_flag,
    interpn_with_flag,
)
from pnl_engine.products import FxForward, build_instrument

from .conftest import TENORS, VAL_DATE

SOFR_ZEROS = [0.0393, 0.0390, 0.0383, 0.0368, 0.0352, 0.0347, 0.0350, 0.0360, 0.0375, 0.0408, 0.0410]
EUR_ZEROS = [0.0193, 0.0192, 0.0190, 0.0189, 0.0195, 0.0203, 0.0218, 0.0232, 0.0248, 0.0265, 0.0262]
SPOT = 1.1580
FX_RF = "FX.EURUSD.SPOT"
EUR_RF = [f"IR.EUR.ESTR.ZERO.{t}" for t in TENORS]
USD_RF = [f"IR.USD.SOFR.ZERO.{t}" for t in TENORS]
ALL_RF = [FX_RF, *EUR_RF, *USD_RF]


def fx_market(spot: float = SPOT) -> MarketState:
    tenors = np.array([tenor_label_to_years(t) for t in TENORS])
    curves = {"EUR_ESTR": ZeroCurve("EUR_ESTR", "EUR", tuple(TENORS), tenors, np.array(EUR_ZEROS)),
              "USD_SOFR": ZeroCurve("USD_SOFR", "USD", tuple(TENORS), tenors, np.array(SOFR_ZEROS))}
    node_rf = {"EUR_ESTR": (EUR_RF, np.eye(len(TENORS))), "USD_SOFR": (USD_RF, np.eye(len(TENORS)))}
    cal = HolidayCalendar.from_dates("USNY", [])
    return MarketState(VAL_DATE, curves, {"USNY": cal}, node_rf, {}, {"EURUSD": spot}, {FX_RF})


def make_fwd(**overrides) -> FxForward:
    kw = dict(
        position_id="POS-0009", trade_id="TRD-FXF-0009", instrument_id="DEMO-FXF-BUY-EURUSD-20270616",
        currency="USD", notional=10_000_000.0, currency_pair="EURUSD", base_currency="EUR",
        quote_currency="USD", forward_rate=1.1650, delivery_date=date(2027, 6, 16),
        base_discount_curve_id="EUR_ESTR", quote_discount_curve_id="USD_SOFR",
    )
    kw.update(overrides)
    return FxForward(**kw)


def scen(fx: list[float], eur_bp: list[float], usd_bp: list[float]) -> ScenarioShocks:
    """One scenario per triple: relative spot move (decimal) + parallel EUR and USD curve shifts."""
    rows = [[f] + [e] * len(TENORS) + [u] * len(TENORS) for f, e, u in zip(fx, eur_bp, usd_bp, strict=True)]
    return ScenarioShocks(ALL_RF, np.array(rows, dtype=float))


def test_pv_formula_and_covered_interest_parity():
    m, f = fx_market(), make_fwd()
    d = f.discount_factors(m)
    t = f.time_to_delivery(m)
    assert d["df_base"] == pytest.approx(np.exp(-np.interp(t, [0.5, 1.0], [0.0190, 0.0189]) * t))
    fwd = f.market_forward_rate(m)
    assert fwd == pytest.approx(SPOT * d["df_base"] / d["df_quote"])
    assert fwd > SPOT  # USD rates above EUR rates -> EUR trades at a forward premium
    pv = f.present_value(m)
    assert pv == pytest.approx(f.notional * (SPOT * d["df_base"] - f.forward_rate * d["df_quote"]))
    assert pv == pytest.approx(f.notional * d["df_quote"] * (fwd - f.forward_rate))
    assert f.cashflows(m)["pv"].sum() == pytest.approx(pv)


def test_at_market_forward_is_worth_zero_and_buy_sell_are_symmetric():
    m = fx_market()
    k = make_fwd().market_forward_rate(m)
    assert make_fwd(forward_rate=k).present_value(m) == pytest.approx(0.0, abs=1e-6)
    buy, sell = make_fwd(), make_fwd(notional=-10_000_000.0)
    assert buy.present_value(m) == pytest.approx(-sell.present_value(m))
    assert (buy.direction, sell.direction) == ("BUY_EUR", "SELL_EUR")


def test_spot_shock_is_exactly_linear():
    m, f = fx_market(), make_fwd()
    pnl = full_revaluation_pnl(f, m, scen([-0.10, 0.05], [0, 0], [0, 0]))
    assert pnl == pytest.approx(np.array([-0.10, 0.05]) * f.fx_delta(m))
    # the same as repricing with a moved spot
    assert pnl[0] == pytest.approx(f.present_value(fx_market(SPOT * 0.9)) - f.present_value(m))


def test_rate_risk_has_opposite_signs_on_the_two_curves():
    m, f = fx_market(), make_fwd()
    t = f.time_to_delivery(m)
    d = f.discount_factors(m)
    eur = frtb_vertex_deltas(f, m, "EUR_ESTR", GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS)
    usd = frtb_vertex_deltas(f, m, "USD_SOFR", GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS)
    # buy EUR: EUR rates up -> EUR leg worth less; USD rates up -> USD payable worth less
    assert eur.delta_per_bp.sum() == pytest.approx(-f.notional * SPOT * d["df_base"] * t * 1e-4, rel=1e-3)
    assert usd.delta_per_bp.sum() == pytest.approx(f.notional * f.forward_rate * d["df_quote"] * t * 1e-4, rel=1e-3)
    assert set(eur[eur.delta_per_bp.abs() > 1e-6].vertex) == {"0.5Y", "1Y"}  # T = 0.56Y


def test_engine_fx_sensitivities_are_per_unit_relative_move():
    m, f = fx_market(), make_fwd()
    rf_ids = f.risk_factor_ids(m)
    assert rf_ids[0] == FX_RF and set(rf_ids[1:]) == {"IR.EUR.ESTR.ZERO.6M", "IR.EUR.ESTR.ZERO.1Y",
                                                      "IR.USD.SOFR.ZERO.6M", "IR.USD.SOFR.ZERO.1Y"}
    s = bumped_rf_sensitivities(f, m, rf_ids).set_index("rf_id")
    assert s.loc[FX_RF, "delta_per_bp"] == pytest.approx(f.fx_delta(m), rel=1e-12)
    assert abs(s.loc[FX_RF, "gamma_per_bp2"]) < 1e-3  # linear in spot
    assert frtb_fx_deltas(f, m).delta_per_unit.iloc[0] == pytest.approx(f.fx_delta(m))


def test_three_dimensional_grid_captures_the_spot_rate_cross_term():
    m, f = fx_market(), make_fwd()
    rf_ids = f.risk_factor_ids(m)
    s = bumped_rf_sensitivities(f, m, rf_ids)
    axes = [m.axis_of_rf(rf) for rf in rf_ids]
    nodes_bp = [-100, -50, -20, 0, 20, 50, 100]
    rel_nodes = [-0.10, -0.05, -0.02, 0.0, 0.02, 0.05, 0.10]
    grid = build_parallel_grid(f, m, rf_ids, s.delta_per_bp.to_numpy(), nodes_bp, axes, {FX_RF}, rel_nodes)
    assert grid.pnl.shape == (7, 7, 7)
    assert grid.axis_names == [f"RELATIVE_SHIFT:{FX_RF}", "PARALLEL_SHIFT_BP:EUR_ESTR", "PARALLEL_SHIFT_BP:USD_SOFR"]
    sh = scen([-0.08, 0.03, 0.10], [40, -15, 100], [-30, 10, 100])
    full = full_revaluation_pnl(f, m, sh)
    pnl, coord, flag = grid.apply(sh)
    assert coord.shape == (3, 3) and not flag.any()
    assert pnl == pytest.approx(full, abs=60.0)  # chord error only
    # ladders add the spot and rate effects separately: they miss N * S * dDF_EUR * x
    lads = build_ladders(f, m, rf_ids, nodes_bp, {FX_RF: rel_nodes})
    lad_pnl, _, _ = apply_ladders(lads, sh)
    assert abs(lad_pnl[0] - full[0]) > 5 * abs(pnl[0] - full[0])


def test_interpn_matches_bilinear_and_is_exact_for_multilinear_functions():
    x, y, z = np.array([-1.0, 0.0, 2.0]), np.array([0.0, 1.0, 3.0, 4.0]), np.array([-2.0, 5.0])
    v2 = np.add.outer(x, y) ** 2
    pts = np.array([[-0.5, 0.2], [1.5, 3.9], [3.0, -1.0]])  # last point extrapolates
    a, fa = interp2_with_flag(x, y, v2, pts[:, 0], pts[:, 1])
    b, fb = interpn_with_flag([x, y], v2, pts)
    assert a == pytest.approx(b) and (fa == fb).all()

    def f(px, py, pz):
        return 1 + 2 * px - py + 0.5 * pz + 3 * px * py * pz

    v3 = f(*np.meshgrid(x, y, z, indexing="ij"))
    p3 = np.array([[0.3, 2.2, 1.0], [-0.9, 0.5, 4.5]])
    out, flag = interpn_with_flag([x, y, z], v3, p3)
    assert out == pytest.approx(f(p3[:, 0], p3[:, 1], p3[:, 2])) and not flag.any()


CAD_ZEROS = [0.0224, 0.0224, 0.0225, 0.0228, 0.0234, 0.0245, 0.0262, 0.0280, 0.0298, 0.0322, 0.0330]
CAD_SPOT = 1.3950
CAD_FX_RF = "FX.USDCAD.SPOT"
CAD_RF = [f"IR.CAD.CORRA.ZERO.{t}" for t in TENORS]


def usdcad_market(spot: float = CAD_SPOT) -> MarketState:
    m = fx_market()
    tenors = np.array([tenor_label_to_years(t) for t in TENORS])
    m.curves["CAD_CORRA"] = ZeroCurve("CAD_CORRA", "CAD", tuple(TENORS), tenors, np.array(CAD_ZEROS))
    m.curve_node_rf["CAD_CORRA"] = (CAD_RF, np.eye(len(TENORS)))
    m.fx_spots["USDCAD"] = spot
    m.relative_rfs.add(CAD_FX_RF)
    return m


def make_usdcad(**overrides) -> FxForward:
    kw = dict(position_id="POS-0011", trade_id="TRD-FXF-0011", instrument_id="DEMO-FXF-SELL-USDCAD-20270915",
              currency="USD", notional=-8_000_000.0, currency_pair="USDCAD", base_currency="USD",
              quote_currency="CAD", forward_rate=1.3890, delivery_date=date(2027, 9, 15),
              base_discount_curve_id="USD_SOFR", quote_discount_curve_id="CAD_CORRA")
    kw.update(overrides)
    return FxForward(**kw)


def test_usdcad_is_reported_in_usd_by_dividing_by_spot():
    m, f = usdcad_market(), make_usdcad()
    assert f.reports_in_base
    d = f.discount_factors(m)
    pv_cad = f.notional * (CAD_SPOT * d["df_base"] - f.forward_rate * d["df_quote"])
    assert f.present_value(m) == pytest.approx(pv_cad / CAD_SPOT)
    assert f.market_forward_rate(m) < CAD_SPOT  # USD rates > CAD rates: USD at a forward discount
    assert f.present_value(m) > 0  # sold USD at 1.3890, above today's forward
    assert f.cashflows(m)["pv"].sum() == pytest.approx(f.present_value(m))
    # repricing on a moved spot: the CAD leg is converted back at the new spot
    up = usdcad_market(CAD_SPOT * 1.05)
    pnl = full_revaluation_pnl(f, m, ScenarioShocks([CAD_FX_RF], [[0.05]]))[0]
    assert pnl == pytest.approx(f.present_value(up) - f.present_value(m))


def test_usdcad_fx_risk_is_convex_and_forward_delta_differs_from_central():
    m, f = usdcad_market(), make_usdcad()
    s = bumped_rf_sensitivities(f, m, f.risk_factor_ids(m)).set_index("rf_id")
    # central +-1% difference of 1 / (1 + r): exact up to a third-order term of about h^2 = 1e-4
    assert s.loc[CAD_FX_RF, "delta_per_bp"] == pytest.approx(f.fx_delta(m), rel=2e-4)
    assert f.fx_delta(m) < 0  # short USD: loses when USDCAD rises (CAD weakens)
    assert s.loc[CAD_FX_RF, "gamma_per_bp2"] == pytest.approx(f.fx_gamma(m), rel=1e-3)
    assert f.fx_gamma(m) > 0  # short USD / long CAD measured in USD: convex in the spot
    fwd_delta = frtb_fx_deltas(f, m).delta_per_unit.iloc[0]  # FRTB: forward 1% bump
    assert fwd_delta - f.fx_delta(m) == pytest.approx(0.5 * f.fx_gamma(m) * 0.01, rel=0.02)


def test_registry_and_validation():
    row = dict(position_id="P", trade_id="T", instrument_id="I", product_type="FX_FORWARD", currency="USD",
               notional=-6e6, currency_pair="EURUSD", base_currency="EUR", quote_currency="USD",
               forward_rate=1.1795, delivery_date="2027-11-24", base_discount_curve_id="EUR_ESTR",
               quote_discount_curve_id="USD_SOFR")
    inst = build_instrument(row)
    assert isinstance(inst, FxForward) and inst.time_to_delivery(fx_market()) == pytest.approx(1.0)
    with pytest.raises(ValueError, match="pair's currencies"):
        make_fwd(currency="CAD")
    with pytest.raises(ValueError, match="delivered"):
        make_fwd(delivery_date=date(2026, 11, 24)).present_value(fx_market())
