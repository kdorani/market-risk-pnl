"""Bump-and-revalue sensitivities computed by the engine itself.

Used for (a) reconciling the FRTB / front-office sensitivity feeds, and (b) the delta
weights that define the grid coordinate. Canonical conventions:

* delta_per_bp  = dPV for a +1bp shift  (negative for a long bond)
* gamma_per_bp2 = d2PV / d(bp)^2
For FX spot risk factors (relative shocks) the same columns hold dPV per unit relative move
and d2PV per (unit relative move)^2; for implied-vol risk factors dPV per +1bp of vol (vega) and
d2PV per (bp of vol)^2 (volga).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from ..curves import MarketState, ScenarioShocks
from ..products.base import Instrument


def bumped_rf_sensitivities(
    instrument: Instrument, market: MarketState, rf_ids: list[str], bump_bp: float = 1.0
) -> pd.DataFrame:
    """Central-difference delta and diagonal gamma for each scenario risk factor.

    Rate risk factors are bumped by ``bump_bp`` (bp); FX and equity spot risk factors (RELATIVE
    shocks) by a 1% relative move. Results are always per canonical unit of the risk factor, so for an FX
    spot ``delta_per_bp`` is dPV per unit relative move (= PnL of a +100% move if linear) and
    ``gamma_per_bp2`` is d2PV / d(rel)^2; the column names keep the rates wording.
    """
    n = len(rf_ids)
    h = np.array([market.rf_bump_size(rf, bump_bp) for rf in rf_ids])
    rows = np.zeros((2 * n, n))
    for i in range(n):
        rows[2 * i, i] = +h[i]
        rows[2 * i + 1, i] = -h[i]
    pv = instrument.revalue(market, ScenarioShocks(rf_ids, rows))
    base = instrument.present_value(market)
    up, down = pv[0::2], pv[1::2]
    return pd.DataFrame(
        {
            "rf_id": rf_ids,
            "delta_per_bp": (up - down) / (2.0 * h),
            "gamma_per_bp2": (up - 2.0 * base + down) / h**2,
        }
    )


def frtb_fx_deltas(instrument, market: MarketState, bump_rel: float = 0.01, prefix: str = "FX.") -> pd.DataFrame:
    """FRTB FX delta (MAR21.24): forward 1% relative bump of each FX spot risk factor,
    s = (V(1.01 FX) - V(FX)) / 0.01, i.e. per unit of relative move. With prefix "EQ." the same
    definition gives the FRTB equity delta (MAR21.21)."""
    fx_rfs = [rf for rf in instrument.risk_factor_ids(market) if market.is_relative_rf(rf) and rf.startswith(prefix)]
    if not fx_rfs:
        return pd.DataFrame(columns=["rf_id", "delta_per_unit"])
    rows = np.vstack([np.zeros(len(fx_rfs)), np.eye(len(fx_rfs)) * bump_rel])
    pv = instrument.revalue(market, ScenarioShocks(fx_rfs, rows))
    return pd.DataFrame({"rf_id": fx_rfs, "delta_per_unit": (pv[1:] - pv[0]) / bump_rel})


def frtb_vertex_deltas(
    instrument, market: MarketState, curve_id: str, vertex_labels: list[str],
    vertex_tenors: np.ndarray, bump_bp: float = 1.0,
) -> pd.DataFrame:
    """FRTB GIRR-style delta: forward 1bp bump of each vertex (triangular basis on the
    vertex grid), reported per bp. FRTB itself divides by 0.0001 (per unit of rate);
    the unit conversion happens in the sensitivity canonicalisation step.
    Only ``curve_id`` is bumped, so a two-curve instrument (e.g. an FRN projected on SOFR
    and discounted on Treasury) gets one separate set of vertex deltas per curve.
    """
    if not hasattr(instrument, "pv_with_basis_shifts"):
        return pd.DataFrame(columns=["curve_id", "vertex", "delta_per_bp"])
    n = len(vertex_tenors)
    shifts = np.vstack([np.zeros(n), np.eye(n) * bump_bp])
    pv = instrument.pv_with_basis_shifts(market, np.asarray(vertex_tenors), shifts, curve_id=curve_id)
    return pd.DataFrame(
        {
            "curve_id": curve_id,
            "vertex": vertex_labels,
            "delta_per_bp": (pv[1:] - pv[0]) / bump_bp,
        }
    )


def frtb_eq_deltas(instrument, market: MarketState, bump_rel: float = 0.01) -> pd.DataFrame:
    """FRTB equity delta (MAR21.21): (V(1.01 EQ) - V(EQ)) / 0.01 per equity spot risk factor."""
    return frtb_fx_deltas(instrument, market, bump_rel, prefix="EQ.")


def frtb_eq_vegas(
    instrument, market: MarketState, vertex_labels: list[str], vertex_tenors: np.ndarray,
    bump_bp: float = 1.0,
) -> pd.DataFrame:
    """FRTB equity vega (MAR21.25): vega x implied vol, per option-maturity vertex.

    The option's vega is allocated to the vega vertices (0.5Y, 1Y, 3Y, 5Y, 10Y) by a forward bump
    of the implied vol at each vertex (triangular basis on the vertex grid, flat outside it), so an
    option between two vertices splits its vega linearly and one before 0.5Y puts all of it on 0.5Y.

    Returns ``vega_per_bp`` (dPV per +1bp of vol at that vertex, the engine's canonical unit),
    ``implied_vol`` (decimal, the option's vol at expiry) and ``frtb_value`` = vega per unit of vol
    x implied vol, the number FRTB reports.
    """
    cols = ["vertex", "vega_per_bp", "implied_vol", "frtb_value"]
    if not hasattr(instrument, "pv_with_vol_basis_shifts"):
        return pd.DataFrame(columns=cols)
    n = len(vertex_tenors)
    shifts = np.vstack([np.zeros(n), np.eye(n) * bump_bp])
    pv = instrument.pv_with_vol_basis_shifts(market, np.asarray(vertex_tenors), shifts)
    vega_bp = (pv[1:] - pv[0]) / bump_bp
    vol = instrument.implied_vol(market)
    out = pd.DataFrame({"vertex": vertex_labels, "vega_per_bp": vega_bp, "implied_vol": vol,
                        "frtb_value": vega_bp * 1e4 * vol})
    return out[out["vega_per_bp"].abs() > 1e-9].reset_index(drop=True)
