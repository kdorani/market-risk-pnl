"""Method 3: grid-based (pre-computed revaluation grid + interpolation).

For a rates product the grid axis is a parallel shift of all the risk factors the position
is exposed to. Each grid node is a full revaluation, done once per day. A scenario is mapped
to a single grid coordinate, the DV01-weighted average shock

    x_s = sum_i w_i * shock_{s,i},   w_i = delta_i / sum_j delta_j

which preserves the first-order (delta) PnL by construction and captures parallel convexity
from the revaluations, but compresses curve-shape information into one number. Linear
interpolation between nodes adds a chord error of about gamma * h^2 / 8 for node spacing h. Equity / FX options will use
multi-dimensional grids (spot x vol) through the same structures.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from ..curves import MarketState, ScenarioShocks
from ..products.base import Instrument
#from .interpolation import interp_with_flag


@dataclass
class RevaluationGrid:
    position_id: str
    axis: str
    nodes: np.ndarray  # grid coordinates (bp)
    pnl: np.ndarray  # full-revaluation PnL at each node
    coord_rf_ids: list[str]  # risk factors that define the coordinate
    coord_weights: np.ndarray  # weights w_i (sum to 1)

    def coordinate(self, shocks: ScenarioShocks) -> np.ndarray:
        return shocks.matrix(self.coord_rf_ids) @ self.coord_weights

    def apply(self, shocks: ScenarioShocks, policy: str = "LINEAR_FLAG"):
        """Return (pnl, coordinate, extrapolated_mask) for every scenario."""
        x = self.coordinate(shocks)
        y, flag = interp_with_flag(self.nodes, self.pnl, x, policy)
        return y, x, flag


def coordinate_weights(deltas: np.ndarray) -> np.ndarray:
    """Delta weights; falls back to equal weights for a (near) delta-neutral position."""
    deltas = np.asarray(deltas, dtype=float)
    total = deltas.sum()
    if abs(total) < 1e-9 * max(1.0, np.abs(deltas).sum()):
        return np.full(len(deltas), 1.0 / len(deltas))
    return deltas / total


def build_parallel_grid(
    instrument: Instrument,
    market: MarketState,
    rf_ids: list[str],
    rf_deltas: np.ndarray,
    nodes_bp: list[float],
) -> RevaluationGrid:
    nodes = np.asarray(sorted(nodes_bp), dtype=float)
    shocks = ScenarioShocks(rf_ids, np.repeat(nodes[:, None], len(rf_ids), axis=1))
    pnl = instrument.revalue(market, shocks) - instrument.present_value(market)
    return RevaluationGrid(
        position_id=instrument.position_id,
        axis="PARALLEL_SHIFT_BP",
        nodes=nodes,
        pnl=pnl,
        coord_rf_ids=list(rf_ids),
        coord_weights=coordinate_weights(rf_deltas),
    )

###############################################################################
"""Method 4: ladder-based (one revaluation ladder per risk factor, results added up).

For each risk factor i the position is revalued at a set of shifts of *that factor only*
(all others at base). Scenario PnL = sum_i interp_i(shock_{s,i}).

Captures the full non-linearity of each factor on its own; misses interactions between
factors (cross-gamma), which is the difference to a multi-dimensional grid.
"""

@dataclass
class RevaluationLadder:
    position_id: str
    rf_id: str
    shifts: np.ndarray  # bp
    pnl: np.ndarray


def build_ladders(
    instrument: Instrument, market: MarketState, rf_ids: list[str], shifts_bp: list[float]
) -> list[RevaluationLadder]:
    shifts = np.asarray(sorted(shifts_bp), dtype=float)
    n_rf, n_sh = len(rf_ids), len(shifts)
    rows = np.zeros((n_rf * n_sh, n_rf))
    for i in range(n_rf):
        rows[i * n_sh:(i + 1) * n_sh, i] = shifts
    pnl = instrument.revalue(market, ScenarioShocks(rf_ids, rows)) - instrument.present_value(market)
    return [
        RevaluationLadder(instrument.position_id, rf, shifts, pnl[i * n_sh:(i + 1) * n_sh])
        for i, rf in enumerate(rf_ids)
    ]


def apply_ladders(
    ladders: list[RevaluationLadder], shocks: ScenarioShocks, policy: str = "LINEAR_FLAG"
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Return (total_pnl, contributions (n_scen x n_rf), extrapolated_any (n_scen,))."""
    contrib = np.zeros((shocks.n_scenarios, len(ladders)))
    flag = np.zeros(shocks.n_scenarios, dtype=bool)
    for j, lad in enumerate(ladders):
        x = shocks.matrix([lad.rf_id])[:, 0]
        contrib[:, j], f = interp_with_flag(lad.shifts, lad.pnl, x, policy)
        flag |= f
    return contrib.sum(axis=1), contrib, flag

###############################################################################
"""1-D interpolation with an explicit extrapolation policy and flag."""

EXTRAPOLATION_POLICIES = {"LINEAR_FLAG", "FLAT_FLAG", "ERROR"}

def interp_with_flag(
    nodes: np.ndarray, values: np.ndarray, x: np.ndarray, policy: str = "LINEAR_FLAG"
) -> tuple[np.ndarray, np.ndarray]:
    """Piecewise-linear interpolation. Returns (y, extrapolated_mask).

    Outside the node range: LINEAR_FLAG extends the end segments, FLAT_FLAG holds the end
    values, ERROR raises. Extrapolated points are always flagged so they can be reported
    (a silent extrapolation is a classic source of bad tail PnL).
    """
    if policy not in EXTRAPOLATION_POLICIES:
        raise ValueError(f"Unknown extrapolation policy {policy!r}")
    nodes = np.asarray(nodes, dtype=float)
    values = np.asarray(values, dtype=float)
    x = np.atleast_1d(np.asarray(x, dtype=float))
    order = np.argsort(nodes)
    nodes, values = nodes[order], values[order]
    y = np.interp(x, nodes, values)
    lo, hi = x < nodes[0], x > nodes[-1]
    extrapolated = lo | hi
    if extrapolated.any():
        if policy == "ERROR":
            raise ValueError(f"{int(extrapolated.sum())} point(s) outside [{nodes[0]}, {nodes[-1]}]")
        if policy == "LINEAR_FLAG" and len(nodes) >= 2:
            slope_lo = (values[1] - values[0]) / (nodes[1] - nodes[0])
            slope_hi = (values[-1] - values[-2]) / (nodes[-1] - nodes[-2])
            y[lo] = values[0] + slope_lo * (x[lo] - nodes[0])
            y[hi] = values[-1] + slope_hi * (x[hi] - nodes[-1])
    return y, extrapolated

