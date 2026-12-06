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


GRID_AXIS_PREFIX = "PARALLEL_SHIFT_BP"
MAX_GRID_AXES = 2  # grids grow as n_nodes ** n_axes: keep to 1-2 axes, use ladders beyond


@dataclass
class RevaluationGrid:
    """Revaluation grid with one axis per curve (1-D for single-curve products, 2-D for
    products priced on two curves, e.g. an FRN projected on SOFR and discounted on TSY).

    For a single axis the attributes keep their original meaning (``nodes``, ``pnl`` 1-D,
    ``coord_rf_ids`` / ``coord_weights``). For two axes ``pnl`` has shape (n_nodes, n_nodes):
    pnl[i, j] = PnL when axis 0 moves by nodes[i] and axis 1 by nodes[j].
    """

    position_id: str
    axis: str  # "PARALLEL_SHIFT_BP" (1-D) or "PARALLEL_SHIFT_BP:A|PARALLEL_SHIFT_BP:B" (2-D)
    nodes: np.ndarray  # grid coordinates (bp), the same on every axis
    pnl: np.ndarray  # full-revaluation PnL at each node (1-D or 2-D)
    coord_rf_ids: list[str]  # risk factors that define the coordinate(s)
    coord_weights: np.ndarray  # weights w_i; they sum to 1 within each axis
    coord_axis: list[str] | None = None  # axis name of each risk factor (None = single axis)

    @property
    def axis_names(self) -> list[str]:
        return self.axis.split("|")

    def coordinates(self, shocks: ScenarioShocks) -> np.ndarray:
        """Scenario coordinates, shape (n_scenarios, n_axes)."""
        m = shocks.matrix(self.coord_rf_ids)
        axes = self.coord_axis or [self.axis] * len(self.coord_rf_ids)
        cols = []
        for name in self.axis_names:
            mask = np.array([a == name for a in axes])
            cols.append(m[:, mask] @ self.coord_weights[mask])
        return np.column_stack(cols)

    def coordinate(self, shocks: ScenarioShocks) -> np.ndarray:
        c = self.coordinates(shocks)
        return c[:, 0] if c.shape[1] == 1 else c

    def apply(self, shocks: ScenarioShocks, policy: str = "LINEAR_FLAG"):
        """Return (pnl, coordinate, extrapolated_mask) for every scenario. ``coordinate`` is
        1-D for a single-axis grid and (n_scenarios, 2) for a two-axis grid."""
        c = self.coordinates(shocks)
        if c.shape[1] == 1:
            y, flag = interp_with_flag(self.nodes, self.pnl, c[:, 0], policy)
            return y, c[:, 0], flag
        y, flag = interp2_with_flag(self.nodes, self.nodes, self.pnl, c[:, 0], c[:, 1], policy)
        return y, c, flag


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
    rf_axes: list[str] | None = None,
) -> RevaluationGrid:
    """Grid of full revaluations under parallel shifts.

    ``rf_axes`` gives the axis (usually the curve id) of each risk factor. With one distinct
    axis (or None) this is the classic 1-D parallel grid; with two axes each curve gets its
    own parallel-shift axis and DV01 weights are computed within each curve. That avoids a
    meaningless coordinate when deltas on two curves offset each other.
    """
    nodes = np.asarray(sorted(nodes_bp), dtype=float)
    rf_deltas = np.asarray(rf_deltas, dtype=float)
    names = list(dict.fromkeys(rf_axes)) if rf_axes else []
    base = instrument.present_value(market)
    if len(names) <= 1:
        shocks = ScenarioShocks(rf_ids, np.repeat(nodes[:, None], len(rf_ids), axis=1))
        return RevaluationGrid(
            position_id=instrument.position_id, axis=GRID_AXIS_PREFIX, nodes=nodes,
            pnl=instrument.revalue(market, shocks) - base,
            coord_rf_ids=list(rf_ids), coord_weights=coordinate_weights(rf_deltas),
        )
    if len(names) > MAX_GRID_AXES:
        raise ValueError(f"{instrument.position_id}: {len(names)} grid axes requested (max {MAX_GRID_AXES})")
    axis_names = [f"{GRID_AXIS_PREFIX}:{n}" for n in names]
    rf_axis = [f"{GRID_AXIS_PREFIX}:{a}" for a in rf_axes]
    weights = np.zeros(len(rf_ids))
    for name in axis_names:
        mask = np.array([a == name for a in rf_axis])
        weights[mask] = coordinate_weights(rf_deltas[mask])
    n = len(nodes)
    rows = np.zeros((n * n, len(rf_ids)))
    on0 = np.array([a == axis_names[0] for a in rf_axis])
    for i in range(n):
        for j in range(n):
            rows[i * n + j, on0] = nodes[i]
            rows[i * n + j, ~on0] = nodes[j]
    pnl = (instrument.revalue(market, ScenarioShocks(rf_ids, rows)) - base).reshape(n, n)
    return RevaluationGrid(
        position_id=instrument.position_id, axis="|".join(axis_names), nodes=nodes, pnl=pnl,
        coord_rf_ids=list(rf_ids), coord_weights=weights, coord_axis=rf_axis,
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



def interp2_with_flag(
    x_nodes: np.ndarray, y_nodes: np.ndarray, values: np.ndarray, x: np.ndarray, y: np.ndarray,
    policy: str = "LINEAR_FLAG",
) -> tuple[np.ndarray, np.ndarray]:
    """Bilinear interpolation on a regular grid, values[i, j] at (x_nodes[i], y_nodes[j]).

    Outside the grid: LINEAR_FLAG extends the edge cells linearly, FLAT_FLAG clamps to the
    edge, ERROR raises. Returns (z, extrapolated_mask)."""
    if policy not in EXTRAPOLATION_POLICIES:
        raise ValueError(f"Unknown extrapolation policy {policy!r}")
    xn, yn = np.asarray(x_nodes, float), np.asarray(y_nodes, float)
    v = np.asarray(values, float)
    x, y = np.atleast_1d(np.asarray(x, float)), np.atleast_1d(np.asarray(y, float))
    outside = (x < xn[0]) | (x > xn[-1]) | (y < yn[0]) | (y > yn[-1])
    if outside.any() and policy == "ERROR":
        raise ValueError(f"{int(outside.sum())} point(s) outside the grid")

    def cell(nodes, q):
        i = np.clip(np.searchsorted(nodes, q, side="right") - 1, 0, len(nodes) - 2)
        w = (q - nodes[i]) / (nodes[i + 1] - nodes[i])
        if policy == "FLAT_FLAG":
            w = np.clip(w, 0.0, 1.0)
        return i, w

    i, wx = cell(xn, x)
    j, wy = cell(yn, y)
    z = ((1 - wx) * (1 - wy) * v[i, j] + wx * (1 - wy) * v[i + 1, j]
         + (1 - wx) * wy * v[i, j + 1] + wx * wy * v[i + 1, j + 1])
    return z, outside
