"""Method 3: grid-based (pre-computed revaluation grid + interpolation).

For a rates product the grid axis is a parallel shift of all the risk factors the position
is exposed to. Each grid node is a full revaluation, done once per day. A scenario is mapped
to a single grid coordinate, the DV01-weighted average shock

    x_s = sum_i w_i * shock_{s,i},   w_i = delta_i / sum_j delta_j

which preserves the first-order (delta) PnL by construction and captures parallel convexity
from the revaluations, but compresses curve-shape information into one number. Linear
interpolation between nodes adds a chord error of about gamma * h^2 / 8 for node spacing h.

Products with several risk dimensions get one axis per dimension: one parallel-shift axis per
curve (2-D for an FRN projected on SOFR and discounted on Treasury) and, for FX products, a
RELATIVE_SHIFT axis for the FX spot (3-D for an FX forward: spot x base curve x quote curve).
Relative axes use their own nodes (decimal moves, e.g. -0.10 = -10%). An equity option gets a
parallel-shift axis on its implied-vol term structure (nodes in bp of vol, e.g. +500 = +5 vol
points), next to its stock axis and its discount curve: 3-D, stock x vol x curve.

The grid has at most MAX_GRID_AXES axes. When an instrument has more risk dimensions (an option on
a CAD stock: stock, USDCAD, vol and the CAD curve), ``limit_grid_axes`` keeps the spot and vol
axes and drops the curve axes with the smallest delta; the grid then ignores the dropped risk
factors (a documented approximation; the ladders and full revaluation still see them).
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from ..curves import MarketState, ScenarioShocks
from ..products.base import Instrument

#from .interpolation import interp_with_flag


GRID_AXIS_PREFIX = "PARALLEL_SHIFT_BP"
GRID_REL_AXIS_PREFIX = "RELATIVE_SHIFT"  # FX spot axis: nodes are decimal relative moves
MAX_GRID_AXES = 3  # grids grow as n_nodes ** n_axes: keep to 1-3 axes, use ladders beyond


@dataclass
class RevaluationGrid:
    """Revaluation grid with one axis per risk dimension (1-D for single-curve products, 2-D for
    products priced on two curves, e.g. an FRN projected on SOFR and discounted on TSY, 3-D for
    an FX forward: FX spot x base curve x quote curve).

    For a single axis the attributes keep their original meaning (``nodes``, ``pnl`` 1-D,
    ``coord_rf_ids`` / ``coord_weights``). For two axes ``pnl`` has shape (n0, n1):
    pnl[i, j] = PnL when axis 0 moves by its i-th node and axis 1 by its j-th node; three axes
    add a third index. ``axis_nodes`` holds the nodes of each axis when they differ (relative FX
    axis vs bp rate axes); when it is None every axis uses ``nodes``.
    """

    position_id: str
    axis: str  # "PARALLEL_SHIFT_BP" (1-D) or "PARALLEL_SHIFT_BP:A|PARALLEL_SHIFT_BP:B" (2-D) ...
    nodes: np.ndarray  # grid coordinates of the first axis (bp, or decimal for a relative axis)
    pnl: np.ndarray  # full-revaluation PnL at each node (1-D, 2-D or 3-D)
    coord_rf_ids: list[str]  # risk factors that define the coordinate(s)
    coord_weights: np.ndarray  # weights w_i; they sum to 1 within each axis
    coord_axis: list[str] | None = None  # axis name of each risk factor (None = single axis)
    axis_nodes: list[np.ndarray] | None = None  # nodes per axis (None = ``nodes`` on every axis)

    @property
    def axis_names(self) -> list[str]:
        return self.axis.split("|")

    def nodes_of(self, k: int) -> np.ndarray:
        """Nodes of axis ``k``."""
        return self.nodes if self.axis_nodes is None else np.asarray(self.axis_nodes[k], float)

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
        1-D for a single-axis grid and (n_scenarios, n_axes) otherwise."""
        c = self.coordinates(shocks)
        if c.shape[1] == 1:
            y, flag = interp_with_flag(self.nodes, self.pnl, c[:, 0], policy)
            return y, c[:, 0], flag
        if c.shape[1] == 2:
            y, flag = interp2_with_flag(self.nodes_of(0), self.nodes_of(1), self.pnl, c[:, 0], c[:, 1], policy)
            return y, c, flag
        y, flag = interpn_with_flag([self.nodes_of(k) for k in range(c.shape[1])], self.pnl, c, policy)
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
    relative_axes: set[str] | None = None,
    relative_nodes: list[float] | None = None,
    axis_nodes: dict[str, list[float]] | None = None,
) -> RevaluationGrid:
    """Grid of full revaluations under parallel shifts.

    ``rf_axes`` gives the axis (usually the curve id) of each risk factor. With one distinct
    axis (or None) this is the classic 1-D parallel grid; with two or more axes each curve gets
    its own parallel-shift axis and DV01 weights are computed within each curve. That avoids a
    meaningless coordinate when deltas on two curves offset each other.
    Axes listed in ``relative_axes`` (FX spot) are RELATIVE_SHIFT axes with ``relative_nodes``.
    ``axis_nodes`` gives other axes their own nodes (implied-vol axes: bp of vol).
    """
    nodes = np.asarray(sorted(nodes_bp), dtype=float)
    rf_deltas = np.asarray(rf_deltas, dtype=float)
    names = list(dict.fromkeys(rf_axes)) if rf_axes else []
    relative_axes = relative_axes or set()
    axis_nodes = axis_nodes or {}
    base = instrument.present_value(market)
    if len(names) <= 1 and not (set(names) & (relative_axes | set(axis_nodes))):
        shocks = ScenarioShocks(rf_ids, np.repeat(nodes[:, None], len(rf_ids), axis=1))
        return RevaluationGrid(
            position_id=instrument.position_id, axis=GRID_AXIS_PREFIX, nodes=nodes,
            pnl=instrument.revalue(market, shocks) - base,
            coord_rf_ids=list(rf_ids), coord_weights=coordinate_weights(rf_deltas),
        )
    if len(names) > MAX_GRID_AXES:
        raise ValueError(f"{instrument.position_id}: {len(names)} grid axes requested (max {MAX_GRID_AXES})")
    if relative_axes & set(names) and not relative_nodes:
        raise ValueError(f"{instrument.position_id}: relative grid axis needs relative_nodes")

    def full_name(a: str) -> str:
        return f"{GRID_REL_AXIS_PREFIX if a in relative_axes else GRID_AXIS_PREFIX}:{a}"

    axis_names = [full_name(n) for n in names]
    rf_axis = [full_name(a) for a in rf_axes]
    per_axis = [np.asarray(sorted(relative_nodes), float) if n in relative_axes
                else np.asarray(sorted(axis_nodes[n]), float) if n in axis_nodes else nodes for n in names]
    weights = np.zeros(len(rf_ids))
    for name in axis_names:
        mask = np.array([a == name for a in rf_axis])
        weights[mask] = coordinate_weights(rf_deltas[mask])
    # every combination of axis nodes (row-major, last axis fastest); each RF moves with its axis
    mesh = np.meshgrid(*per_axis, indexing="ij")
    points = np.column_stack([m.ravel() for m in mesh])  # (n_points, n_axes)
    axis_index = np.array([axis_names.index(a) for a in rf_axis])
    rows = points[:, axis_index]  # (n_points, n_rf)
    shape = tuple(len(n) for n in per_axis)
    pnl = (instrument.revalue(market, ScenarioShocks(rf_ids, rows)) - base).reshape(shape)
    same_nodes = all(len(n) == len(nodes) and np.allclose(n, nodes) for n in per_axis)
    return RevaluationGrid(
        position_id=instrument.position_id, axis="|".join(axis_names), nodes=per_axis[0], pnl=pnl,
        coord_rf_ids=list(rf_ids), coord_weights=weights, coord_axis=rf_axis,
        axis_nodes=None if same_nodes else per_axis,
    )

def limit_grid_axes(
    rf_axes: list[str], rf_deltas: np.ndarray, droppable: set[str], max_axes: int = MAX_GRID_AXES,
) -> tuple[np.ndarray, list[str]]:
    """Choose at most ``max_axes`` grid axes. Axes not in ``droppable`` (spots, vols) are always
    kept; droppable axes (rate curves) are kept in order of their absolute total delta until the
    budget is used. Returns (mask of the risk factors to keep, names of the dropped axes)."""
    names = list(dict.fromkeys(rf_axes))
    if len(names) <= max_axes:
        return np.ones(len(rf_axes), dtype=bool), []
    deltas = np.asarray(rf_deltas, float)
    keep = [n for n in names if n not in droppable]
    if len(keep) > max_axes:
        raise ValueError(f"{len(keep)} non-curve grid axes requested (max {max_axes}): {keep}")
    size = {n: abs(deltas[[a == n for a in rf_axes]].sum()) for n in names if n in droppable}
    keep += sorted(size, key=size.get, reverse=True)[: max_axes - len(keep)]
    mask = np.array([a in keep for a in rf_axes])
    return mask, [n for n in names if n not in keep]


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
    shifts: np.ndarray  # bp (decimal relative moves for an FX spot)
    pnl: np.ndarray


def build_ladders(
    instrument: Instrument, market: MarketState, rf_ids: list[str], shifts_bp: list[float],
    rf_shifts: dict[str, list[float]] | None = None,
) -> list[RevaluationLadder]:
    """One ladder per risk factor. ``rf_shifts`` overrides the shifts of individual risk
    factors (e.g. relative moves for an FX spot instead of bp)."""
    rf_shifts = rf_shifts or {}
    shifts = [np.asarray(sorted(rf_shifts.get(rf, shifts_bp)), dtype=float) for rf in rf_ids]
    starts = np.concatenate([[0], np.cumsum([len(x) for x in shifts])])
    rows = np.zeros((starts[-1], len(rf_ids)))
    for i, x in enumerate(shifts):
        rows[starts[i]:starts[i + 1], i] = x
    pnl = instrument.revalue(market, ScenarioShocks(rf_ids, rows)) - instrument.present_value(market)
    return [
        RevaluationLadder(instrument.position_id, rf, shifts[i], pnl[starts[i]:starts[i + 1]])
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


def interpn_with_flag(
    axis_nodes: list[np.ndarray], values: np.ndarray, points: np.ndarray, policy: str = "LINEAR_FLAG",
) -> tuple[np.ndarray, np.ndarray]:
    """Multilinear interpolation on a regular n-D grid (values[i, j, k, ...] at the axis nodes);
    ``points`` has shape (n_points, n_axes). Same extrapolation policies as the 2-D version:
    the result is a weighted sum of the 2**n corners of the cell around each point."""
    if policy not in EXTRAPOLATION_POLICIES:
        raise ValueError(f"Unknown extrapolation policy {policy!r}")
    v = np.asarray(values, float)
    pts = np.atleast_2d(np.asarray(points, float))
    n_axes = len(axis_nodes)
    outside = np.zeros(len(pts), dtype=bool)
    idx, frac = [], []
    for k, nodes in enumerate(axis_nodes):
        nodes = np.asarray(nodes, float)
        q = pts[:, k]
        outside |= (q < nodes[0]) | (q > nodes[-1])
        i = np.clip(np.searchsorted(nodes, q, side="right") - 1, 0, len(nodes) - 2)
        w = (q - nodes[i]) / (nodes[i + 1] - nodes[i])
        if policy == "FLAT_FLAG":
            w = np.clip(w, 0.0, 1.0)
        idx.append(i)
        frac.append(w)
    if outside.any() and policy == "ERROR":
        raise ValueError(f"{int(outside.sum())} point(s) outside the grid")
    z = np.zeros(len(pts))
    for corner in range(2 ** n_axes):
        bits = [(corner >> (n_axes - 1 - k)) & 1 for k in range(n_axes)]
        weight = np.ones(len(pts))
        for k, b in enumerate(bits):
            weight *= frac[k] if b else (1.0 - frac[k])
        z += weight * v[tuple(idx[k] + bits[k] for k in range(n_axes))]
    return z, outside
