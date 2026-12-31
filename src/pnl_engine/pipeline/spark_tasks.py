"""Steps 3, 5, 7, 8: valuation, engine exposures, revaluation tables and PnL vectors.

Spark patterns used here:
* mapInPandas  - per-position work (no shuffle): pricing, bumps, grids, full revaluation
* groupBy().applyInPandas - per-position work that needs all rows of a position together
  (applying grids/ladders)
* join + groupBy aggregate - Taylor expansion is pure Spark SQL, no Python at all
Small reference data (market state, scenario matrix) travels inside the UDF closures.
"""

from __future__ import annotations

from collections.abc import Iterator

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ..curves import MarketState, ScenarioShocks
from ..frtb import (
    EQ_VEGA_VERTEX_LABELS,
    EQ_VEGA_VERTEX_TENORS,
    EQ_VERTEX,
    FX_VERTEX,
    GIRR_VERTEX_LABELS,
    GIRR_VERTEX_TENORS,
    fx_bucket,
)
from ..methods import (
    RevaluationGrid,
    RevaluationLadder,
    apply_ladders,
    build_ladders,
    build_parallel_grid,
    bumped_rf_sensitivities,
    frtb_eq_deltas,
    frtb_eq_vegas,
    frtb_fx_deltas,
    frtb_vertex_deltas,
    full_revaluation_pnl,
    limit_grid_axes,
)
from ..products import PricerNotImplemented, build_instrument

LINEAGE_COLS = ["_source_system", "_source_object", "_load_ts", "run_id"]

VALUATION_SCHEMA = (
    "position_id string, product_type string, status string, message string, base_pv double, "
    "dirty_pv double, accrued_interest double, clean_pv double, clean_price_per_100 double, "
    "dirty_price_per_100 double, macaulay_duration_years double, current_coupon_rate double, "
    "n_future_cashflows int, final_maturity_years double, fixed_rate double, par_rate double"
)
CASHFLOW_SCHEMA = (
    "position_id string, leg string, period_start date, period_end date, pay_date date, fixing_date date, "
    "rate_type string, coupon_rate double, accrual_factor double, coupon double, principal double, "
    "amount double, t_years double, zero_rate double, discount_factor double, pv double"
)
EXPOSURE_SCHEMA = "position_id string, rf_id string, delta_per_bp double, gamma_per_bp2 double"
VERTEX_SCHEMA = "position_id string, sens_rf_key string, engine_delta_per_bp double"
# node_bp / node2_bp / node3_bp: node of grid axis 1 / 2 / 3 (or the ladder shift), in the
# axis' canonical unit: bp for PARALLEL_SHIFT_BP axes (rates, and bp of vol for implied-vol axes),
# decimal for RELATIVE_SHIFT (FX and equity spot) axes
REVAL_SCHEMA = (
    "position_id string, table_type string, axis string, rf_id string, node_bp double, "
    "node2_bp double, node3_bp double, value double"
)
NODE_COLS = ["node_bp", "node2_bp", "node3_bp"]
SCALING_VOL_SCHEMA = "position_id string, implied_vol double"
# Default implied-vol grid nodes / ladder shifts in bp of vol (+500 = +5 vol points), used when the
# configuration does not give grid.vol_nodes_bp / ladder.vol_shifts_bp
DEFAULT_VOL_NODES_BP = [-1500, -1000, -700, -500, -300, -200, -100, -50, 0, 50, 100, 200, 300, 500, 700, 1000, 1500]
VECTOR_SCHEMA = (
    "position_id string, scenario_set string, scenario_id string, scenario_date string, "
    "method string, item string, value double"
)


# product type -> staged terms table holding its static data
TERMS_TABLES = {"FIXED_RATE_BOND": "bond_terms", "FLOATING_RATE_BOND": "frn_terms",
                "INTEREST_RATE_SWAP": "swap_terms", "FX_FORWARD": "fx_forward_terms", "EQUITY": "equity_terms",
                "EQUITY_OPTION": "equity_option_terms"}


def instrument_frame(staged: dict[str, DataFrame]) -> DataFrame:
    """Positions joined to their product terms (one row per position).

    Each product type is joined to its own terms table; the pieces are stacked with
    unionByName(allowMissingColumns=True), so e.g. coupon_rate is null on FRN rows and
    spread_bp is null on fixed-rate rows. Product types without a terms table pass through
    and are reported by the valuation step.
    """
    pos = staged["positions"].drop(*LINEAGE_COLS)
    parts = []
    for product_type, table in TERMS_TABLES.items():
        terms = staged[table].drop("business_date", "currency", *LINEAGE_COLS)
        parts.append(pos.filter(F.col("product_type") == product_type).join(terms, "instrument_id", "left"))
    parts.append(pos.filter(~F.col("product_type").isin(list(TERMS_TABLES))))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p, allowMissingColumns=True)
    return out


def _instruments(pdf: pd.DataFrame):
    for row in pdf.to_dict("records"):
        try:
            yield row, build_instrument(row), None
        except Exception as exc:  # reported by the valuation step
            yield row, None, exc


# --------------------------------------------------------------------------- valuation
def valuation_fn(market: MarketState):
    cols = [f.split()[0] for f in VALUATION_SCHEMA.split(", ")]

    def fn(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        for pdf in batches:
            out = []
            for row, inst, err in _instruments(pdf):
                rec = {"position_id": row["position_id"], "product_type": row["product_type"]}
                try:
                    if err:
                        raise err
                    rec.update(inst.valuation_details(market))
                    rec.update(status="OK", message="", base_pv=inst.present_value(market))
                except PricerNotImplemented as exc:
                    rec.update(status="PRICER_NOT_IMPLEMENTED", message=str(exc))
                except Exception as exc:
                    rec.update(status="ERROR", message=f"{type(exc).__name__}: {exc}")
                out.append(rec)
            res = pd.DataFrame(out).reindex(columns=cols)
            res["n_future_cashflows"] = res["n_future_cashflows"].astype("Int64")
            yield res

    return fn


def cashflow_fn(market: MarketState):
    cols = [f.split()[0] for f in CASHFLOW_SCHEMA.split(", ")]

    def fn(batches):
        for pdf in batches:
            frames = []
            for row, inst, err in _instruments(pdf):
                if err is None and hasattr(inst, "cashflows"):
                    cf = inst.cashflows(market)
                    if "leg" not in cf.columns:  # a bond is a single leg: fixed or floating coupons
                        cf.insert(0, "leg", "FLOAT" if "index_id" in getattr(inst, "__dataclass_fields__", {}) else "FIXED")
                    cf.insert(0, "position_id", row["position_id"])
                    frames.append(cf)
            yield pd.concat(frames).reindex(columns=cols) if frames else pd.DataFrame(columns=cols)

    return fn


# --------------------------------------------------------------------------- exposures
def exposure_fn(market: MarketState):
    def fn(batches):
        for pdf in batches:
            frames = []
            for row, inst, err in _instruments(pdf):
                if err is None:
                    s = bumped_rf_sensitivities(inst, market, inst.risk_factor_ids(market))
                    s.insert(0, "position_id", row["position_id"])
                    frames.append(s)
            yield pd.concat(frames) if frames else pd.DataFrame(
                columns=["position_id", "rf_id", "delta_per_bp", "gamma_per_bp2"])

    return fn


def vertex_fn(market: MarketState):
    def fn(batches):
        for pdf in batches:
            frames = []
            for row, inst, err in _instruments(pdf):
                if err is None:
                    for cid in inst.curve_ids():  # one set of FRTB vertices per curve
                        v = frtb_vertex_deltas(inst, market, cid, GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS)
                        v = v[v["delta_per_bp"].abs() > 1e-6]
                        ccy = market.curve(cid).currency
                        frames.append(pd.DataFrame({
                            "position_id": row["position_id"],
                            "sens_rf_key": [f"GIRR|{ccy}|{cid}|{x}" for x in v["vertex"]],
                            "engine_delta_per_bp": v["delta_per_bp"].to_numpy(),
                        }))
                    fx = frtb_fx_deltas(inst, market)  # FX delta per unit relative move
                    if len(fx):
                        pairs = [rf.split(".")[1] for rf in fx["rf_id"]]  # FX.EURUSD.SPOT -> EURUSD
                        frames.append(pd.DataFrame({
                            "position_id": row["position_id"],
                            "sens_rf_key": [f"FX|{fx_bucket(p)}|{p}|{FX_VERTEX}" for p in pairs],
                            "engine_delta_per_bp": fx["delta_per_unit"].to_numpy(),
                        }))
                    eq = frtb_eq_deltas(inst, market)  # equity delta per unit relative move
                    bucket = getattr(inst, "frtb_bucket", None) or "NA"
                    if len(eq):
                        names = [rf.split(".")[1] for rf in eq["rf_id"]]  # EQ.DEMO_TECH_US.SPOT -> DEMO_TECH_US
                        frames.append(pd.DataFrame({
                            "position_id": row["position_id"],
                            "sens_rf_key": [f"EQ|{bucket}|{n}|{EQ_VERTEX}" for n in names],
                            "engine_delta_per_bp": eq["delta_per_unit"].to_numpy(),
                        }))
                    vg = frtb_eq_vegas(inst, market, EQ_VEGA_VERTEX_LABELS, EQ_VEGA_VERTEX_TENORS)
                    if len(vg):  # equity vega per vertex, canonical unit: dPV per +1bp of vol
                        frames.append(pd.DataFrame({
                            "position_id": row["position_id"],
                            "sens_rf_key": [f"EQ|{bucket}|{inst.equity_id}|{v}" for v in vg["vertex"]],
                            "engine_delta_per_bp": vg["vega_per_bp"].to_numpy(),
                        }))
            yield pd.concat(frames) if frames else pd.DataFrame(
                columns=["position_id", "sens_rf_key", "engine_delta_per_bp"])

    return fn


# --------------------------------------------------------------------------- grids & ladders
def scaling_vol_fn(market: MarketState):
    """Implied vol at expiry of every option position: FRTB reports vega x implied vol (MAR21.25),
    so step 06 needs it to convert the FRTB vega back to dPV per bp of vol."""
    def fn(batches):
        for pdf in batches:
            out = [{"position_id": row["position_id"], "implied_vol": inst.implied_vol(market)}
                   for row, inst, err in _instruments(pdf) if err is None and hasattr(inst, "implied_vol")]
            yield pd.DataFrame(out, columns=["position_id", "implied_vol"])

    return fn


def revaluation_tables_fn(market: MarketState, grid_nodes: list[float], ladder_shifts: list[float],
                          relative_grid_nodes: list[float] | None = None,
                          relative_ladder_shifts: list[float] | None = None,
                          vol_grid_nodes: list[float] | None = None,
                          vol_ladder_shifts: list[float] | None = None):
    """Grids and ladders per position. Rate axes / ladders use the bp nodes; FX and equity spot
    (relative) axes / ladders use the relative nodes (decimal moves, e.g. -0.10 = -10%); implied-vol
    axes / ladders use the vol nodes (bp of vol, e.g. +500 = +5 vol points). At most three grid axes
    per position: extra curve axes are dropped (``limit_grid_axes``)."""
    vol_grid_nodes = vol_grid_nodes or DEFAULT_VOL_NODES_BP
    vol_ladder_shifts = vol_ladder_shifts or vol_grid_nodes

    def fn(batches):
        for pdf in batches:
            frames = []
            for row, inst, err in _instruments(pdf):
                if err is not None:
                    continue
                pid = row["position_id"]
                rf_ids = inst.risk_factor_ids(market)
                sens = bumped_rf_sensitivities(inst, market, rf_ids)
                rf_axes = [market.axis_of_rf(rf) for rf in rf_ids]  # one grid axis per curve / spot / vol
                deltas = sens["delta_per_bp"].to_numpy()
                keep, _ = limit_grid_axes(rf_axes, deltas, set(market.curves))
                g_rfs = [rf for rf, k in zip(rf_ids, keep, strict=True) if k]
                g_axes = [a for a, k in zip(rf_axes, keep, strict=True) if k]
                relative = {a for rf, a in zip(g_rfs, g_axes, strict=True) if market.is_relative_rf(rf)}
                vol_axes = {a: vol_grid_nodes for rf, a in zip(g_rfs, g_axes, strict=True) if market.is_vol_rf(rf)}
                grid = build_parallel_grid(inst, market, g_rfs, deltas[keep], grid_nodes, g_axes, relative,
                                           relative_grid_nodes, vol_axes)
                n_axes = grid.pnl.ndim
                # one row per grid point: node of axis k in NODE_COLS[k], NaN for unused axes
                mesh = np.meshgrid(*[grid.nodes_of(k) for k in range(n_axes)], indexing="ij")
                node_cols = {c: (mesh[k].ravel() if k < n_axes else np.nan) for k, c in enumerate(NODE_COLS)}
                frames.append(pd.DataFrame({"position_id": pid, "table_type": "GRID_NODE", "axis": grid.axis,
                                            "rf_id": None, **node_cols, "value": grid.pnl.ravel()}))
                frames.append(pd.DataFrame({"position_id": pid, "table_type": "GRID_WEIGHT",
                                            "axis": grid.coord_axis or grid.axis,
                                            "rf_id": grid.coord_rf_ids, **dict.fromkeys(NODE_COLS, np.nan),
                                            "value": grid.coord_weights}))
                rf_shifts = {rf: relative_ladder_shifts for rf in rf_ids
                             if market.is_relative_rf(rf) and relative_ladder_shifts}
                rf_shifts.update({rf: vol_ladder_shifts for rf in rf_ids if market.is_vol_rf(rf)})
                for lad in build_ladders(inst, market, rf_ids, ladder_shifts, rf_shifts):
                    frames.append(pd.DataFrame({"position_id": pid, "table_type": "LADDER", "axis": "RF_SHIFT_BP",
                                                "rf_id": lad.rf_id, "node_bp": lad.shifts, "node2_bp": np.nan,
                                                "node3_bp": np.nan, "value": lad.pnl}))
            yield pd.concat(frames) if frames else pd.DataFrame(
                columns=["position_id", "table_type", "axis", "rf_id", *NODE_COLS, "value"])

    return fn


def grid_from_rows(pid: str, nodes: pd.DataFrame, weights: pd.DataFrame) -> RevaluationGrid:
    """Rebuild a RevaluationGrid from its GRID_NODE / GRID_WEIGHT table rows (any number of axes)."""
    axis = nodes["axis"].iloc[0]
    n_axes = len(axis.split("|"))
    if n_axes == 1 and not axis.startswith("RELATIVE_SHIFT"):  # classic 1-D grid
        nodes = nodes.sort_values("node_bp")
        return RevaluationGrid(pid, axis, nodes["node_bp"].to_numpy(), nodes["value"].to_numpy(),
                               weights["rf_id"].tolist(), weights["value"].to_numpy())
    cols = NODE_COLS[:n_axes]
    per_axis = [np.sort(nodes[c].unique()) for c in cols]
    pnl = np.full(tuple(len(a) for a in per_axis), np.nan)
    pnl[tuple(np.searchsorted(a, nodes[c].to_numpy()) for a, c in zip(per_axis, cols, strict=True))] = nodes["value"]
    same = all(len(a) == len(per_axis[0]) and np.allclose(a, per_axis[0]) for a in per_axis)
    return RevaluationGrid(pid, axis, per_axis[0], pnl, weights["rf_id"].tolist(), weights["value"].to_numpy(),
                           weights["axis"].tolist(), None if same else per_axis)


def apply_revaluation_tables_fn(shocks: ScenarioShocks, grid_policy: str, ladder_policy: str,
                                methods: list[str]):
    """Grouped by position: rebuild the grid/ladders from their table rows and apply them.
    Note: no pricer is needed here, only pre-computed PnL tables and the scenario shocks."""
    idx = shocks.index

    def long(pid, method, item, values):
        return pd.DataFrame({"position_id": pid, "scenario_set": idx["scenario_set"],
                             "scenario_id": idx["scenario_id"], "scenario_date": idx["scenario_date"],
                             "method": method, "item": item, "value": values})

    def fn(pdf: pd.DataFrame) -> pd.DataFrame:
        pid = pdf["position_id"].iloc[0]
        frames = []
        if "GRID" in methods:
            grid = grid_from_rows(pid, pdf[pdf.table_type == "GRID_NODE"], pdf[pdf.table_type == "GRID_WEIGHT"])
            pnl, coord, flag = grid.apply(shocks, grid_policy)
            frames += [long(pid, "GRID", "PNL", pnl), long(pid, "GRID", "EXTRAPOLATED", flag.astype(float))]
            if coord.ndim == 1:
                frames.append(long(pid, "GRID", "COORDINATE_BP", coord))
            else:
                frames += [long(pid, "GRID", f"COORDINATE_BP|{name}", coord[:, k])
                           for k, name in enumerate(grid.axis_names)]
        if "LADDER" in methods:
            lads = [
                RevaluationLadder(pid, rf, g["node_bp"].to_numpy(), g["value"].to_numpy())
                for rf, g in pdf[pdf.table_type == "LADDER"].sort_values("node_bp").groupby("rf_id", sort=True)
            ]
            total, contrib, flag = apply_ladders(lads, shocks, ladder_policy)
            frames += [long(pid, "LADDER", "PNL", total), long(pid, "LADDER", "EXTRAPOLATED", flag.astype(float))]
            frames += [long(pid, "LADDER", f"CONTRIB|{lad.rf_id}", contrib[:, j]) for j, lad in enumerate(lads)]
        return pd.concat(frames) if frames else pd.DataFrame(
            columns=["position_id", "scenario_set", "scenario_id", "scenario_date", "method", "item", "value"])

    return fn


# --------------------------------------------------------------------------- full revaluation
def full_revaluation_fn(market: MarketState, shocks: ScenarioShocks):
    idx = shocks.index

    def fn(batches):
        for pdf in batches:
            frames = []
            for row, inst, err in _instruments(pdf):
                if err is None:
                    pnl = full_revaluation_pnl(inst, market, shocks)
                    frames.append(pd.DataFrame({
                        "position_id": row["position_id"], "scenario_set": idx["scenario_set"],
                        "scenario_id": idx["scenario_id"], "scenario_date": idx["scenario_date"],
                        "method": "FULL_REVALUATION", "item": "PNL", "value": pnl,
                    }))
            yield pd.concat(frames) if frames else pd.DataFrame(
                columns=["position_id", "scenario_set", "scenario_id", "scenario_date", "method", "item", "value"])

    return fn


# --------------------------------------------------------------------------- Taylor (Spark SQL)
def taylor_vectors(canon: DataFrame, sens_map: DataFrame, scen: DataFrame, valid_positions: DataFrame,
                   delta_source: str, gamma_source: str, include_gamma: bool) -> DataFrame:
    """PnL = sum(delta * x) + 1/2 sum(gamma * y^2), x/y = scenario shocks mapped to each
    sensitivity's risk factor with the mapping weights (interpolation for FRTB vertices)."""
    use = (F.col("measure") == "DELTA") & (F.col("sens_source") == delta_source)
    if include_gamma:
        use = use | ((F.col("measure") == "GAMMA") & (F.col("sens_source") == gamma_source))
    sens = canon.filter(use).join(valid_positions, "position_id", "left_semi")
    shocks = scen.select("scenario_set", "scenario_id",
                         F.coalesce(F.col("scenario_date").cast("string"), F.lit("")).alias("scenario_date"),
                         "rf_id", F.col("shock_value_canonical").alias("shock"))
    mapped = (
        sens.join(F.broadcast(sens_map), ["sens_source", "sens_rf_key"])
        .join(F.broadcast(shocks), "rf_id")
        .groupBy("position_id", "sens_source", "sens_rf_key", "measure", "value_canonical",
                 "scenario_set", "scenario_id", "scenario_date")
        .agg(F.sum(F.col("weight") * F.col("shock")).alias("mapped_shock"))
    )
    terms = mapped.withColumn(
        "term",
        F.when(F.col("measure") == "DELTA", F.col("value_canonical") * F.col("mapped_shock"))
        .otherwise(0.5 * F.col("value_canonical") * F.col("mapped_shock") ** 2),
    )
    agg = terms.groupBy("position_id", "scenario_set", "scenario_id", "scenario_date").agg(
        F.sum(F.when(F.col("measure") == "DELTA", F.col("term")).otherwise(0.0)).alias("DELTA_PNL"),
        F.sum(F.when(F.col("measure") == "GAMMA", F.col("term")).otherwise(0.0)).alias("GAMMA_PNL"),
    ).withColumn("PNL", F.col("DELTA_PNL") + F.col("GAMMA_PNL"))
    return agg.select(
        "position_id", "scenario_set", "scenario_id", "scenario_date", F.lit("TAYLOR").alias("method"),
        F.expr("stack(3, 'PNL', PNL, 'DELTA_PNL', DELTA_PNL, 'GAMMA_PNL', GAMMA_PNL) as (item, value)"),
    )
