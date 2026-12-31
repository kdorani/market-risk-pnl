"""Step 3 helpers: build the driver-side MarketState and canonical scenario shocks.

Curves, calendars and the scenario matrix are small (KBs-MBs) so they are collected to the
driver and shipped to executors with the UDF closures. Positions and PnL vectors, which are
the large tables, stay distributed.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..conventions import HolidayCalendar
from ..curves import MarketState, ScenarioShocks, VolCurve, ZeroCurve, linear_interp_weights
from ..frtb import SHOCK_UNIT_FACTORS


def build_market_state(staged: dict[str, DataFrame], business_date) -> tuple[MarketState, pd.DataFrame]:
    yc = staged["yield_curves"].toPandas()
    curves = {}
    for cid, g in yc.groupby("curve_id"):
        g = g.sort_values("tenor_years")
        curves[cid] = ZeroCurve(
            curve_id=cid, currency=g["currency"].iloc[0], tenor_labels=tuple(g["tenor_label"]),
            tenors=g["tenor_years"].to_numpy(float), zero_rates=g["zero_rate"].to_numpy(float),
            compounding=g["compounding"].iloc[0], interpolation=g["interpolation"].iloc[0],
        )
    # holiday
    hol = staged["holiday_calendars"].toPandas()
    calendars = {
        cid: HolidayCalendar.from_dates(cid, g["holiday_date"].tolist()) for cid, g in hol.groupby("calendar_id")
    }
    # Curve node -> scenario risk factor mapping (identity when scenario pillars = curve pillars)
    rf = staged["risk_factors"].toPandas()
    node_rf, rows = {}, []
    for cid, curve in curves.items():
        crf = rf[(rf["curve_id"] == cid) & (rf["rf_type"] == "ZERO_RATE")].sort_values("tenor_years")
        if crf.empty:
            raise ValueError(f"No scenario risk factors defined for curve {cid}")
        rf_ids = crf["rf_id"].tolist()
        w = linear_interp_weights(crf["tenor_years"].to_numpy(float), curve.tenors).T  # n_nodes x n_rf
        node_rf[cid] = (rf_ids, w)
        for i, label in enumerate(curve.tenor_labels):
            for j in np.nonzero(w[i])[0]:
                rows.append({"curve_id": cid, "node_label": label, "node_tenor_years": curve.tenors[i],
                             "zero_rate": curve.zero_rates[i], "rf_id": rf_ids[j], "weight": w[i, j]})
    fixings: dict = {}
    if "rate_fixings" in staged:  # optional, so callers without FRNs need not provide it
        fx = staged["rate_fixings"].toPandas()
        fx["fixing_date"] = pd.to_datetime(fx["fixing_date"]).dt.date  # works for Spark dates and CSV strings
        for idx, g in fx.groupby("index_id"):
            fixings[idx] = dict(zip(g["fixing_date"], g["rate"].astype(float), strict=True))
    fx_spots: dict = {}
    if "fx_spot_rates" in staged:  # optional, so callers without FX products need not provide it
        spots = staged["fx_spot_rates"].toPandas()
        fx_spots = dict(zip(spots["currency_pair"], spots["spot_rate"].astype(float), strict=True))
    relative_rfs = set(rf.loc[rf["shock_type"] == "RELATIVE", "rf_id"])  # FX / equity spots: shocked in % terms
    equity_spots: dict = {}
    if "equity_prices" in staged:  # optional, like fx_spot_rates
        eq = staged["equity_prices"].toPandas()
        equity_spots = dict(zip(eq["equity_id"], eq["price"].astype(float), strict=True))
    vol_curves, vol_node_rf = {}, {}
    if "equity_vol_surfaces" in staged:  # optional: only needed for equity options
        vs = staged["equity_vol_surfaces"].toPandas()
        for eq_id, g in vs.groupby("equity_id"):
            g = g.sort_values("tenor_years")
            vc = VolCurve(surface_id=g["vol_surface_id"].iloc[0], equity_id=eq_id,
                          tenor_labels=tuple(g["tenor_label"]), tenors=g["tenor_years"].to_numpy(float),
                          vols=g["implied_vol"].to_numpy(float))
            vrf = rf[(rf["curve_id"] == vc.surface_id) & (rf["rf_type"] == "EQ_VOL")].sort_values("tenor_years")
            if vrf.empty:
                raise ValueError(f"No scenario risk factors defined for vol surface {vc.surface_id}")
            w = linear_interp_weights(vrf["tenor_years"].to_numpy(float), vc.tenors).T  # n_nodes x n_rf
            vol_curves[eq_id], vol_node_rf[eq_id] = vc, (vrf["rf_id"].tolist(), w)
            for i, label in enumerate(vc.tenor_labels):
                for j in np.nonzero(w[i])[0]:
                    rows.append({"curve_id": vc.surface_id, "node_label": label, "node_tenor_years": vc.tenors[i],
                                 "zero_rate": np.nan, "implied_vol": vc.vols[i],
                                 "rf_id": vrf["rf_id"].iloc[j], "weight": w[i, j]})
    market = MarketState(business_date, curves, calendars, node_rf, fixings, fx_spots, relative_rfs, equity_spots,
                         vol_curves, vol_node_rf)
    return market, pd.DataFrame(rows)


def canonical_scenarios(spark: SparkSession, staged: dict[str, DataFrame], scenario_sets: list[str]) -> DataFrame:
    """Join shocks to their risk-factor definition and convert to canonical units."""
    factors = spark.createDataFrame(
        [(a, b, float(f)) for (a, b), f in SHOCK_UNIT_FACTORS.items()],
        "shock_type string, shock_unit string, unit_factor double",
    )
    rf = staged["risk_factors"].select("rf_id", "shock_type", "shock_unit", "tenor_years")
    return (
        staged["scenario_shocks"].filter(F.col("scenario_set").isin(scenario_sets))
        .join(F.broadcast(rf), ["rf_id", "shock_unit"])
        .join(F.broadcast(factors), ["shock_type", "shock_unit"])
        .withColumn("shock_value_canonical", F.col("shock_value") * F.col("unit_factor"))
        .withColumn("canonical_unit", F.when(F.col("shock_type") == "ABSOLUTE", "BP").otherwise("DECIMAL"))
        .select("business_date", "scenario_set", "scenario_id", "scenario_date", "scenario_name",
                "rf_id", "tenor_years", "shock_type", "shock_value", "shock_unit",
                "shock_value_canonical", "canonical_unit")
    )


def scenario_statistics(scen: DataFrame) -> pd.DataFrame:
    stats = (
        scen.groupBy("scenario_set", "rf_id", "tenor_years")
        .agg(
            F.count("*").alias("n"),
            F.mean("shock_value_canonical").alias("mean_bp"),
            F.stddev("shock_value_canonical").alias("std_bp"),
            F.min("shock_value_canonical").alias("min_bp"),
            F.expr("percentile(shock_value_canonical, 0.01)").alias("p01_bp"),
            F.expr("percentile(shock_value_canonical, 0.99)").alias("p99_bp"),
            F.max("shock_value_canonical").alias("max_bp"),
        )
        .orderBy("scenario_set", "tenor_years")
        .toPandas()
    )
    return stats.drop(columns=["tenor_years"])


def collect_shocks(scen: DataFrame) -> ScenarioShocks:
    pdf = scen.select("scenario_set", "scenario_id", "scenario_date", "rf_id", "shock_value_canonical").toPandas()
    # Same "YYYY-MM-DD" (or "" for hypothetical scenarios) format Spark's cast("string") gives
    pdf["scenario_date"] = pd.to_datetime(pdf["scenario_date"]).dt.strftime("%Y-%m-%d").fillna("")
    return ScenarioShocks.from_long(pdf)
