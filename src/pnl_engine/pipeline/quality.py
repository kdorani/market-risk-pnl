"""Step 2: data-quality checks on staged inputs. ERROR findings stop the run."""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from ..frtb import (
    EQ_BUCKETS,
    EQ_VEGA_VERTICES,
    EQ_VERTEX,
    FX_VERTEX,
    GIRR_VERTICES,
    SENSITIVITY_CONVENTIONS,
    SHOCK_UNIT_FACTORS,
)
from ..products import SUPPORTED_PRODUCT_TYPES
from ..schemas import SOURCE_TABLES
from .context import RunContext


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    table: str
    check: str
    severity: str
    failed_rows: int
    sample: str

    @property
    def status(self) -> str:
        return "PASS" if self.failed_rows == 0 else ("FAIL" if self.severity == "ERROR" else "WARN")


def _sample(df: DataFrame, cols: list[str], n: int = 3) -> str:
    rows = df.select(*cols).limit(n).collect()
    return "; ".join(",".join(str(v) for v in r) for r in rows)


def _bad_rows(table: str, name: str, severity: str, df: DataFrame, bad: Column,
              show: list[str]) -> CheckResult:
    failed = df.filter(bad)
    n = failed.count()
    return CheckResult(table, name, severity, n, _sample(failed, show) if n else "")


def _anti_join(table: str, name: str, severity: str, child: DataFrame, parent: DataFrame,
               keys: list[tuple[str, str]], show: list[str]) -> CheckResult:
    cond = [child[c] == parent[p] for c, p in keys]
    missing = child.join(parent, cond, "left_anti")
    n = missing.count()
    return CheckResult(table, name, severity, n, _sample(missing, show) if n else "")


def _in_list(col: str, values) -> Column:
    return F.col(col).isin(list(values))


def run_quality_checks(ctx: RunContext, t: dict[str, DataFrame]) -> pd.DataFrame:
    res: list[CheckResult] = []
    add = res.append

    # Generic: primary key not null and unique for every staged table
    for table in SOURCE_TABLES:
        df, pk = t[table.name], list(table.primary_key)
        null_pk = F.lit(False)
        for c in pk:
            null_pk = null_pk | F.col(c).isNull()
        add(_bad_rows(table.name, "primary_key_not_null", "ERROR", df, null_pk, pk))
        dup = df.groupBy(*pk).count().filter("count > 1")
        n = dup.count()
        add(CheckResult(table.name, "primary_key_unique", "ERROR", n, _sample(dup, pk) if n else ""))

    pos, terms = t["positions"], t["bond_terms"]
    add(_bad_rows("positions", "product_type_supported", "ERROR", pos,
                  ~_in_list("product_type", SUPPORTED_PRODUCT_TYPES), ["position_id", "product_type"]))
    add(_bad_rows("positions", "notional_non_zero", "ERROR", pos, F.col("notional") == 0, ["position_id"]))
    bonds = pos.filter(F.col("product_type") == "FIXED_RATE_BOND")
    add(_anti_join("positions", "bond_has_terms", "ERROR", bonds, terms,
                   [("instrument_id", "instrument_id")], ["position_id", "instrument_id"]))
    pos_terms = bonds.alias("p").join(terms.alias("b"), "instrument_id")
    add(_bad_rows("positions", "currency_matches_terms", "ERROR", pos_terms,
                  F.col("p.currency") != F.col("b.currency"), ["position_id"]))

    # ---- floating-rate notes
    frn_terms, fix = t["frn_terms"], t["rate_fixings"]
    frns = pos.filter(F.col("product_type") == "FLOATING_RATE_BOND")
    add(_anti_join("positions", "frn_has_terms", "ERROR", frns, frn_terms,
                   [("instrument_id", "instrument_id")], ["position_id", "instrument_id"]))
    pos_frn = frns.alias("p").join(frn_terms.alias("f"), "instrument_id")
    add(_bad_rows("positions", "frn_currency_matches_terms", "ERROR", pos_frn,
                  F.col("p.currency") != F.col("f.currency"), ["position_id"]))
    add(_bad_rows("frn_terms", "maturity_after_issue", "ERROR", frn_terms,
                  F.col("maturity_date") <= F.col("issue_date"), ["instrument_id"]))
    add(_bad_rows("frn_terms", "not_matured", "ERROR", frn_terms,
                  F.col("maturity_date") <= F.lit(ctx.cfg.business_date), ["instrument_id", "maturity_date"]))
    add(_bad_rows("frn_terms", "reset_frequency_valid", "ERROR", frn_terms,
                  ~_in_list("reset_frequency", [1, 2, 4, 12]), ["instrument_id", "reset_frequency"]))
    add(_bad_rows("frn_terms", "spread_in_range", "WARN", frn_terms,
                  F.abs("spread_bp") > 1000, ["instrument_id", "spread_bp"]))
    add(_bad_rows("frn_terms", "day_count_supported", "ERROR", frn_terms,
                  ~_in_list("day_count", ["ACT/360", "ACT/365F", "30/360"]), ["instrument_id", "day_count"]))
    for col in ("projection_curve_id", "discount_curve_id"):
        add(_anti_join("frn_terms", f"{col.replace('_id', '')}_exists", "ERROR", frn_terms, t["yield_curves"],
                       [(col, "curve_id")], ["instrument_id", col]))
    add(_anti_join("frn_terms", "calendar_exists", "ERROR", frn_terms, t["holiday_calendars"],
                   [("calendar_id", "calendar_id")], ["instrument_id", "calendar_id"]))
    add(_anti_join("frn_terms", "index_has_fixings", "ERROR", frn_terms, fix,
                   [("index_id", "index_id")], ["instrument_id", "index_id"]))
    # ---- interest rate swaps
    swap_terms = t["swap_terms"]
    swaps = pos.filter(F.col("product_type") == "INTEREST_RATE_SWAP")
    add(_anti_join("positions", "swap_has_terms", "ERROR", swaps, swap_terms,
                   [("instrument_id", "instrument_id")], ["position_id", "instrument_id"]))
    pos_swap = swaps.alias("p").join(swap_terms.alias("s"), "instrument_id")
    add(_bad_rows("positions", "swap_currency_matches_terms", "ERROR", pos_swap,
                  F.col("p.currency") != F.col("s.currency"), ["position_id"]))
    add(_bad_rows("swap_terms", "maturity_after_effective", "ERROR", swap_terms,
                  F.col("maturity_date") <= F.col("effective_date"), ["instrument_id"]))
    add(_bad_rows("swap_terms", "not_matured", "ERROR", swap_terms,
                  F.col("maturity_date") <= F.lit(ctx.cfg.business_date), ["instrument_id", "maturity_date"]))
    for col in ("fixed_frequency", "float_reset_frequency"):
        add(_bad_rows("swap_terms", f"{col}_valid", "ERROR", swap_terms,
                      ~_in_list(col, [1, 2, 4, 12]), ["instrument_id", col]))
    add(_bad_rows("swap_terms", "fixed_rate_in_range", "WARN", swap_terms,
                  (F.col("fixed_rate") < -0.01) | (F.col("fixed_rate") > 0.25), ["instrument_id", "fixed_rate"]))
    add(_bad_rows("swap_terms", "spread_in_range", "WARN", swap_terms,
                  F.abs("float_spread_bp") > 1000, ["instrument_id", "float_spread_bp"]))
    for col in ("fixed_day_count", "float_day_count"):
        add(_bad_rows("swap_terms", f"{col}_supported", "ERROR", swap_terms,
                      ~_in_list(col, ["ACT/360", "ACT/365F", "30/360"]), ["instrument_id", col]))
    for col in ("projection_curve_id", "discount_curve_id"):
        add(_anti_join("swap_terms", f"{col.replace('_id', '')}_exists", "ERROR", swap_terms, t["yield_curves"],
                       [(col, "curve_id")], ["instrument_id", col]))
    add(_anti_join("swap_terms", "calendar_exists", "ERROR", swap_terms, t["holiday_calendars"],
                   [("calendar_id", "calendar_id")], ["instrument_id", "calendar_id"]))
    add(_anti_join("swap_terms", "index_has_fixings", "ERROR", swap_terms, fix,
                   [("float_index_id", "index_id")], ["instrument_id", "float_index_id"]))

    # ---- FX forwards
    fxf_terms, spots = t["fx_forward_terms"], t["fx_spot_rates"]
    fxf = pos.filter(F.col("product_type") == "FX_FORWARD")
    add(_anti_join("positions", "fx_forward_has_terms", "ERROR", fxf, fxf_terms,
                   [("instrument_id", "instrument_id")], ["position_id", "instrument_id"]))
    pos_fxf = fxf.alias("p").join(fxf_terms.alias("x"), "instrument_id")
    add(_bad_rows("positions", "fx_forward_currency_in_pair", "ERROR", pos_fxf,
                  (F.col("p.currency") != F.col("x.quote_currency")) & (F.col("p.currency") != F.col("x.base_currency")),
                  ["position_id"]))
    add(_bad_rows("fx_forward_terms", "pair_matches_currencies", "ERROR", fxf_terms,
                  F.col("currency_pair") != F.concat("base_currency", "quote_currency"), ["instrument_id", "currency_pair"]))
    add(_bad_rows("fx_forward_terms", "not_delivered", "ERROR", fxf_terms,
                  F.col("delivery_date") <= F.lit(ctx.cfg.business_date), ["instrument_id", "delivery_date"]))
    add(_bad_rows("fx_forward_terms", "forward_rate_positive", "ERROR", fxf_terms,
                  F.col("forward_rate") <= 0, ["instrument_id", "forward_rate"]))
    for col in ("base_discount_curve_id", "quote_discount_curve_id"):
        add(_anti_join("fx_forward_terms", f"{col.replace('_id', '')}_exists", "ERROR", fxf_terms, t["yield_curves"],
                       [(col, "curve_id")], ["instrument_id", col]))
    curve_ccy = t["yield_curves"].select("curve_id", "currency").distinct()
    for leg in ("base", "quote"):
        fx_curve = fxf_terms.alias("x").join(curve_ccy.alias("c"),
                                             F.col(f"x.{leg}_discount_curve_id") == F.col("c.curve_id"))
        add(_bad_rows("fx_forward_terms", f"{leg}_curve_in_{leg}_currency", "ERROR", fx_curve,
                      F.col("c.currency") != F.col(f"x.{leg}_currency"), ["instrument_id", f"{leg}_discount_curve_id"]))
    add(_anti_join("fx_forward_terms", "spot_rate_exists", "ERROR", fxf_terms, spots,
                   [("currency_pair", "currency_pair")], ["instrument_id", "currency_pair"]))
    fx_rfs = t["risk_factors"].filter(F.col("rf_type") == "FX_SPOT")
    add(_anti_join("fx_forward_terms", "spot_risk_factor_exists", "ERROR",
                   fxf_terms.withColumn("_rf", F.concat(F.lit("FX."), "currency_pair", F.lit(".SPOT"))), fx_rfs,
                   [("_rf", "rf_id")], ["instrument_id", "currency_pair"]))
    add(_bad_rows("fx_spot_rates", "spot_rate_positive", "ERROR", spots,
                  F.col("spot_rate") <= 0, ["currency_pair", "spot_rate"]))
    fwd_vs_spot = fxf_terms.join(spots.select("currency_pair", "spot_rate"), "currency_pair")
    add(_bad_rows("fx_forward_terms", "forward_within_20pct_of_spot", "WARN", fwd_vs_spot,
                  F.abs(F.col("forward_rate") / F.col("spot_rate") - 1) > 0.2,
                  ["instrument_id", "forward_rate", "spot_rate"]))

    # ---- equities
    eq_terms, eq_px = t["equity_terms"], t["equity_prices"]
    eqp = pos.filter(F.col("product_type") == "EQUITY")
    add(_anti_join("positions", "equity_has_terms", "ERROR", eqp, eq_terms,
                   [("instrument_id", "instrument_id")], ["position_id", "instrument_id"]))
    add(_anti_join("equity_terms", "equity_price_exists", "ERROR", eq_terms, eq_px,
                   [("equity_id", "equity_id")], ["instrument_id", "equity_id"]))
    px_ccy = eq_terms.alias("e").join(eq_px.alias("p"), "equity_id")
    add(_bad_rows("equity_terms", "price_currency_matches_prices", "ERROR", px_ccy,
                  F.col("e.price_currency") != F.col("p.currency"), ["instrument_id", "price_currency"]))
    add(_bad_rows("equity_prices", "price_positive", "ERROR", eq_px, F.col("price") <= 0, ["equity_id", "price"]))
    eq_rfs = t["risk_factors"].filter(F.col("rf_type") == "EQ_SPOT")
    add(_anti_join("equity_terms", "spot_risk_factor_exists", "ERROR",
                   eq_terms.withColumn("_rf", F.concat(F.lit("EQ."), "equity_id", F.lit(".SPOT"))), eq_rfs,
                   [("_rf", "rf_id")], ["instrument_id", "equity_id"]))
    add(_bad_rows("equity_terms", "frtb_bucket_valid", "ERROR", eq_terms,
                  ~_in_list("frtb_bucket", EQ_BUCKETS), ["instrument_id", "frtb_bucket"]))
    pos_eq = eqp.alias("p").join(eq_terms.alias("e"), "instrument_id")
    needs_fx = F.col("p.currency") != F.col("e.price_currency")
    add(_bad_rows("positions", "equity_fx_pair_converts_currency", "ERROR", pos_eq,
                  needs_fx & ~F.coalesce(F.col("e.fx_pair"), F.lit("")).isin(
                      F.concat("p.currency", "e.price_currency"), F.concat("e.price_currency", "p.currency")),
                  ["position_id", "fx_pair"]))
    fx_needed = eq_terms.filter(F.col("fx_pair").isNotNull())
    add(_anti_join("equity_terms", "fx_spot_rate_exists", "ERROR", fx_needed, spots,
                   [("fx_pair", "currency_pair")], ["instrument_id", "fx_pair"]))
    add(_anti_join("equity_terms", "fx_risk_factor_exists", "ERROR",
                   fx_needed.withColumn("_rf", F.concat(F.lit("FX."), "fx_pair", F.lit(".SPOT"))), fx_rfs,
                   [("_rf", "rf_id")], ["instrument_id", "fx_pair"]))

    # ---- equity options
    opt_terms, vols = t["equity_option_terms"], t["equity_vol_surfaces"]
    opts = pos.filter(F.col("product_type") == "EQUITY_OPTION")
    add(_anti_join("positions", "equity_option_has_terms", "ERROR", opts, opt_terms,
                   [("instrument_id", "instrument_id")], ["position_id", "instrument_id"]))
    add(_bad_rows("equity_option_terms", "option_type_valid", "ERROR", opt_terms,
                  ~_in_list("option_type", ["CALL", "PUT"]), ["instrument_id", "option_type"]))
    add(_bad_rows("equity_option_terms", "exercise_style_supported", "ERROR", opt_terms,
                  F.col("exercise_style") != "EUROPEAN", ["instrument_id", "exercise_style"]))
    add(_bad_rows("equity_option_terms", "strike_positive", "ERROR", opt_terms,
                  F.col("strike") <= 0, ["instrument_id", "strike"]))
    add(_bad_rows("equity_option_terms", "contract_multiplier_positive", "ERROR", opt_terms,
                  F.col("contract_multiplier") <= 0, ["instrument_id", "contract_multiplier"]))
    add(_bad_rows("equity_option_terms", "not_expired", "ERROR", opt_terms,
                  F.col("expiry_date") <= F.lit(ctx.cfg.business_date), ["instrument_id", "expiry_date"]))
    add(_anti_join("equity_option_terms", "underlying_price_exists", "ERROR", opt_terms, eq_px,
                   [("equity_id", "equity_id")], ["instrument_id", "equity_id"]))
    opt_px = opt_terms.alias("o").join(eq_px.alias("p"), "equity_id")
    add(_bad_rows("equity_option_terms", "price_currency_matches_prices", "ERROR", opt_px,
                  F.col("o.price_currency") != F.col("p.currency"), ["instrument_id", "price_currency"]))
    add(_bad_rows("equity_option_terms", "strike_within_50pct_of_spot", "WARN", opt_px,
                  F.abs(F.col("o.strike") / F.col("p.price") - 1) > 0.5, ["instrument_id", "strike", "price"]))
    add(_anti_join("equity_option_terms", "spot_risk_factor_exists", "ERROR",
                   opt_terms.withColumn("_rf", F.concat(F.lit("EQ."), "equity_id", F.lit(".SPOT"))), eq_rfs,
                   [("_rf", "rf_id")], ["instrument_id", "equity_id"]))
    add(_anti_join("equity_option_terms", "vol_surface_exists", "ERROR", opt_terms, vols,
                   [("equity_id", "equity_id")], ["instrument_id", "equity_id"]))
    vol_rfs = t["risk_factors"].filter(F.col("rf_type") == "EQ_VOL")
    add(_anti_join("equity_vol_surfaces", "vol_risk_factors_exist", "ERROR", vols, vol_rfs,
                   [("vol_surface_id", "curve_id")], ["equity_id", "vol_surface_id"]))
    add(_anti_join("equity_option_terms", "discount_curve_exists", "ERROR", opt_terms, t["yield_curves"],
                   [("discount_curve_id", "curve_id")], ["instrument_id", "discount_curve_id"]))
    opt_curve = opt_terms.alias("o").join(curve_ccy.alias("c"), F.col("o.discount_curve_id") == F.col("c.curve_id"))
    add(_bad_rows("equity_option_terms", "discount_curve_in_price_currency", "ERROR", opt_curve,
                  F.col("c.currency") != F.col("o.price_currency"), ["instrument_id", "discount_curve_id"]))
    add(_bad_rows("equity_option_terms", "frtb_bucket_valid", "ERROR", opt_terms,
                  ~_in_list("frtb_bucket", EQ_BUCKETS), ["instrument_id", "frtb_bucket"]))
    pos_opt = opts.alias("p").join(opt_terms.alias("o"), "instrument_id")
    add(_bad_rows("positions", "equity_option_fx_pair_converts_currency", "ERROR", pos_opt,
                  (F.col("p.currency") != F.col("o.price_currency")) & ~F.coalesce(F.col("o.fx_pair"), F.lit("")).isin(
                      F.concat("p.currency", "o.price_currency"), F.concat("o.price_currency", "p.currency")),
                  ["position_id", "fx_pair"]))
    opt_fx = opt_terms.filter(F.col("fx_pair").isNotNull())
    add(_anti_join("equity_option_terms", "fx_spot_rate_exists", "ERROR", opt_fx, spots,
                   [("fx_pair", "currency_pair")], ["instrument_id", "fx_pair"]))
    add(_bad_rows("equity_vol_surfaces", "implied_vol_in_range", "ERROR", vols,
                  (F.col("implied_vol") <= 0.01) | (F.col("implied_vol") > 2.0), ["equity_id", "tenor_label", "implied_vol"]))
    add(_bad_rows("equity_vol_surfaces", "tenor_positive", "ERROR", vols, F.col("tenor_years") <= 0,
                  ["equity_id", "tenor_label"]))

    add(_bad_rows("rate_fixings", "rate_in_range", "ERROR", fix,
                  (F.col("rate") < -0.05) | (F.col("rate") > 0.25), ["index_id", "fixing_date", "rate"]))

    add(_bad_rows("bond_terms", "maturity_after_issue", "ERROR", terms,
                  F.col("maturity_date") <= F.col("issue_date"), ["instrument_id"]))
    add(_bad_rows("bond_terms", "not_matured", "ERROR", terms,
                  F.col("maturity_date") <= F.lit(ctx.cfg.business_date), ["instrument_id", "maturity_date"]))
    add(_bad_rows("bond_terms", "coupon_frequency_valid", "ERROR", terms,
                  ~_in_list("coupon_frequency", [1, 2, 4, 12]), ["instrument_id", "coupon_frequency"]))
    add(_bad_rows("bond_terms", "coupon_rate_in_range", "WARN", terms,
                  (F.col("coupon_rate") < -0.01) | (F.col("coupon_rate") > 0.25), ["instrument_id", "coupon_rate"]))
    add(_bad_rows("bond_terms", "day_count_supported", "ERROR", terms,
                  ~_in_list("day_count", ["ACT/ACT_ICMA", "ACT/365F", "ACT/360", "30/360"]),
                  ["instrument_id", "day_count"]))
    add(_anti_join("bond_terms", "discount_curve_exists", "ERROR", terms, t["yield_curves"],
                   [("discount_curve_id", "curve_id")], ["instrument_id", "discount_curve_id"]))
    add(_anti_join("bond_terms", "calendar_exists", "ERROR", terms, t["holiday_calendars"],
                   [("calendar_id", "calendar_id")], ["instrument_id", "calendar_id"]))

    yc = t["yield_curves"]
    add(_bad_rows("yield_curves", "zero_rate_in_range", "ERROR", yc,
                  (F.col("zero_rate") < -0.05) | (F.col("zero_rate") > 0.25), ["curve_id", "tenor_label", "zero_rate"]))
    add(_bad_rows("yield_curves", "tenor_positive", "ERROR", yc, F.col("tenor_years") <= 0, ["curve_id", "tenor_label"]))

    rf, sh = t["risk_factors"], t["scenario_shocks"]
    known_units = [f"{a}|{b}" for a, b in SHOCK_UNIT_FACTORS]
    add(_bad_rows("risk_factors", "shock_type_unit_known", "ERROR", rf,
                  ~F.concat_ws("|", "shock_type", "shock_unit").isin(known_units), ["rf_id"]))
    add(_anti_join("scenario_shocks", "rf_defined_in_risk_factors", "ERROR", sh, rf, [("rf_id", "rf_id")],
                   ["scenario_id", "rf_id"]))
    sh_rf = sh.alias("s").join(rf.alias("r"), "rf_id")
    add(_bad_rows("scenario_shocks", "unit_matches_rf_definition", "ERROR", sh_rf,
                  F.col("s.shock_unit") != F.col("r.shock_unit"), ["scenario_id", "rf_id"]))
    add(_bad_rows("scenario_shocks", "abs_shock_below_1000bp", "WARN", sh_rf,
                  (F.col("r.shock_type") == "ABSOLUTE") & (F.abs("shock_value") > 1000),
                  ["scenario_id", "rf_id", "shock_value"]))
    add(_bad_rows("scenario_shocks", "rel_shock_below_50pct", "WARN", sh_rf,
                  (F.col("r.shock_type") == "RELATIVE")
                  & (F.abs(F.col("shock_value") * F.when(F.col("r.shock_unit") == "PCT", 0.01).otherwise(1.0)) > 0.5),
                  ["scenario_id", "rf_id", "shock_value"]))
    n_rf = sh.groupBy("scenario_set").agg(F.countDistinct("rf_id").alias("n_rf"))
    per_scen = sh.groupBy("scenario_set", "scenario_id").agg(F.count("*").alias("n"))
    incomplete = per_scen.join(n_rf, "scenario_set").filter(F.col("n") != F.col("n_rf"))
    n = incomplete.count()
    add(CheckResult("scenario_shocks", "scenario_matrix_complete", "ERROR", n,
                    _sample(incomplete, ["scenario_set", "scenario_id"]) if n else ""))
    sets_present = {r[0] for r in sh.select("scenario_set").distinct().collect()}
    missing_sets = sorted(set(ctx.cfg.scenario_sets) - sets_present)
    add(CheckResult("scenario_shocks", "configured_sets_present", "ERROR", len(missing_sets),
                    ", ".join(missing_sets)))
    counts = sh.groupBy("scenario_set").agg(F.countDistinct("scenario_id").alias("actual"))
    mism = t["scenario_sets"].join(counts, "scenario_set").filter(F.col("n_scenarios") != F.col("actual"))
    n = mism.count()
    add(CheckResult("scenario_sets", "n_scenarios_matches_shocks", "ERROR", n,
                    _sample(mism, ["scenario_set", "n_scenarios", "actual"]) if n else ""))

    conv_keys = [f"{a}|{b}|{c}" for a, b, c in SENSITIVITY_CONVENTIONS]
    frtb, fo = t["frtb_sensitivities"], t["fo_sensitivities"]
    add(_bad_rows("frtb_sensitivities", "unit_convention_known", "ERROR", frtb,
                  ~F.concat_ws("|", "source_system", "sensitivity_type", "unit").isin(conv_keys),
                  ["position_id", "vertex", "unit"]))
    add(_bad_rows("frtb_sensitivities", "girr_vertex_valid", "ERROR", frtb,
                  (F.col("risk_class") == "GIRR") & ~_in_list("vertex", GIRR_VERTICES), ["position_id", "vertex"]))
    add(_bad_rows("frtb_sensitivities", "fx_vertex_is_spot", "ERROR", frtb,
                  (F.col("risk_class") == "FX") & (F.col("vertex") != FX_VERTEX), ["position_id", "vertex"]))
    add(_bad_rows("frtb_sensitivities", "eq_vertex_is_spot", "ERROR", frtb,
                  (F.col("risk_class") == "EQ") & (F.col("risk_type") == "DELTA") & (F.col("vertex") != EQ_VERTEX),
                  ["position_id", "vertex"]))
    add(_bad_rows("frtb_sensitivities", "eq_vega_vertex_valid", "ERROR", frtb,
                  (F.col("risk_class") == "EQ") & (F.col("risk_type") == "VEGA") & ~_in_list("vertex", EQ_VEGA_VERTICES),
                  ["position_id", "vertex"]))
    add(_bad_rows("frtb_sensitivities", "eq_risk_type_supported", "ERROR", frtb,
                  (F.col("risk_class") == "EQ") & ~_in_list("risk_type", ["DELTA", "VEGA"]),
                  ["position_id", "risk_type"]))
    add(_bad_rows("frtb_sensitivities", "risk_class_supported", "ERROR", frtb,
                  ~_in_list("risk_class", ["GIRR", "FX", "EQ"]), ["position_id", "risk_class"]))
    add(_anti_join("frtb_sensitivities", "position_exists", "ERROR", frtb, pos,
                   [("position_id", "position_id")], ["position_id"]))
    add(_bad_rows("fo_sensitivities", "unit_convention_known", "ERROR", fo,
                  ~F.concat_ws("|", "source_system", "sensitivity_type", "unit").isin(conv_keys),
                  ["position_id", "risk_factor_name", "unit"]))
    active_map = t["rf_name_mapping"].filter(F.col("mapping_status") == "ACTIVE")
    add(_anti_join("fo_sensitivities", "risk_factor_name_mapped", "ERROR", fo, active_map,
                   [("source_system", "source_system"), ("risk_factor_name", "source_risk_factor")],
                   ["position_id", "risk_factor_name"]))
    if "TAYLOR" in ctx.cfg.methods:
        delta_src = ctx.cfg.taylor["delta_source"]
        src_tbl = frtb if delta_src == "FRTB" else fo
        add(_anti_join("positions", f"has_{delta_src.lower()}_delta_for_taylor", "ERROR", pos, src_tbl,
                       [("position_id", "position_id")], ["position_id"]))

    out = pd.DataFrame([{**r.__dict__, "status": r.status} for r in res])
    return out[["table", "check", "severity", "status", "failed_rows", "sample"]]


def dq_gate(results: pd.DataFrame) -> None:
    failed = results[results["status"] == "FAIL"]
    if len(failed):
        raise DataQualityError("Data-quality errors:\n" + failed.to_string(index=False))

