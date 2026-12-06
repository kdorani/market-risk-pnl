"""Generate the synthetic source extracts under data/source/.

Everything is deterministic (fixed seed) so the sample run and the regression test are
reproducible. FRTB and FO sensitivities are produced with the engine's own pricer,
using each system's convention (FRTB forward bump per unit of rate vs FO central DV01), so
the reconciliation step has something realistic to compare. One FO value is deliberately
made stale to show a reconciliation break.

Treasury shocks are drawn first from the main seed, so adding the SOFR curve (drawn from a
separate stream) leaves every Treasury shock, and the fixed-rate bonds' results, unchanged.

Run from the project root:  python data/generate_sample_data.py
"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pnl_engine.conventions import HolidayCalendar  # noqa: E402
from pnl_engine.curves import MarketState, ZeroCurve  # noqa: E402
from pnl_engine.frtb import (  # noqa: E402
    GIRR_VERTEX_LABELS,
    GIRR_VERTEX_TENORS,
    tenor_label_to_years,
)
from pnl_engine.methods import bumped_rf_sensitivities, frtb_vertex_deltas  # noqa: E402
from pnl_engine.products import build_instrument  # noqa: E402

BUSINESS_DATE = date(2026, 11, 24)
SEED = 20261124
SRC = ROOT / "data" / "source"
CURVE_ID = "USD_TSY"
SOFR_CURVE_ID = "USD_SOFR"
INDEX_ID = "USD_SOFR_3M"  # term SOFR 3M, fixed in advance (FRN coupon index)
CALENDAR_ID = "USNY"
TENORS = ["1M", "3M", "6M", "1Y", "2Y", "3Y", "5Y", "7Y", "10Y", "20Y", "30Y"]
# Synthetic but plausible continuously-compounded zero curves (decimal)
BASE_ZERO = [0.0395, 0.0392, 0.0385, 0.0372, 0.0358, 0.0355, 0.0362, 0.0376, 0.0395, 0.0440, 0.0448]
SOFR_ZERO = [0.0393, 0.0390, 0.0383, 0.0368, 0.0352, 0.0347, 0.0350, 0.0360, 0.0375, 0.0408, 0.0410]
CURVES = {CURVE_ID: ("TSY", "USD Treasury zero rate", BASE_ZERO),
          SOFR_CURVE_ID: ("SOFR", "USD SOFR OIS zero rate", SOFR_ZERO)}


def rf_id(label: str, curve: str = "TSY") -> str:
    return f"IR.USD.{curve}.ZERO.{label}"


# ---------------------------------------------------------------------------
# Reference: holiday calendar (US federal holidays, weekend-observed)
# ---------------------------------------------------------------------------
def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    d = date(year, month, 1)
    d += timedelta(days=(weekday - d.weekday()) % 7)
    return d + timedelta(weeks=n - 1)


def _last_weekday(year: int, month: int, weekday: int) -> date:
    d = date(year, month + 1, 1) - timedelta(days=1) if month < 12 else date(year, 12, 31)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def _observed(d: date) -> date:
    if d.weekday() == 5:
        return d - timedelta(days=1)
    if d.weekday() == 6:
        return d + timedelta(days=1)
    return d


def us_holidays(year: int) -> list[tuple[date, str]]:
    mon, thu = 0, 3
    return [
        (_observed(date(year, 1, 1)), "New Year's Day"),
        (_nth_weekday(year, 1, mon, 3), "Martin Luther King Jr. Day"),
        (_nth_weekday(year, 2, mon, 3), "Presidents' Day"),
        (_last_weekday(year, 5, mon), "Memorial Day"),
        (_observed(date(year, 6, 19)), "Juneteenth"),
        (_observed(date(year, 7, 4)), "Independence Day"),
        (_nth_weekday(year, 9, mon, 1), "Labor Day"),
        (_nth_weekday(year, 10, mon, 2), "Columbus Day"),
        (_observed(date(year, 11, 11)), "Veterans Day"),
        (_nth_weekday(year, 11, thu, 4), "Thanksgiving Day"),
        (_observed(date(year, 12, 25)), "Christmas Day"),
    ]


# ---------------------------------------------------------------------------
# Shocks: historical-style scenario shocks from a level / slope / curvature model
# ---------------------------------------------------------------------------
def _loadings(tenors_y: np.ndarray) -> np.ndarray:
    level = np.array([0.35, 0.55, 0.75, 0.90, 1.00, 1.00, 1.00, 0.97, 0.93, 0.88, 0.86])
    x = np.log(tenors_y)
    slope = 2.0 * (x - np.log(3.0)) / (np.log(30.0) - np.log(1 / 12))
    curvature = np.exp(-((x - np.log(3.0)) ** 2) / (2 * 0.8**2)) - 0.4
    return np.vstack([level, slope, curvature])  # (3, n_tenor)


def _student_t(rng: np.random.Generator, df: float, size) -> np.ndarray:
    return rng.standard_t(df, size=size) / np.sqrt(df / (df - 2.0))  # unit variance


def historical_shocks(rng, n_days, vols, idio, df, drift_level=0.0, jumps=None) -> np.ndarray:
    tenors_y = np.array([tenor_label_to_years(t) for t in TENORS])
    load = _loadings(tenors_y)
    factors = _student_t(rng, df, (n_days, 3)) * np.asarray(vols)
    factors[:, 0] += drift_level
    for day, size in (jumps or {}).items():
        factors[day, 0] += size
    noise = _student_t(rng, df, (n_days, len(TENORS))) * idio
    return np.round(factors @ load + noise, 4)  # bp


def hypothetical_shocks() -> list[tuple[str, np.ndarray]]:
    t = np.array([tenor_label_to_years(x) for x in TENORS])
    logt = np.log(t)
    lin_log = (logt - logt[0]) / (logt[-1] - logt[0])  # 0 at 1M .. 1 at 30Y
    twist = np.interp(t, [2.0, 10.0], [50.0, -50.0])
    belly = np.interp(t, [1.0, 5.0, 20.0], [0.0, 50.0, 0.0])
    flat = np.ones_like(t)
    return [
        ("PARALLEL_UP_10BP", 10 * flat),
        ("PARALLEL_UP_25BP", 25 * flat),
        ("PARALLEL_DOWN_15BP", -15 * flat),
        ("PARALLEL_DOWN_30BP", -30 * flat),
        ("PARALLEL_UP_100BP", 100 * flat),
        ("PARALLEL_DOWN_100BP", -100 * flat),
        ("PARALLEL_UP_200BP", 200 * flat),
        ("PARALLEL_UP_300BP_BEYOND_GRID", 300 * flat),
        ("BEAR_STEEPENER_25_100", 25 + 75 * lin_log),
        ("BULL_FLATTENER_10_60", -10 - 50 * lin_log),
        ("TWIST_2S10S_50", twist),
        ("BELLY_UP_50", belly),
    ]


# ---------------------------------------------------------------------------
# Position data: positions, bond terms and FRN terms
# ---------------------------------------------------------------------------
POSITIONS = [
    # position_id, trade_id, book, desk, product_type, instrument, notional, trade_date
    ("POS-0001", "TRD-BOND-0001", "RATES_BOOK_A", "USD_RATES", "FIXED_RATE_BOND", "DEMO-BOND-6.00-2031", 10_000_000, "2024-03-12"),
    ("POS-0002", "TRD-BOND-0002", "RATES_BOOK_B", "USD_RATES", "FIXED_RATE_BOND", "DEMO-BOND-3.50-2028", -20_000_000, "2026-02-03"),
    ("POS-0003", "TRD-BOND-0003", "RATES_BOOK_A", "USD_RATES", "FIXED_RATE_BOND", "DEMO-BOND-4.25-2036", 5_000_000, "2026-09-01"),
    ("POS-0004", "TRD-FRN-0004", "FRN_BOOK_C", "USD_RATES", "FLOATING_RATE_BOND", "DEMO-FRN-SOFR+45-2030", 15_000_000, "2025-09-15"),
    ("POS-0005", "TRD-FRN-0005", "FRN_BOOK_C", "USD_RATES", "FLOATING_RATE_BOND", "DEMO-FRN-SOFR+20-2028", -8_000_000, "2026-04-07"),
    # swaps: signed notional, + = receive fixed, - = pay fixed
    ("POS-0006", "TRD-IRS-0006", "SWAPS_BOOK_D", "USD_RATES", "INTEREST_RATE_SWAP", "DEMO-IRS-REC-3.60-2030", 25_000_000, "2025-12-11"),
    ("POS-0007", "TRD-IRS-0007", "SWAPS_BOOK_D", "USD_RATES", "INTEREST_RATE_SWAP", "DEMO-IRS-PAY-3.85-2036", -15_000_000, "2026-08-18"),
    ("POS-0008", "TRD-IRS-0008", "SWAPS_BOOK_D", "USD_RATES", "INTEREST_RATE_SWAP", "DEMO-IRS-FWD-REC-3.40-2029", 40_000_000, "2026-11-02"),
]
BOND_TERMS = [
    # instrument, isin, issuer, issue, maturity, coupon, freq
    ("DEMO-BOND-6.00-2031", "DEMO00000001", "DEMO_SOVEREIGN", "2021-11-15", "2031-11-15", 0.0600, 1),
    ("DEMO-BOND-3.50-2028", "DEMO00000002", "DEMO_SOVEREIGN", "2025-11-15", "2028-11-15", 0.0350, 2),
    ("DEMO-BOND-4.25-2036", "DEMO00000003", "DEMO_SOVEREIGN", "2026-08-15", "2036-08-15", 0.0425, 2),
]
FRN_TERMS = [
    # instrument, isin, issuer, issue, maturity, spread_bp, projection curve, discount curve
    # POS-0004: projected and discounted on SOFR -> classic floater, tiny rate risk
    ("DEMO-FRN-SOFR+45-2030", "DEMO00000004", "DEMO_AGENCY", "2025-09-15", "2030-09-15", 45.0, SOFR_CURVE_ID, SOFR_CURVE_ID),
    # POS-0005: projected on SOFR, discounted on the issuer (Treasury) curve -> SOFR/TSY basis risk
    ("DEMO-FRN-SOFR+20-2028", "DEMO00000005", "DEMO_SOVEREIGN", "2025-10-20", "2028-10-20", 20.0, SOFR_CURVE_ID, CURVE_ID),
]
SWAP_TERMS = [
    # instrument, effective, maturity (unadjusted), fixed rate
    # POS-0006: seasoned 5Y swap, receive 3.60% fixed vs SOFR 3M; current float period fixed 2026-09-11
    ("DEMO-IRS-REC-3.60-2030", "2025-12-15", "2030-12-15", 0.0360),
    # POS-0007: 10Y swap, pay 3.85% fixed; current float period fixed 2026-11-18
    ("DEMO-IRS-PAY-3.85-2036", "2026-08-20", "2036-08-20", 0.0385),
    # POS-0008: forward-starting 2Y swap (starts 2027-06-15), receive 3.40%: no fixing yet, no accrued
    ("DEMO-IRS-FWD-REC-3.40-2029", "2027-06-15", "2029-06-15", 0.0340),
]


def sofr_fixings(cal: HolidayCalendar) -> list[dict]:
    """Daily term-SOFR-3M fixings: a smooth path from ~4.05% down to ~3.90% plus noise."""
    rng = np.random.default_rng(SEED + 2)
    days = cal.business_days(date(2026, 6, 1), BUSINESS_DATE)
    path = np.linspace(0.0405, 0.0390, len(days)) + rng.normal(0, 0.00015, len(days))
    return [{"index_id": INDEX_ID, "fixing_date": d.isoformat(), "rate": round(float(r), 6),
             "source": "SYNTHETIC_DEMO"} for d, r in zip(days, path, strict=True)]


def main() -> None:
    rng = np.random.default_rng(SEED)
    rng_basis = np.random.default_rng(SEED + 1)  # separate stream: Treasury draws stay unchanged
    bd = BUSINESS_DATE.isoformat()
    for sub in ("position_data", "sensitivities_data", "shocks_data", "reference"):
        (SRC / sub).mkdir(parents=True, exist_ok=True)

    # ---------------- Reference
    hol = [
        {"calendar_id": CALENDAR_ID, "holiday_date": d.isoformat(), "holiday_name": name}
        for y in range(2020, 2038) for d, name in us_holidays(y)
    ]
    pd.DataFrame(hol).to_csv(SRC / "reference" / "holiday_calendars.csv", index=False)
    cal = HolidayCalendar.from_dates(CALENDAR_ID, [date.fromisoformat(h["holiday_date"]) for h in hol])

    curve_rows = [
        {
            "business_date": bd, "curve_id": cid, "currency": "USD", "tenor_label": lab,
            "tenor_years": round(tenor_label_to_years(lab), 6), "zero_rate": z,
            "compounding": "CONTINUOUS", "interpolation": "LINEAR_ZERO",
            "curve_source": "SYNTHETIC_DEMO",
        }
        for cid, (_, _, zeros) in CURVES.items() for lab, z in zip(TENORS, zeros, strict=True)
    ]
    pd.DataFrame(curve_rows).to_csv(SRC / "reference" / "yield_curves.csv", index=False)
    fixings = sofr_fixings(cal)
    pd.DataFrame(fixings).to_csv(SRC / "reference" / "rate_fixings.csv", index=False)

    pd.DataFrame(
        [
            {"source_system": "FO", "source_risk_factor": f"USD.{short}.ZERO.{lab}",
             "rf_id": rf_id(lab, short), "mapping_status": "ACTIVE", "effective_from": "2024-01-01"}
            for short, _, _ in CURVES.values() for lab in TENORS
        ]
    ).to_csv(SRC / "reference" / "rf_name_mapping.csv", index=False)

    # ---------------- Shocks data
    pd.DataFrame(
        [
            {"rf_id": rf_id(lab, short), "risk_class": "IR", "rf_type": "ZERO_RATE", "currency": "USD",
             "curve_id": cid, "tenor_label": lab, "tenor_years": round(tenor_label_to_years(lab), 6),
             "shock_type": "ABSOLUTE", "shock_unit": "BP", "description": f"{desc} {lab}"}
            for cid, (short, desc, _) in CURVES.items() for lab in TENORS
        ]
    ).to_csv(SRC / "shocks_data" / "risk_factors.csv", index=False)

    var_dates = cal.business_days(date(2025, 11, 1), BUSINESS_DATE)[-260:]
    svar_dates = [d for d in cal.business_days(date(2022, 3, 1), date(2023, 3, 31))][:250]
    var_shocks = historical_shocks(rng, len(var_dates), vols=[5.5, 2.5, 1.5], idio=0.8, df=5.0)
    svar_shocks = historical_shocks(
        rng, len(svar_dates), vols=[10.5, 4.5, 2.5], idio=1.5, df=3.5, drift_level=0.6,
        jumps={70: 28.0, 135: 22.0, 180: -30.0},  # CPI-day style jumps
    )
    # SOFR = Treasury move + SOFR/TSY basis move (a common basis factor plus tenor noise)
    def basis(n_days, common_vol, idio_vol, df):
        common = _student_t(rng_basis, df, (n_days, 1)) * common_vol
        return np.round(common + _student_t(rng_basis, df, (n_days, len(TENORS))) * idio_vol, 4)

    var_sofr = np.round(var_shocks + basis(len(var_dates), 0.8, 0.3, 5.0), 4)
    svar_sofr = np.round(svar_shocks + basis(len(svar_dates), 2.0, 0.6, 3.5), 4)
    hypo = [(name, s, s) for name, s in hypothetical_shocks()]  # stresses move both curves
    hypo.append(("SOFR_UP_25BP_TSY_UNCHANGED_BASIS", np.zeros(len(TENORS)), 25.0 * np.ones(len(TENORS))))

    scen_rows = []

    def add(set_id, scen_id, scen_date, name, tsy, sofr):
        for curve_short, shocks in (("TSY", tsy), ("SOFR", sofr)):
            for lab, s in zip(TENORS, shocks, strict=True):
                scen_rows.append({
                    "business_date": bd, "scenario_set": set_id, "scenario_id": scen_id,
                    "scenario_date": scen_date, "scenario_name": name, "rf_id": rf_id(lab, curve_short),
                    "shock_value": round(float(s), 4), "shock_unit": "BP",
                })

    for i, (d, s, s2) in enumerate(zip(var_dates, var_shocks, var_sofr, strict=True), start=1):
        add("VAR_1D", f"VAR_{i:03d}", d.isoformat(), f"HIST_1D_{d.isoformat()}", s, s2)
    for i, (d, s, s2) in enumerate(zip(svar_dates, svar_shocks, svar_sofr, strict=True), start=1):
        add("SVAR_1D", f"SVAR_{i:03d}", d.isoformat(), f"STRESSED_1D_{d.isoformat()}", s, s2)
    for i, (name, s, s2) in enumerate(hypo, start=1):
        add("STRESS_HYPO", f"HYP_{i:03d}", "", name, s, s2)
    pd.DataFrame(scen_rows).to_csv(SRC / "shocks_data" / "scenario_shocks.csv", index=False)

    pd.DataFrame([
        {"business_date": bd, "scenario_set": "VAR_1D", "description": "1-day historical shocks, most recent 260 business days",
         "window_start": var_dates[0].isoformat(), "window_end": var_dates[-1].isoformat(),
         "horizon_days": 1, "n_scenarios": len(var_dates), "data_origin": "SYNTHETIC"},
        {"business_date": bd, "scenario_set": "SVAR_1D", "description": "1-day shocks from the stressed window (calibrated to resemble the 2022 rate-hike period)",
         "window_start": svar_dates[0].isoformat(), "window_end": svar_dates[-1].isoformat(),
         "horizon_days": 1, "n_scenarios": len(svar_dates), "data_origin": "SYNTHETIC"},
        {"business_date": bd, "scenario_set": "STRESS_HYPO", "description": "Hypothetical parallel, curve-shape and basis stresses",
         "window_start": "", "window_end": "", "horizon_days": 1, "n_scenarios": len(hypo),
         "data_origin": "SYNTHETIC"},
    ]).to_csv(SRC / "shocks_data" / "scenario_sets.csv", index=False)

    # ---------------- Position data
    pos_df = pd.DataFrame([
        {"business_date": bd, "position_id": p, "trade_id": t, "book_id": b, "desk_id": d,
         "product_type": pt, "instrument_id": i, "currency": "USD",
         "notional": n, "trade_date": td, "source_system": "POSITION_DATA"}
        for p, t, b, d, pt, i, n, td in POSITIONS
    ])
    pos_df.to_csv(SRC / "position_data" / "positions.csv", index=False)
    terms_df = pd.DataFrame([
        {"business_date": bd, "instrument_id": i, "isin": isin, "issuer": iss, "currency": "USD",
         "issue_date": idt, "maturity_date": mat, "coupon_rate": c, "coupon_frequency": f,
         "day_count": "ACT/ACT_ICMA", "business_day_convention": "FOLLOWING",
         "calendar_id": CALENDAR_ID, "discount_curve_id": CURVE_ID}
        for i, isin, iss, idt, mat, c, f in BOND_TERMS
    ])
    terms_df.to_csv(SRC / "position_data" / "bond_terms.csv", index=False)
    frn_df = pd.DataFrame([
        {"business_date": bd, "instrument_id": i, "isin": isin, "issuer": iss, "currency": "USD",
         "issue_date": idt, "maturity_date": mat, "index_id": INDEX_ID, "spread_bp": spread,
         "reset_frequency": 4, "fixing_lag_days": 2, "day_count": "ACT/360",
         "business_day_convention": "MODIFIED_FOLLOWING", "calendar_id": CALENDAR_ID,
         "projection_curve_id": proj, "discount_curve_id": disc}
        for i, isin, iss, idt, mat, spread, proj, disc in FRN_TERMS
    ])
    frn_df.to_csv(SRC / "position_data" / "frn_terms.csv", index=False)
    swap_df = pd.DataFrame([
        {"business_date": bd, "instrument_id": i, "currency": "USD", "effective_date": eff,
         "maturity_date": mat, "fixed_rate": k, "fixed_frequency": 2, "fixed_day_count": "30/360",
         "float_index_id": INDEX_ID, "float_spread_bp": 0.0, "float_reset_frequency": 4,
         "fixing_lag_days": 2, "float_day_count": "ACT/360", "business_day_convention": "MODIFIED_FOLLOWING",
         "calendar_id": CALENDAR_ID, "projection_curve_id": SOFR_CURVE_ID, "discount_curve_id": SOFR_CURVE_ID}
        for i, eff, mat, k in SWAP_TERMS
    ])
    swap_df.to_csv(SRC / "position_data" / "swap_terms.csv", index=False)

    # ---------------- Sensitivities computed with each source system's convention
    tenors_y = np.array([tenor_label_to_years(t) for t in TENORS])
    curves, node_rf = {}, {}
    for cid, (short, _, zeros) in CURVES.items():
        curves[cid] = ZeroCurve(cid, "USD", tuple(TENORS), tenors_y, np.array(zeros))
        node_rf[cid] = ([rf_id(t, short) for t in TENORS], np.eye(len(TENORS)))
    fix_map = {INDEX_ID: {date.fromisoformat(f["fixing_date"]): f["rate"] for f in fixings}}
    market = MarketState(BUSINESS_DATE, curves, {CALENDAR_ID: cal}, node_rf, fix_map)
    drop = ["business_date", "currency"]
    rows = pd.concat([
        pos_df[pos_df.product_type == "FIXED_RATE_BOND"].merge(terms_df.drop(columns=drop), on="instrument_id"),
        pos_df[pos_df.product_type == "FLOATING_RATE_BOND"].merge(frn_df.drop(columns=drop), on="instrument_id"),
        pos_df[pos_df.product_type == "INTEREST_RATE_SWAP"].merge(swap_df.drop(columns=drop), on="instrument_id"),
    ], ignore_index=True)

    fo_rows, frtb_rows = [], []
    for row in rows.to_dict("records"):
        inst = build_instrument(row)
        model = {"FIXED_RATE_BOND": "FO_BOND_DCF_V3", "FLOATING_RATE_BOND": "FO_FRN_DUALCURVE_V2",
                 "INTEREST_RATE_SWAP": "FO_IRS_OIS_V1"}[row["product_type"]]
        sens = bumped_rf_sensitivities(inst, market, inst.risk_factor_ids(market))
        for s in sens.itertuples():
            fo_name = s.rf_id.split(".", 1)[1]  # IR.USD.TSY.ZERO.1Y -> USD.TSY.ZERO.1Y
            dv01 = -s.delta_per_bp
            if row["position_id"] == "POS-0002" and fo_name == "USD.TSY.ZERO.1Y":
                dv01 *= 1.03  # deliberately stale FO snapshot -> reconciliation break
            for stype, value, unit in (("DV01", round(dv01, 2), "USD_PER_BP_LOSS_POSITIVE"),
                                       ("GAMMA", round(s.gamma_per_bp2, 6), "USD_PER_BP2")):
                fo_rows.append({
                    "business_date": bd, "position_id": row["position_id"], "trade_id": row["trade_id"],
                    "risk_factor_name": fo_name, "sensitivity_type": stype,
                    "sensitivity_value": value, "unit": unit, "pricing_model": model,
                    "source_system": "FO",
                })
        for cid in inst.curve_ids():  # FRTB GIRR: one set of vertices per curve
            vd = frtb_vertex_deltas(inst, market, cid, GIRR_VERTEX_LABELS, GIRR_VERTEX_TENORS)
            for v in vd.itertuples():
                if abs(v.delta_per_bp) < 1e-6:
                    continue
                frtb_rows.append({
                    "business_date": bd, "trade_id": row["trade_id"], "position_id": row["position_id"],
                    "risk_class": "GIRR", "risk_type": "DELTA", "bucket": "USD", "risk_factor": cid,
                    "vertex": v.vertex, "sensitivity_type": "GIRR_DELTA",
                    "sensitivity_value": round(v.delta_per_bp * 1e4, 2), "unit": "USD_PER_UNIT_RATE",
                    "reporting_currency": "USD", "source_system": "FRTB",
                })
    pd.DataFrame(fo_rows).to_csv(SRC / "sensitivities_data" / "fo_sensitivities.csv", index=False)
    pd.DataFrame(frtb_rows).to_csv(SRC / "sensitivities_data" / "frtb_sensitivities.csv", index=False)

    for f in sorted(SRC.rglob("*.csv")):
        print(f"{f.relative_to(ROOT)}: {sum(1 for _ in open(f)) - 1} rows")


if __name__ == "__main__":
    main()
