"""Generate the synthetic source extracts under data/source/.

Everything is deterministic (fixed seed) so the sample run and the regression test are
reproducible. FRTB and FO sensitivities are produced with the engine's own pricer,
using each system's convention (FRTB forward bump per unit of rate vs FO central DV01), so
the reconciliation step has something realistic to compare. One FO value is deliberately
made stale to show a reconciliation break.

Treasury shocks are drawn first from the main seed, so adding the SOFR curve (drawn from a
separate stream) leaves every Treasury shock, and the fixed-rate bonds' results, unchanged. The
EUR curve and the EURUSD spot (for the FX forwards) use a third stream for the same reason, and so
do the CAD curve / USDCAD, the equity prices and the equity implied vols (streams SEED+4/+5/+6).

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
from pnl_engine.curves import MarketState, VolCurve, ZeroCurve  # noqa: E402
from pnl_engine.frtb import (  # noqa: E402
    EQ_VEGA_VERTEX_LABELS,
    EQ_VEGA_VERTEX_TENORS,
    GIRR_VERTEX_LABELS,
    GIRR_VERTEX_TENORS,
    fx_bucket,
    tenor_label_to_years,
)
from pnl_engine.methods import (  # noqa: E402
    bumped_rf_sensitivities,
    frtb_eq_deltas,
    frtb_eq_vegas,
    frtb_fx_deltas,
    frtb_vertex_deltas,
)
from pnl_engine.products import build_instrument  # noqa: E402

BUSINESS_DATE = date(2026, 11, 24)
SEED = 20261124
SRC = ROOT / "data" / "source"
CURVE_ID = "USD_TSY"
SOFR_CURVE_ID = "USD_SOFR"
EUR_CURVE_ID = "EUR_ESTR"
CAD_CURVE_ID = "CAD_CORRA"
INDEX_ID = "USD_SOFR_3M"  # term SOFR 3M, fixed in advance (FRN coupon index)
FX_PAIR = "EURUSD"
FX_SPOT = 1.1580  # USD per 1 EUR on the business date (synthetic)
FX_RF = f"FX.{FX_PAIR}.SPOT"
CAD_PAIR = "USDCAD"
CAD_SPOT = 1.3950  # CAD per 1 USD on the business date (synthetic)
CAD_RF = f"FX.{CAD_PAIR}.SPOT"
# Equities (synthetic issuers): equity_id -> terms, today's price and return-model parameters
#   (instrument, isin, issuer, price ccy, exchange, country, sector, FRTB bucket, fx pair, price,
#    market beta, own daily vol % (VaR window), own daily vol % (stressed window), USDCAD loading)
EQUITIES = {
    "DEMO_TECH_US": ("DEMO-EQ-TECH-US", "DEMO00000101", "DEMO_TECH_CORP", "USD", "DEMO_US_EXCHANGE", "US",
                     "TECHNOLOGY", "8", None, 182.40, 1.25, 1.20, 2.00, 0.0),
    "DEMO_BANK_US": ("DEMO-EQ-BANK-US", "DEMO00000102", "DEMO_BANK_CORP", "USD", "DEMO_US_EXCHANGE", "US",
                     "FINANCIALS", "8", None, 74.15, 1.05, 0.90, 1.60, 0.0),
    # TSX-style energy stock in CAD: reported in USD through USDCAD; oil up -> stock up and CAD up
    "DEMO_ENERGY_CA": ("DEMO-EQ-ENERGY-CA", "DEMO00000103", "DEMO_ENERGY_CORP", "CAD", "DEMO_CA_EXCHANGE", "CA",
                       "ENERGY", "7", CAD_PAIR, 48.60, 0.80, 1.30, 2.20, -0.6),
}
EQ_RFS = {e: f"EQ.{e}.SPOT" for e in EQUITIES}
# ATM implied vol term structures (decimal) per underlying; no smile: every strike uses the ATM vol
VOL_TENORS = ["1M", "3M", "6M", "1Y", "2Y"]
EQ_VOLS = {"DEMO_TECH_US": [0.340, 0.320, 0.310, 0.300, 0.295],
           "DEMO_BANK_US": [0.270, 0.260, 0.255, 0.250, 0.245],
           "DEMO_ENERGY_CA": [0.310, 0.300, 0.290, 0.280, 0.275]}
VOL_RFS = {e: [f"EQ.{e}.VOL.{t}" for t in VOL_TENORS] for e in EQ_VOLS}
# a 1-day vol move is largest at the short end: loading of each pillar on the common vol move
VOL_LOADINGS = np.array([1.50, 1.25, 1.00, 0.80, 0.60])
# pair -> (spot, risk factor, currency of the risk factor's bucket, description)
FX_SPOTS = {FX_PAIR: (FX_SPOT, FX_RF, "EUR", "EURUSD spot (USD per EUR), relative move in percent"),
            CAD_PAIR: (CAD_SPOT, CAD_RF, "CAD", "USDCAD spot (CAD per USD), relative move in percent")}
CALENDAR_ID = "USNY"
TENORS = ["1M", "3M", "6M", "1Y", "2Y", "3Y", "5Y", "7Y", "10Y", "20Y", "30Y"]
# Synthetic but plausible continuously-compounded zero curves (decimal)
BASE_ZERO = [0.0395, 0.0392, 0.0385, 0.0372, 0.0358, 0.0355, 0.0362, 0.0376, 0.0395, 0.0440, 0.0448]
SOFR_ZERO = [0.0393, 0.0390, 0.0383, 0.0368, 0.0352, 0.0347, 0.0350, 0.0360, 0.0375, 0.0408, 0.0410]
EUR_ZERO = [0.0193, 0.0192, 0.0190, 0.0189, 0.0195, 0.0203, 0.0218, 0.0232, 0.0248, 0.0265, 0.0262]
CAD_ZERO = [0.0224, 0.0224, 0.0225, 0.0228, 0.0234, 0.0245, 0.0262, 0.0280, 0.0298, 0.0322, 0.0330]
# curve_id -> (short name, description, zero rates, currency)
CURVES = {CURVE_ID: ("TSY", "USD Treasury zero rate", BASE_ZERO, "USD"),
          SOFR_CURVE_ID: ("SOFR", "USD SOFR OIS zero rate", SOFR_ZERO, "USD"),
          EUR_CURVE_ID: ("ESTR", "EUR ESTR OIS zero rate", EUR_ZERO, "EUR"),
          CAD_CURVE_ID: ("CORRA", "CAD CORRA OIS zero rate", CAD_ZERO, "CAD")}


def rf_id(label: str, curve: str = "TSY", ccy: str = "USD") -> str:
    return f"IR.{ccy}.{curve}.ZERO.{label}"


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


def fx_and_eur_history(rng, tsy: np.ndarray, n_days: int, eur_vols, eur_idio, eur_beta, fx_vol_pct, df,
                       fx_jumps=None) -> tuple[np.ndarray, np.ndarray]:
    """EUR ESTR curve shocks (bp) and EURUSD spot returns (%) for one window.

    EUR rates = beta x the Treasury move (global rates) + their own level/slope/curvature moves.
    EURUSD return = its own fat-tailed move minus a little for higher US 2Y yields (USD up).
    """
    eur = np.round(eur_beta * tsy + historical_shocks(rng, n_days, eur_vols, eur_idio, df), 4)
    fx = _student_t(rng, df, n_days) * fx_vol_pct - 0.01 * tsy[:, TENORS.index("2Y")]
    for day, size in (fx_jumps or {}).items():
        fx[day] += size
    return eur, np.round(fx, 4)


def cad_history(rng, tsy: np.ndarray, eurusd_pct: np.ndarray, n_days: int, cad_vols, cad_idio, cad_beta,
                fx_vol_pct, df) -> tuple[np.ndarray, np.ndarray]:
    """CAD CORRA curve shocks (bp) and USDCAD spot returns (%) for one window.

    CAD rates follow US rates closely (beta x the Treasury move) plus their own moves. USDCAD has
    its own fat-tailed move, rises with US 2Y yields, and falls when EURUSD rises (a broad USD move).
    """
    cad = np.round(cad_beta * tsy + historical_shocks(rng, n_days, cad_vols, cad_idio, df), 4)
    fx = (_student_t(rng, df, n_days) * fx_vol_pct + 0.012 * tsy[:, TENORS.index("2Y")]
          - 0.35 * eurusd_pct)
    return cad, np.round(fx, 4)


def equity_history(rng, tsy: np.ndarray, usdcad_pct: np.ndarray, n_days: int, market_vol, rate_beta, df,
                   own_vol_key: int, jumps=None) -> np.ndarray:
    """Equity spot returns (%) for one window, one column per equity in EQUITIES.

    One-factor model: return = beta x market + own move (+ a USDCAD loading for the CAD stock).
    The market falls when US 10Y yields rise (rate_beta % per bp), as in 2022.
    """
    market = _student_t(rng, df, n_days) * market_vol - rate_beta * tsy[:, TENORS.index("10Y")]
    for day, size in (jumps or {}).items():
        market[day] += size
    cols = []
    for (_, _, _, _, _, _, _, _, _, _, beta, vol_var, vol_svar, fx_load) in EQUITIES.values():
        own = _student_t(rng, df, n_days) * (vol_var, vol_svar)[own_vol_key]
        cols.append(beta * market + own + fx_load * usdcad_pct)
    return np.round(np.column_stack(cols), 4)


def vol_history(rng, eq_pct: np.ndarray, n_days: int, leverage, vol_of_vol, idio, df, jumps=None) -> np.ndarray:
    """Implied-vol changes (vol points) for one window, shape (n_days, n_equities, n_vol_tenors).

    Vol rises when the stock falls (leverage effect: -leverage vol points per 1% return) and moves with a
    common market vol factor; both are largest at the short end (VOL_LOADINGS), plus a small own move.
    """
    common = _student_t(rng, df, n_days) * vol_of_vol
    for day, size in (jumps or {}).items():
        common[day] += size
    out = np.zeros((n_days, len(EQ_VOLS), len(VOL_TENORS)))
    for k in range(len(EQ_VOLS)):
        level = -leverage * eq_pct[:, k] + common
        out[:, k, :] = level[:, None] * VOL_LOADINGS + _student_t(rng, df, (n_days, len(VOL_TENORS))) * idio
    return np.round(out, 4)


# ---------------------------------------------------------------------------
# Position data: positions, bond / FRN / swap / FX forward / equity / equity option terms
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
    # FX forwards: notional = signed EUR amount, + = buy EUR / sell USD; PV in USD
    ("POS-0009", "TRD-FXF-0009", "FX_BOOK_E", "G10_FX", "FX_FORWARD", "DEMO-FXF-BUY-EURUSD-20270616", 10_000_000, "2026-09-14"),
    ("POS-0010", "TRD-FXF-0010", "FX_BOOK_E", "G10_FX", "FX_FORWARD", "DEMO-FXF-SELL-EURUSD-20271124", -6_000_000, "2026-11-20"),
    # USDCAD: base currency is USD, so the notional is in USD (- = sell USD / buy CAD); PV reported in USD
    ("POS-0011", "TRD-FXF-0011", "FX_BOOK_F", "G10_FX", "FX_FORWARD", "DEMO-FXF-SELL-USDCAD-20270915", -8_000_000, "2026-10-05"),
    # equities: notional = signed number of shares, + long / - short; PV reported in USD
    ("POS-0012", "TRD-EQ-0012", "EQUITY_BOOK_G", "EQUITY_CASH", "EQUITY", "DEMO-EQ-TECH-US", 50_000, "2026-06-10"),
    ("POS-0013", "TRD-EQ-0013", "EQUITY_BOOK_G", "EQUITY_CASH", "EQUITY", "DEMO-EQ-BANK-US", -60_000, "2026-10-21"),
    ("POS-0014", "TRD-EQ-0014", "EQUITY_BOOK_G", "EQUITY_CASH", "EQUITY", "DEMO-EQ-ENERGY-CA", 120_000, "2026-08-04"),
    # equity options: notional = signed number of CONTRACTS (100 shares each), + long / - short; PV in USD
    ("POS-0015", "TRD-EQO-0015", "EQUITY_OPTIONS_BOOK_H", "EQUITY_DERIVATIVES", "EQUITY_OPTION",
     "DEMO-EQO-TECH-C190-20270618", 400, "2026-09-14"),
    ("POS-0016", "TRD-EQO-0016", "EQUITY_OPTIONS_BOOK_H", "EQUITY_DERIVATIVES", "EQUITY_OPTION",
     "DEMO-EQO-BANK-P70-20270319", -500, "2026-10-07"),
    ("POS-0017", "TRD-EQO-0017", "EQUITY_OPTIONS_BOOK_H", "EQUITY_DERIVATIVES", "EQUITY_OPTION",
     "DEMO-EQO-ENERGY-P46-20271217", 600, "2026-07-20"),
    ("POS-0018", "TRD-EQO-0018", "EQUITY_OPTIONS_BOOK_H", "EQUITY_DERIVATIVES", "EQUITY_OPTION",
     "DEMO-EQO-TECH-C190-20261218", -300, "2026-11-02"),
]
EQUITY_OPTION_TERMS = [
    # instrument, underlying, CALL/PUT, strike (price ccy), expiry, discount curve
    # POS-0015: long 7-month call, 4% out of the money: long gamma and vega
    ("DEMO-EQO-TECH-C190-20270618", "DEMO_TECH_US", "CALL", 190.0, "2027-06-18", SOFR_CURVE_ID),
    # POS-0016: short 4-month put, 6% out of the money: sold downside protection (short gamma and vega)
    ("DEMO-EQO-BANK-P70-20270319", "DEMO_BANK_US", "PUT", 70.0, "2027-03-19", SOFR_CURVE_ID),
    # POS-0017: long 13-month put on the CAD stock (a hedge of POS-0014), priced in CAD, reported in USD
    ("DEMO-EQO-ENERGY-P46-20271217", "DEMO_ENERGY_CA", "PUT", 46.0, "2027-12-17", CAD_CURVE_ID),
    # POS-0018: short 1-month call close to the money: the most convex position in the book
    ("DEMO-EQO-TECH-C190-20261218", "DEMO_TECH_US", "CALL", 190.0, "2026-12-18", SOFR_CURVE_ID),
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


FX_FORWARD_TERMS = [
    # instrument, pair, contract forward rate K (quote per 1 base), delivery date
    # POS-0009: bought EUR forward in September at 1.1650; the market forward is now higher -> gain
    ("DEMO-FXF-BUY-EURUSD-20270616", FX_PAIR, 1.1650, "2027-06-16"),
    # POS-0010: 1Y forward sold four days ago close to the market forward -> PV near zero
    ("DEMO-FXF-SELL-EURUSD-20271124", FX_PAIR, 1.1795, "2027-11-24"),
    # POS-0011: sold USD for CAD in October at 1.3890; USDCAD has fallen since -> gain
    ("DEMO-FXF-SELL-USDCAD-20270915", CAD_PAIR, 1.3890, "2027-09-15"),
]
# pair -> (base currency, quote currency, base discount curve, quote discount curve)
FX_PAIR_CURVES = {FX_PAIR: ("EUR", "USD", EUR_CURVE_ID, SOFR_CURVE_ID),
                  CAD_PAIR: ("USD", "CAD", SOFR_CURVE_ID, CAD_CURVE_ID)}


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
    rng_fx = np.random.default_rng(SEED + 3)  # EUR curve + EURUSD spot: their own stream too
    rng_cad = np.random.default_rng(SEED + 4)  # CAD curve + USDCAD spot: and their own
    rng_eq = np.random.default_rng(SEED + 5)  # equity spots: and their own
    rng_vol = np.random.default_rng(SEED + 6)  # equity implied vols: and their own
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
            "business_date": bd, "curve_id": cid, "currency": ccy, "tenor_label": lab,
            "tenor_years": round(tenor_label_to_years(lab), 6), "zero_rate": z,
            "compounding": "CONTINUOUS", "interpolation": "LINEAR_ZERO",
            "curve_source": "SYNTHETIC_DEMO",
        }
        for cid, (_, _, zeros, ccy) in CURVES.items() for lab, z in zip(TENORS, zeros, strict=True)
    ]
    pd.DataFrame(curve_rows).to_csv(SRC / "reference" / "yield_curves.csv", index=False)
    pd.DataFrame([{"business_date": bd, "currency_pair": pair, "spot_rate": spot, "source": "SYNTHETIC_DEMO"}
                  for pair, (spot, _, _, _) in FX_SPOTS.items()]).to_csv(SRC / "reference" / "fx_spot_rates.csv", index=False)
    pd.DataFrame([{"business_date": bd, "equity_id": e, "price": v[9], "currency": v[3], "source": "SYNTHETIC_DEMO"}
                  for e, v in EQUITIES.items()]).to_csv(SRC / "reference" / "equity_prices.csv", index=False)
    pd.DataFrame([{"business_date": bd, "equity_id": e, "vol_surface_id": MarketState.vol_surface_id(e),
                   "tenor_label": t, "tenor_years": round(tenor_label_to_years(t), 6), "implied_vol": v,
                   "vol_type": "ATM", "source": "SYNTHETIC_DEMO"}
                  for e, vols in EQ_VOLS.items() for t, v in zip(VOL_TENORS, vols, strict=True)]
                 ).to_csv(SRC / "reference" / "equity_vol_surfaces.csv", index=False)
    fixings = sofr_fixings(cal)
    pd.DataFrame(fixings).to_csv(SRC / "reference" / "rate_fixings.csv", index=False)

    pd.DataFrame(
        [
            {"source_system": "FO", "source_risk_factor": f"{ccy}.{short}.ZERO.{lab}",
             "rf_id": rf_id(lab, short, ccy), "mapping_status": "ACTIVE", "effective_from": "2024-01-01"}
            for short, _, _, ccy in CURVES.values() for lab in TENORS
        ] + [{"source_system": "FO", "source_risk_factor": f"{pair}.SPOT", "rf_id": rf,
              "mapping_status": "ACTIVE", "effective_from": "2024-01-01"} for pair, (_, rf, _, _) in FX_SPOTS.items()]
        + [{"source_system": "FO", "source_risk_factor": f"{e}.SPOT", "rf_id": rf,
            "mapping_status": "ACTIVE", "effective_from": "2024-01-01"} for e, rf in EQ_RFS.items()]
        + [{"source_system": "FO", "source_risk_factor": rf.split(".", 1)[1], "rf_id": rf,
            "mapping_status": "ACTIVE", "effective_from": "2024-01-01"} for rfs in VOL_RFS.values() for rf in rfs]
    ).to_csv(SRC / "reference" / "rf_name_mapping.csv", index=False)

    # ---------------- Shocks data
    pd.DataFrame(
        [
            {"rf_id": rf_id(lab, short, ccy), "risk_class": "IR", "rf_type": "ZERO_RATE", "currency": ccy,
             "curve_id": cid, "tenor_label": lab, "tenor_years": round(tenor_label_to_years(lab), 6),
             "shock_type": "ABSOLUTE", "shock_unit": "BP", "description": f"{desc} {lab}"}
            for cid, (short, desc, _, ccy) in CURVES.items() for lab in TENORS
        ] + [{"rf_id": rf, "risk_class": "FX", "rf_type": "FX_SPOT", "currency": ccy, "curve_id": None,
              "tenor_label": None, "tenor_years": None, "shock_type": "RELATIVE", "shock_unit": "PCT",
              "description": desc} for _, (_, rf, ccy, desc) in FX_SPOTS.items()]
        + [{"rf_id": EQ_RFS[e], "risk_class": "EQ", "rf_type": "EQ_SPOT", "currency": v[3], "curve_id": None,
            "tenor_label": None, "tenor_years": None, "shock_type": "RELATIVE", "shock_unit": "PCT",
            "description": f"{v[2]} share price ({v[3]}), relative move in percent"} for e, v in EQUITIES.items()]
        + [{"rf_id": rf, "risk_class": "EQ", "rf_type": "EQ_VOL", "currency": EQUITIES[e][3],
            "curve_id": MarketState.vol_surface_id(e), "tenor_label": t,
            "tenor_years": round(tenor_label_to_years(t), 6), "shock_type": "ABSOLUTE", "shock_unit": "PCT",
            "description": f"{EQUITIES[e][2]} ATM implied vol {t}, absolute change in vol points"}
           for e, rfs in VOL_RFS.items() for t, rf in zip(VOL_TENORS, rfs, strict=True)]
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
    # EUR curve and EURUSD spot (% returns): calm last year vs a volatile 2022-style window
    var_eur, var_fx = fx_and_eur_history(rng_fx, var_shocks, len(var_dates), [3.5, 1.8, 1.0], 0.6, 0.35,
                                         0.40, 5.0)
    svar_eur, svar_fx = fx_and_eur_history(rng_fx, svar_shocks, len(svar_dates), [7.5, 3.5, 2.0], 1.2, 0.45,
                                           0.70, 3.5, fx_jumps={60: -1.9, 150: 2.4, 165: -1.6})
    # CAD curve and USDCAD spot (% returns), from their own stream; linked to US rates and EURUSD
    var_cad, var_cadfx = cad_history(rng_cad, var_shocks, var_fx, len(var_dates), [4.0, 2.0, 1.2], 0.6, 0.6,
                                     0.25, 5.0)
    svar_cad, svar_cadfx = cad_history(rng_cad, svar_shocks, svar_fx, len(svar_dates), [7.0, 3.5, 2.0], 1.2,
                                       0.6, 0.40, 3.5)
    # equity spots (% returns), from their own stream; linked to US 10Y yields and (CAD stock) USDCAD
    var_eq = equity_history(rng_eq, var_shocks, var_cadfx, len(var_dates), 0.90, 0.03, 5.0, 0)
    svar_eq = equity_history(rng_eq, svar_shocks, svar_cadfx, len(svar_dates), 1.50, 0.08, 3.5, 1,
                             jumps={40: -4.0, 175: 5.5})
    # implied-vol changes (vol points), from their own stream; linked to the equity returns (leverage)
    var_vol = vol_history(rng_vol, var_eq, len(var_dates), 0.35, 0.55, 0.20, 5.0)
    svar_vol = vol_history(rng_vol, svar_eq, len(svar_dates), 0.50, 1.00, 0.35, 3.5, jumps={40: 3.0, 175: -2.5})
    zero, flat = np.zeros(len(TENORS)), np.ones(len(TENORS))
    no_eq, eq_flat = np.zeros(len(EQUITIES)), np.ones(len(EQUITIES))
    no_vol, vol_flat = np.zeros((len(EQ_VOLS), len(VOL_TENORS))), np.ones((len(EQ_VOLS), len(VOL_TENORS)))
    # rate stresses move all four curves (global rates move), FX, equities and vols unchanged
    hypo = [(name, s, s, s, s, 0.0, 0.0, no_eq, no_vol) for name, s in hypothetical_shocks()]
    hypo += [
        ("SOFR_UP_25BP_TSY_UNCHANGED_BASIS", zero, 25.0 * flat, zero, zero, 0.0, 0.0, no_eq, no_vol),
        ("EURUSD_DOWN_10PCT", zero, zero, zero, zero, -10.0, 0.0, no_eq, no_vol),
        ("EURUSD_UP_25PCT_BEYOND_GRID", zero, zero, zero, zero, 25.0, 0.0, no_eq, no_vol),
        ("EUR_DOWN_50BP_USD_UNCHANGED", zero, zero, -50.0 * flat, zero, 0.0, 0.0, no_eq, no_vol),
        ("USDCAD_UP_10PCT_CAD_WEAKER", zero, zero, zero, zero, 0.0, 10.0, no_eq, no_vol),
        ("EQUITY_CRASH_DOWN_30PCT_BEYOND_GRID", zero, zero, zero, zero, 0.0, 0.0, -30.0 * eq_flat, no_vol),
        ("EQUITY_DOWN_10PCT_USDCAD_UP_5PCT", zero, zero, zero, zero, 0.0, 5.0, -10.0 * eq_flat, no_vol),
        # equity-option stresses: a crash with a vol spike (spot x vol cross term), a pure vol move, a calm rally
        ("EQUITY_DOWN_20PCT_VOL_UP_15PTS", zero, zero, zero, zero, 0.0, 0.0, -20.0 * eq_flat, 15.0 * vol_flat),
        ("VOL_UP_10PTS_EQUITY_UNCHANGED", zero, zero, zero, zero, 0.0, 0.0, no_eq, 10.0 * vol_flat),
        ("EQUITY_UP_5PCT_VOL_DOWN_5PTS", zero, zero, zero, zero, 0.0, 0.0, 5.0 * eq_flat, -5.0 * vol_flat),
    ]

    scen_rows = []

    def add(set_id, scen_id, scen_date, name, tsy, sofr, eur, cad, fx_pct, cadfx_pct, eq_pct, vol_pts):
        for curve_short, ccy, shocks in (("TSY", "USD", tsy), ("SOFR", "USD", sofr), ("ESTR", "EUR", eur),
                                         ("CORRA", "CAD", cad)):
            for lab, s in zip(TENORS, shocks, strict=True):
                scen_rows.append({
                    "business_date": bd, "scenario_set": set_id, "scenario_id": scen_id,
                    "scenario_date": scen_date, "scenario_name": name, "rf_id": rf_id(lab, curve_short, ccy),
                    "shock_value": round(float(s), 4), "shock_unit": "BP",
                })
        for rf, value in ((FX_RF, fx_pct), (CAD_RF, cadfx_pct), *zip(EQ_RFS.values(), eq_pct, strict=True)):
            scen_rows.append({"business_date": bd, "scenario_set": set_id, "scenario_id": scen_id,
                              "scenario_date": scen_date, "scenario_name": name, "rf_id": rf,
                              "shock_value": round(float(value), 4), "shock_unit": "PCT"})
        for k, rfs in enumerate(VOL_RFS.values()):  # implied vols: absolute change in vol points
            for j, rf in enumerate(rfs):
                scen_rows.append({"business_date": bd, "scenario_set": set_id, "scenario_id": scen_id,
                                  "scenario_date": scen_date, "scenario_name": name, "rf_id": rf,
                                  "shock_value": round(float(vol_pts[k, j]), 4), "shock_unit": "PCT"})

    for i, row in enumerate(zip(var_dates, var_shocks, var_sofr, var_eur, var_cad, var_fx, var_cadfx, var_eq,
                                var_vol, strict=True), start=1):
        d = row[0]
        add("VAR_1D", f"VAR_{i:03d}", d.isoformat(), f"HIST_1D_{d.isoformat()}", *row[1:])
    for i, row in enumerate(zip(svar_dates, svar_shocks, svar_sofr, svar_eur, svar_cad, svar_fx, svar_cadfx,
                                svar_eq, svar_vol, strict=True), start=1):
        d = row[0]
        add("SVAR_1D", f"SVAR_{i:03d}", d.isoformat(), f"STRESSED_1D_{d.isoformat()}", *row[1:])
    for i, (name, *shocks) in enumerate(hypo, start=1):
        add("STRESS_HYPO", f"HYP_{i:03d}", "", name, *shocks)
    pd.DataFrame(scen_rows).to_csv(SRC / "shocks_data" / "scenario_shocks.csv", index=False)

    pd.DataFrame([
        {"business_date": bd, "scenario_set": "VAR_1D", "description": "1-day historical shocks, most recent 260 business days",
         "window_start": var_dates[0].isoformat(), "window_end": var_dates[-1].isoformat(),
         "horizon_days": 1, "n_scenarios": len(var_dates), "data_origin": "SYNTHETIC"},
        {"business_date": bd, "scenario_set": "SVAR_1D", "description": "1-day shocks from the stressed window (calibrated to resemble the 2022 rate-hike period)",
         "window_start": svar_dates[0].isoformat(), "window_end": svar_dates[-1].isoformat(),
         "horizon_days": 1, "n_scenarios": len(svar_dates), "data_origin": "SYNTHETIC"},
        {"business_date": bd, "scenario_set": "STRESS_HYPO", "description": "Hypothetical parallel, curve-shape, basis, FX, equity and implied-vol stresses",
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
    fxf_df = pd.DataFrame([
        {"business_date": bd, "instrument_id": i, "currency": "USD", "currency_pair": pair,
         "base_currency": FX_PAIR_CURVES[pair][0], "quote_currency": FX_PAIR_CURVES[pair][1],
         "forward_rate": k, "delivery_date": dd, "settlement_type": "DELIVERABLE",
         "base_discount_curve_id": FX_PAIR_CURVES[pair][2], "quote_discount_curve_id": FX_PAIR_CURVES[pair][3]}
        for i, pair, k, dd in FX_FORWARD_TERMS
    ])
    fxf_df.to_csv(SRC / "position_data" / "fx_forward_terms.csv", index=False)
    eq_df = pd.DataFrame([
        {"business_date": bd, "instrument_id": v[0], "equity_id": e, "isin": v[1], "issuer": v[2],
         "price_currency": v[3], "exchange": v[4], "country": v[5], "sector": v[6], "market_cap": "LARGE",
         "frtb_bucket": v[7], "fx_pair": v[8]}
        for e, v in EQUITIES.items()
    ])
    eq_df.to_csv(SRC / "position_data" / "equity_terms.csv", index=False)
    opt_df = pd.DataFrame([
        {"business_date": bd, "instrument_id": i, "equity_id": e, "option_type": cp, "exercise_style": "EUROPEAN",
         "strike": k, "expiry_date": exp, "contract_multiplier": 100.0, "price_currency": EQUITIES[e][3],
         "discount_curve_id": curve, "settlement_type": "PHYSICAL", "exchange": EQUITIES[e][4],
         "frtb_bucket": EQUITIES[e][7], "fx_pair": EQUITIES[e][8]}
        for i, e, cp, k, exp, curve in EQUITY_OPTION_TERMS
    ])
    opt_df.to_csv(SRC / "position_data" / "equity_option_terms.csv", index=False)

    # ---------------- Sensitivities computed with each source system's convention
    tenors_y = np.array([tenor_label_to_years(t) for t in TENORS])
    curves, node_rf = {}, {}
    for cid, (short, _, zeros, ccy) in CURVES.items():
        curves[cid] = ZeroCurve(cid, ccy, tuple(TENORS), tenors_y, np.array(zeros))
        node_rf[cid] = ([rf_id(t, short, ccy) for t in TENORS], np.eye(len(TENORS)))
    fix_map = {INDEX_ID: {date.fromisoformat(f["fixing_date"]): f["rate"] for f in fixings}}
    vt = np.array([tenor_label_to_years(t) for t in VOL_TENORS])
    vol_curves = {e: VolCurve(MarketState.vol_surface_id(e), e, tuple(VOL_TENORS), vt, np.array(v))
                  for e, v in EQ_VOLS.items()}
    vol_node_rf = {e: (VOL_RFS[e], np.eye(len(VOL_TENORS))) for e in EQ_VOLS}
    market = MarketState(BUSINESS_DATE, curves, {CALENDAR_ID: cal}, node_rf, fix_map,
                         {p: v[0] for p, v in FX_SPOTS.items()},
                         {v[1] for v in FX_SPOTS.values()} | set(EQ_RFS.values()),
                         {e: v[9] for e, v in EQUITIES.items()}, vol_curves, vol_node_rf)
    drop = ["business_date", "currency"]
    rows = pd.concat([
        pos_df[pos_df.product_type == "FIXED_RATE_BOND"].merge(terms_df.drop(columns=drop), on="instrument_id"),
        pos_df[pos_df.product_type == "FLOATING_RATE_BOND"].merge(frn_df.drop(columns=drop), on="instrument_id"),
        pos_df[pos_df.product_type == "INTEREST_RATE_SWAP"].merge(swap_df.drop(columns=drop), on="instrument_id"),
        pos_df[pos_df.product_type == "FX_FORWARD"].merge(fxf_df.drop(columns=drop), on="instrument_id"),
        pos_df[pos_df.product_type == "EQUITY"].merge(eq_df.drop(columns="business_date"), on="instrument_id"),
        pos_df[pos_df.product_type == "EQUITY_OPTION"].merge(opt_df.drop(columns="business_date"), on="instrument_id"),
    ], ignore_index=True)

    fo_rows, frtb_rows = [], []
    for row in rows.to_dict("records"):
        inst = build_instrument(row)
        model = {"FIXED_RATE_BOND": "FO_BOND_DCF_V3", "FLOATING_RATE_BOND": "FO_FRN_DUALCURVE_V2",
                 "INTEREST_RATE_SWAP": "FO_IRS_OIS_V1", "FX_FORWARD": "FO_FXFWD_CIP_V1",
                 "EQUITY": "FO_EQ_CASH_V1", "EQUITY_OPTION": "FO_EQOPT_BS_V1"}[row["product_type"]]
        sens = bumped_rf_sensitivities(inst, market, inst.risk_factor_ids(market))
        for s in sens.itertuples():
            fo_name = s.rf_id.split(".", 1)[1]  # IR.USD.TSY.ZERO.1Y -> USD.TSY.ZERO.1Y, FX.EURUSD.SPOT -> EURUSD.SPOT
            dv01 = -s.delta_per_bp
            if row["position_id"] == "POS-0002" and fo_name == "USD.TSY.ZERO.1Y":
                dv01 *= 1.03  # deliberately stale FO snapshot -> reconciliation break
            if s.rf_id.startswith("FX."):  # FO quotes FX delta per 1% spot move and gamma per (1%)^2
                measures = (("FX_DELTA", round(s.delta_per_bp / 100.0, 2), "USD_PER_1PCT"),
                            ("FX_GAMMA", round(s.gamma_per_bp2 / 1e4, 6), "USD_PER_1PCT2"))
            elif ".VOL." in s.rf_id:  # vega per vol point (+1% absolute vol), volga per (vol point)^2
                measures = (("VEGA", round(s.delta_per_bp * 100.0, 2), "USD_PER_VOL_PT"),
                            ("VOLGA", round(s.gamma_per_bp2 * 1e4, 4), "USD_PER_VOL_PT2"))
            elif s.rf_id.startswith("EQ."):  # equity delta per 1% price move and gamma per (1%)^2
                measures = (("EQ_DELTA", round(s.delta_per_bp / 100.0, 2), "USD_PER_1PCT"),
                            ("EQ_GAMMA", round(s.gamma_per_bp2 / 1e4, 6), "USD_PER_1PCT2"))
            else:
                measures = (("DV01", round(dv01, 2), "USD_PER_BP_LOSS_POSITIVE"),
                            ("GAMMA", round(s.gamma_per_bp2, 6), "USD_PER_BP2"))
            for stype, value, unit in measures:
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
                    "risk_class": "GIRR", "risk_type": "DELTA", "bucket": market.curve(cid).currency, "risk_factor": cid,
                    "vertex": v.vertex, "sensitivity_type": "GIRR_DELTA",
                    "sensitivity_value": round(v.delta_per_bp * 1e4, 2), "unit": "USD_PER_UNIT_RATE",
                    "reporting_currency": "USD", "source_system": "FRTB",
                })
        for f in frtb_fx_deltas(inst, market).itertuples():  # FRTB FX delta: one per currency pair
            pair = f.rf_id.split(".")[1]
            frtb_rows.append({
                "business_date": bd, "trade_id": row["trade_id"], "position_id": row["position_id"],
                "risk_class": "FX", "risk_type": "DELTA", "bucket": fx_bucket(pair), "risk_factor": pair,
                "vertex": "SPOT", "sensitivity_type": "FX_DELTA",
                "sensitivity_value": round(f.delta_per_unit, 2), "unit": "USD_PER_UNIT_RELATIVE",
                "reporting_currency": "USD", "source_system": "FRTB",
            })
        for q in frtb_eq_deltas(inst, market).itertuples():  # FRTB equity delta: one per issuer
            frtb_rows.append({
                "business_date": bd, "trade_id": row["trade_id"], "position_id": row["position_id"],
                "risk_class": "EQ", "risk_type": "DELTA", "bucket": str(row["frtb_bucket"]),
                "risk_factor": q.rf_id.split(".")[1], "vertex": "SPOT", "sensitivity_type": "EQ_DELTA",
                "sensitivity_value": round(q.delta_per_unit, 2), "unit": "USD_PER_UNIT_RELATIVE",
                "reporting_currency": "USD", "source_system": "FRTB",
            })
        for v in frtb_eq_vegas(inst, market, EQ_VEGA_VERTEX_LABELS, EQ_VEGA_VERTEX_TENORS).itertuples():
            # FRTB equity vega (MAR21.25): vega x implied vol, per option-maturity vertex
            frtb_rows.append({
                "business_date": bd, "trade_id": row["trade_id"], "position_id": row["position_id"],
                "risk_class": "EQ", "risk_type": "VEGA", "bucket": str(row["frtb_bucket"]),
                "risk_factor": row["equity_id"], "vertex": v.vertex, "sensitivity_type": "EQ_VEGA",
                "sensitivity_value": round(v.frtb_value, 2), "unit": "USD_VEGA_TIMES_VOL",
                "reporting_currency": "USD", "source_system": "FRTB",
            })
    pd.DataFrame(fo_rows).to_csv(SRC / "sensitivities_data" / "fo_sensitivities.csv", index=False)
    pd.DataFrame(frtb_rows).to_csv(SRC / "sensitivities_data" / "frtb_sensitivities.csv", index=False)

    for f in sorted(SRC.rglob("*.csv")):
        print(f"{f.relative_to(ROOT)}: {sum(1 for _ in open(f)) - 1} rows")


if __name__ == "__main__":
    main()
