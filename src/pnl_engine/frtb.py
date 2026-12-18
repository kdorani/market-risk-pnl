"""FRTB constants and sensitivity unit conventions used for canonicalisation."""

from __future__ import annotations

import numpy as np

# GIRR delta vertices (Basel Framework MAR21.8): label -> tenor in years
GIRR_VERTICES: dict[str, float] = {
    "0.25Y": 0.25, "0.5Y": 0.5, "1Y": 1.0, "2Y": 2.0, "3Y": 3.0,
    "5Y": 5.0, "10Y": 10.0, "15Y": 15.0, "20Y": 20.0, "30Y": 30.0,
}

GIRR_VERTEX_LABELS = list(GIRR_VERTICES)
GIRR_VERTEX_TENORS = np.array(list(GIRR_VERTICES.values()))

# FRTB FX delta: one "vertex" per currency pair (no term structure), MAR21.24
FX_VERTEX = "SPOT"
# FRTB equity delta: one sensitivity per issuer's spot price, MAR21.25 (repo rates ignored)
EQ_VERTEX = "SPOT"
EQ_BUCKETS = [str(b) for b in range(1, 14)]  # MAR21.72: 1-11 by size/economy/sector, 12-13 indices
REPORTING_CURRENCY = "USD"


def fx_bucket(pair: str, reporting_currency: str = REPORTING_CURRENCY) -> str:
    """FRTB FX bucket of a pair: the currency that is not the reporting currency
    (EURUSD -> EUR, USDCAD -> CAD)."""
    base, quote = pair[:3], pair[3:]
    return quote if base == reporting_currency else base

# (source_system, sensitivity_type, unit) -> (canonical measure, multiplier)
# Canonical units follow the risk factor's canonical shock unit, so that PnL = delta x shock:
#   rates (ABSOLUTE, bp):        DELTA = dPV per +1bp,             GAMMA = d2PV / d(bp)^2
#   FX / equity spot (RELATIVE, decimal): DELTA = dPV per unit relative move, GAMMA = d2PV / d(rel)^2
SENSITIVITY_CONVENTIONS: dict[tuple[str, str, str], tuple[str, float]] = {
    # FRTB MAR21.19: s = (V(r + 0.0001) - V(r)) / 0.0001  -> per unit of rate
    ("FRTB", "GIRR_DELTA", "USD_PER_UNIT_RATE"): ("DELTA", 1e-4),
    # Front-office DV01 quoted as a positive number for a loss when rates rise 1bp
    ("FO", "DV01", "USD_PER_BP_LOSS_POSITIVE"): ("DELTA", -1.0),
    ("FO", "GAMMA", "USD_PER_BP2"): ("GAMMA", 1.0),
    # FRTB MAR21.24: s = (V(1.01 FX) - V(FX)) / 0.01  -> per unit of relative move
    ("FRTB", "FX_DELTA", "USD_PER_UNIT_RELATIVE"): ("DELTA", 1.0),
    # Front-office FX delta quoted per 1% spot move, FX gamma per (1%)^2
    ("FO", "FX_DELTA", "USD_PER_1PCT"): ("DELTA", 100.0),
    ("FO", "FX_GAMMA", "USD_PER_1PCT2"): ("GAMMA", 1e4),
    # FRTB MAR21.25: s = (V(1.01 EQ) - V(EQ)) / 0.01  -> per unit of relative move
    ("FRTB", "EQ_DELTA", "USD_PER_UNIT_RELATIVE"): ("DELTA", 1.0),
    # Front-office equity delta per 1% price move, equity gamma per (1%)^2
    ("FO", "EQ_DELTA", "USD_PER_1PCT"): ("DELTA", 100.0),
    ("FO", "EQ_GAMMA", "USD_PER_1PCT2"): ("GAMMA", 1e4),
}

# Scenario shock units -> multiplier to canonical units (bp for rates, decimal for relative)
SHOCK_UNIT_FACTORS: dict[tuple[str, str], float] = {
    ("ABSOLUTE", "BP"): 1.0,
    ("ABSOLUTE", "DECIMAL"): 1e4,
    ("ABSOLUTE", "PCT"): 100.0,
    ("RELATIVE", "DECIMAL"): 1.0,
    ("RELATIVE", "PCT"): 0.01,
}


def tenor_label_to_years(label: str) -> float:
    """'1M' -> 1/12, '6M' -> 0.5, '0.25Y' -> 0.25, '10Y' -> 10."""
    label = label.strip().upper()
    unit, value = label[-1], float(label[:-1])
    if unit == "Y":
        return value
    if unit == "M":
        return value / 12.0
    if unit == "W":
        return value * 7.0 / 365.0
    if unit == "D":
        return value / 365.0
    raise ValueError(f"Cannot parse tenor label {label!r}")


def rf_sort_key(rf_id: str) -> tuple[str, float]:
    """Sort key for ids like IR.USD.TSY.ZERO.10Y: by curve prefix, then by tenor."""
    prefix, _, tenor = str(rf_id).rpartition(".")
    try:
        return prefix, tenor_label_to_years(tenor)
    except ValueError:
        return str(rf_id), 0.0


def rf_short_labels(rf_ids: list[str]) -> dict[str, str]:
    """Readable column labels: just the tenor ('5Y') when all ids share one curve,
    otherwise curve + tenor ('SOFR.5Y', 'TSY.5Y') so labels stay unique; FX spot -> pair,
    equity spot -> equity id."""
    prefixes = {str(r).rpartition(".")[0] for r in rf_ids}
    out = {}
    for r in rf_ids:
        parts = str(r).split(".")
        if parts[0] in ("FX", "EQ") and len(parts) == 3:  # FX.EURUSD.SPOT -> EURUSD, EQ.X.SPOT -> X
            out[r] = parts[1]
        else:
            out[r] = parts[-1] if len(prefixes) == 1 or len(parts) < 3 else f"{parts[-3]}.{parts[-1]}"
    return out
