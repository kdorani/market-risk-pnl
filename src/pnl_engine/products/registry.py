"""Product registry: maps source product types to instrument builders."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import date, datetime

import pandas as pd

from .base import Instrument, PricerNotImplemented
from .equity import Equity
from .equity_option import EquityOption
from .fixed_rate_bond import FixedRateBond
from .floating_rate_bond import FloatingRateBond
from .fx_forward import FxForward
from .interest_rate_swap import InterestRateSwap


def _as_date(value) -> date:
    """Accept date, datetime, pandas/numpy timestamps or ISO strings (Arrow may give any)."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return pd.Timestamp(value).date()


def _build_fixed_rate_bond(row: Mapping) -> FixedRateBond:
    return FixedRateBond(
        position_id=row["position_id"],
        trade_id=row["trade_id"],
        instrument_id=row["instrument_id"],
        currency=row["currency"],
        notional=float(row["notional"]),
        coupon_rate=float(row["coupon_rate"]),
        coupon_frequency=int(row["coupon_frequency"]),
        issue_date=_as_date(row["issue_date"]),
        maturity_date=_as_date(row["maturity_date"]),
        day_count=row["day_count"],
        business_day_convention=row["business_day_convention"],
        calendar_id=row["calendar_id"],
        discount_curve_id=row["discount_curve_id"],
    )


def _build_floating_rate_bond(row: Mapping) -> FloatingRateBond:
    return FloatingRateBond(
        position_id=row["position_id"],
        trade_id=row["trade_id"],
        instrument_id=row["instrument_id"],
        currency=row["currency"],
        notional=float(row["notional"]),
        index_id=row["index_id"],
        spread_bp=float(row["spread_bp"]),
        reset_frequency=int(row["reset_frequency"]),
        fixing_lag_days=int(row["fixing_lag_days"]),
        issue_date=_as_date(row["issue_date"]),
        maturity_date=_as_date(row["maturity_date"]),
        day_count=row["day_count"],
        business_day_convention=row["business_day_convention"],
        calendar_id=row["calendar_id"],
        projection_curve_id=row["projection_curve_id"],
        discount_curve_id=row["discount_curve_id"],
    )


def _build_interest_rate_swap(row: Mapping) -> InterestRateSwap:
    return InterestRateSwap(
        position_id=row["position_id"],
        trade_id=row["trade_id"],
        instrument_id=row["instrument_id"],
        currency=row["currency"],
        notional=float(row["notional"]),
        effective_date=_as_date(row["effective_date"]),
        maturity_date=_as_date(row["maturity_date"]),
        fixed_rate=float(row["fixed_rate"]),
        fixed_frequency=int(row["fixed_frequency"]),
        fixed_day_count=row["fixed_day_count"],
        float_index_id=row["float_index_id"],
        float_spread_bp=float(row["float_spread_bp"]),
        float_reset_frequency=int(row["float_reset_frequency"]),
        fixing_lag_days=int(row["fixing_lag_days"]),
        float_day_count=row["float_day_count"],
        business_day_convention=row["business_day_convention"],
        calendar_id=row["calendar_id"],
        projection_curve_id=row["projection_curve_id"],
        discount_curve_id=row["discount_curve_id"],
    )


def _build_fx_forward(row: Mapping) -> FxForward:
    return FxForward(
        position_id=row["position_id"],
        trade_id=row["trade_id"],
        instrument_id=row["instrument_id"],
        currency=row["currency"],
        notional=float(row["notional"]),
        currency_pair=row["currency_pair"],
        base_currency=row["base_currency"],
        quote_currency=row["quote_currency"],
        forward_rate=float(row["forward_rate"]),
        delivery_date=_as_date(row["delivery_date"]),
        base_discount_curve_id=row["base_discount_curve_id"],
        quote_discount_curve_id=row["quote_discount_curve_id"],
    )


def _build_equity(row: Mapping) -> Equity:
    fx_pair = row.get("fx_pair")
    bucket = row.get("frtb_bucket")
    return Equity(
        position_id=row["position_id"],
        trade_id=row["trade_id"],
        instrument_id=row["instrument_id"],
        currency=row["currency"],
        notional=float(row["notional"]),
        equity_id=row["equity_id"],
        price_currency=row["price_currency"],
        fx_pair=fx_pair if isinstance(fx_pair, str) and fx_pair else None,
        frtb_bucket=None if bucket is None or (isinstance(bucket, float) and bucket != bucket) else str(bucket),
    )


def _opt_str(value) -> str | None:
    """None for a missing / NaN / empty value, else the value as a string (CSV ints -> '7')."""
    if value is None or (isinstance(value, float) and value != value) or value == "":
        return None
    return str(value)


def _build_equity_option(row: Mapping) -> EquityOption:
    return EquityOption(
        position_id=row["position_id"],
        trade_id=row["trade_id"],
        instrument_id=row["instrument_id"],
        currency=row["currency"],
        notional=float(row["notional"]),
        equity_id=row["equity_id"],
        option_type=row["option_type"],
        strike=float(row["strike"]),
        expiry_date=_as_date(row["expiry_date"]),
        contract_multiplier=float(row["contract_multiplier"]),
        price_currency=row["price_currency"],
        discount_curve_id=row["discount_curve_id"],
        exercise_style=row.get("exercise_style") or "EUROPEAN",
        fx_pair=_opt_str(row.get("fx_pair")),
        frtb_bucket=_opt_str(row.get("frtb_bucket")),
    )


IMPLEMENTED: dict[str, Callable[[Mapping], Instrument]] = {
    "FIXED_RATE_BOND": _build_fixed_rate_bond,
    "FLOATING_RATE_BOND": _build_floating_rate_bond,
    "INTEREST_RATE_SWAP": _build_interest_rate_swap,
    "FX_FORWARD": _build_fx_forward,
    "EQUITY": _build_equity,
    "EQUITY_OPTION": _build_equity_option,
}

# Product types the engine is designed for but whose pricers are not written yet.
PLANNED: dict[str, str] = {
    "COMMODITY_FORWARD": "commodity forward curve, relative shocks per delivery month",
}

SUPPORTED_PRODUCT_TYPES = set(IMPLEMENTED) | set(PLANNED)


def build_instrument(row: Mapping) -> Instrument:
    product_type = row["product_type"]
    if product_type in IMPLEMENTED:
        return IMPLEMENTED[product_type](row)
    if product_type in PLANNED:
        raise PricerNotImplemented(f"{product_type}: pricer planned ({PLANNED[product_type]})")
    raise ValueError(f"Unknown product type {product_type!r}")
