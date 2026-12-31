"""Source-table contracts: which tables each upstream system provides, schema and keys.

Explicit schemas (never inferSchema) are part of the data contract: a type change upstream
fails loudly at ingestion instead of silently producing wrong PnL.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def _schema(*cols: tuple[str, object, bool]) -> StructType:
    return StructType([StructField(n, t, nullable) for n, t, nullable in cols])


S, D, INT, DT = StringType(), DoubleType(), IntegerType(), DateType()


@dataclass(frozen=True)
class SourceTable:
    name: str  # engine staging name (stg_<name>)
    system: str  # POSITION_DATA | SENSITIVITIES_DATA | SHOCKS_DATA | REFERENCE
    source_object: str  # file stem / database table name
    schema: StructType
    primary_key: tuple[str, ...]
    has_business_date: bool = True


SOURCE_TABLES: list[SourceTable] = [
    # ------------------------------------------------------------- position data
    SourceTable("positions", "POSITION_DATA", "positions", _schema(
        ("business_date", DT, False), ("position_id", S, False), ("trade_id", S, False),
        ("book_id", S, False), ("desk_id", S, False), ("product_type", S, False),
        ("instrument_id", S, False), ("currency", S, False), ("notional", D, False),
        ("trade_date", DT, True), ("source_system", S, False),
    ), ("business_date", "position_id")),
    SourceTable("bond_terms", "POSITION_DATA", "bond_terms", _schema(
        ("business_date", DT, False), ("instrument_id", S, False), ("isin", S, True),
        ("issuer", S, True), ("currency", S, False), ("issue_date", DT, False),
        ("maturity_date", DT, False), ("coupon_rate", D, False), ("coupon_frequency", INT, False),
        ("day_count", S, False), ("business_day_convention", S, False), ("calendar_id", S, False),
        ("discount_curve_id", S, False),
    ), ("business_date", "instrument_id")),
    SourceTable("frn_terms", "POSITION_DATA", "frn_terms", _schema(
        ("business_date", DT, False), ("instrument_id", S, False), ("isin", S, True),
        ("issuer", S, True), ("currency", S, False), ("issue_date", DT, False),
        ("maturity_date", DT, False), ("index_id", S, False), ("spread_bp", D, False),
        ("reset_frequency", INT, False), ("fixing_lag_days", INT, False), ("day_count", S, False),
        ("business_day_convention", S, False), ("calendar_id", S, False),
        ("projection_curve_id", S, False), ("discount_curve_id", S, False),
    ), ("business_date", "instrument_id")),
    SourceTable("swap_terms", "POSITION_DATA", "swap_terms", _schema(
        ("business_date", DT, False), ("instrument_id", S, False), ("currency", S, False),
        ("effective_date", DT, False), ("maturity_date", DT, False), ("fixed_rate", D, False),
        ("fixed_frequency", INT, False), ("fixed_day_count", S, False), ("float_index_id", S, False),
        ("float_spread_bp", D, False), ("float_reset_frequency", INT, False), ("fixing_lag_days", INT, False),
        ("float_day_count", S, False), ("business_day_convention", S, False), ("calendar_id", S, False),
        ("projection_curve_id", S, False), ("discount_curve_id", S, False),
    ), ("business_date", "instrument_id")),
    SourceTable("fx_forward_terms", "POSITION_DATA", "fx_forward_terms", _schema(
        ("business_date", DT, False), ("instrument_id", S, False), ("currency", S, False),
        ("currency_pair", S, False), ("base_currency", S, False), ("quote_currency", S, False),
        ("forward_rate", D, False), ("delivery_date", DT, False), ("settlement_type", S, True),
        ("base_discount_curve_id", S, False), ("quote_discount_curve_id", S, False),
    ), ("business_date", "instrument_id")),
    SourceTable("equity_terms", "POSITION_DATA", "equity_terms", _schema(
        ("business_date", DT, False), ("instrument_id", S, False), ("equity_id", S, False),
        ("isin", S, True), ("issuer", S, True), ("price_currency", S, False), ("exchange", S, True),
        ("country", S, True), ("sector", S, True), ("market_cap", S, True), ("frtb_bucket", S, False),
        ("fx_pair", S, True),
    ), ("business_date", "instrument_id")),
    SourceTable("equity_option_terms", "POSITION_DATA", "equity_option_terms", _schema(
        ("business_date", DT, False), ("instrument_id", S, False), ("equity_id", S, False),
        ("option_type", S, False), ("exercise_style", S, False), ("strike", D, False),
        ("expiry_date", DT, False), ("contract_multiplier", D, False), ("price_currency", S, False),
        ("discount_curve_id", S, False), ("settlement_type", S, True), ("exchange", S, True),
        ("frtb_bucket", S, False), ("fx_pair", S, True),
    ), ("business_date", "instrument_id")),
    # ------------------------------------------------------------- sensitivities
    SourceTable("fo_sensitivities", "SENSITIVITIES_DATA", "fo_sensitivities", _schema(
        ("business_date", DT, False), ("position_id", S, False), ("trade_id", S, False),
        ("risk_factor_name", S, False), ("sensitivity_type", S, False),
        ("sensitivity_value", D, False), ("unit", S, False), ("pricing_model", S, True),
        ("source_system", S, False),
    ), ("business_date", "position_id", "risk_factor_name", "sensitivity_type")),
    SourceTable("frtb_sensitivities", "SENSITIVITIES_DATA", "frtb_sensitivities", _schema(
        ("business_date", DT, False), ("trade_id", S, False), ("position_id", S, False),
        ("risk_class", S, False), ("risk_type", S, False), ("bucket", S, False),
        ("risk_factor", S, False), ("vertex", S, False), ("sensitivity_type", S, False),
        ("sensitivity_value", D, False), ("unit", S, False), ("reporting_currency", S, False),
        ("source_system", S, False),
    ), ("business_date", "position_id", "risk_class", "risk_type", "bucket", "risk_factor", "vertex")),
    # ------------------------------------------------------------- scenario shocks
    SourceTable("risk_factors", "SHOCKS_DATA", "risk_factors", _schema(
        ("rf_id", S, False), ("risk_class", S, False), ("rf_type", S, False), ("currency", S, False),
        ("curve_id", S, True), ("tenor_label", S, True), ("tenor_years", D, True),
        ("shock_type", S, False), ("shock_unit", S, False), ("description", S, True),
    ), ("rf_id",), has_business_date=False),
    SourceTable("scenario_sets", "SHOCKS_DATA", "scenario_sets", _schema(
        ("business_date", DT, False), ("scenario_set", S, False), ("description", S, True),
        ("window_start", DT, True), ("window_end", DT, True), ("horizon_days", INT, False),
        ("n_scenarios", INT, False), ("data_origin", S, True),
    ), ("business_date", "scenario_set")),
    SourceTable("scenario_shocks", "SHOCKS_DATA", "scenario_shocks", _schema(
        ("business_date", DT, False), ("scenario_set", S, False), ("scenario_id", S, False),
        ("scenario_date", DT, True), ("scenario_name", S, True), ("rf_id", S, False),
        ("shock_value", D, False), ("shock_unit", S, False),
    ), ("business_date", "scenario_set", "scenario_id", "rf_id")),
    # ------------------------------------------------------------- Reference
    SourceTable("yield_curves", "REFERENCE", "yield_curves", _schema(
        ("business_date", DT, False), ("curve_id", S, False), ("currency", S, False),
        ("tenor_label", S, False), ("tenor_years", D, False), ("zero_rate", D, False),
        ("compounding", S, False), ("interpolation", S, False), ("curve_source", S, True),
    ), ("business_date", "curve_id", "tenor_label")),
    SourceTable("holiday_calendars", "REFERENCE", "holiday_calendars", _schema(
        ("calendar_id", S, False), ("holiday_date", DT, False), ("holiday_name", S, True),
    ), ("calendar_id", "holiday_date"), has_business_date=False),
    SourceTable("rate_fixings", "REFERENCE", "rate_fixings", _schema(
        ("index_id", S, False), ("fixing_date", DT, False), ("rate", D, False),
        ("source", S, True),
    ), ("index_id", "fixing_date"), has_business_date=False),
    SourceTable("fx_spot_rates", "REFERENCE", "fx_spot_rates", _schema(
        ("business_date", DT, False), ("currency_pair", S, False), ("spot_rate", D, False),
        ("source", S, True),
    ), ("business_date", "currency_pair")),
    SourceTable("equity_prices", "REFERENCE", "equity_prices", _schema(
        ("business_date", DT, False), ("equity_id", S, False), ("price", D, False),
        ("currency", S, False), ("source", S, True),
    ), ("business_date", "equity_id")),
    SourceTable("equity_vol_surfaces", "REFERENCE", "equity_vol_surfaces", _schema(
        ("business_date", DT, False), ("equity_id", S, False), ("vol_surface_id", S, False),
        ("tenor_label", S, False), ("tenor_years", D, False), ("implied_vol", D, False),
        ("vol_type", S, False), ("source", S, True),
    ), ("business_date", "equity_id", "tenor_label")),
    SourceTable("rf_name_mapping", "REFERENCE", "rf_name_mapping", _schema(
        ("source_system", S, False), ("source_risk_factor", S, False), ("rf_id", S, False),
        ("mapping_status", S, False), ("effective_from", DT, False),
    ), ("source_system", "source_risk_factor"), has_business_date=False),
]

SOURCE_TABLES_BY_NAME = {t.name: t for t in SOURCE_TABLES}
