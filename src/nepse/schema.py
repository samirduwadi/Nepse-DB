"""Polars schemas and row validation for every table in docs/SCHEMA.md.

Money/percent conventions, PKs and checks mirror SCHEMA.md. The floorsheet
validator is the strict one: fractional quantities are rejected, never rounded.
"""
from __future__ import annotations

import datetime as dt

import polars as pl

from nepse import config

FLOORSHEET_COLUMNS = [
    "contract_id",
    "trade_date",
    "trade_time",
    "symbol",
    "buyer_broker",
    "seller_broker",
    "quantity",
    "rate",
    "amount",
    "source",
    "ingested_at",
]

FLOORSHEET_SCHEMA = {
    "contract_id": pl.String,
    "trade_date": pl.Date,
    "trade_time": pl.Time,
    "symbol": pl.String,
    "buyer_broker": pl.String,
    "seller_broker": pl.String,
    "quantity": pl.Int64,
    "rate": pl.Decimal(12, 2),
    "amount": pl.Decimal(18, 2),
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

BROKERS_SCHEMA = {
    "broker_id": pl.String,
    "name": pl.String,
    "active": pl.Boolean,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

SYMBOL_HISTORY_COLUMNS = [
    "old_symbol",
    "new_symbol",
    "effective_date",
    "event_type",
    "ratio",
    "source",
    "ingested_at",
]

SYMBOL_HISTORY_SCHEMA = {
    "old_symbol": pl.String,
    "new_symbol": pl.String,
    "effective_date": pl.Date,
    "event_type": pl.String,
    "ratio": pl.String,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

# Dealer codes (e.g. D01) are valid brokers alongside numeric ids.
BROKER_RE = r"^(\d{1,3}|[A-Z]\d{1,3})$"


def normalize_broker(raw: pl.Expr) -> pl.Expr:
    """Broker code as text: numerics without leading zeros, codes uppercased.

    Commas, spaces and float-formatted fractions ("58.0") are stripped first.
    Non-conforming values pass through and are rejected by validation.
    """
    t = (
        raw.cast(pl.String)
        .str.replace_all(",", "")
        .str.strip_chars()
        .str.replace(r"\.0+$", "")
        .str.to_uppercase()
    )
    return (
        pl.when(t.str.contains(r"^\d+$"))
        .then(t.str.replace(r"^0+(\d)", "$1"))
        .otherwise(t)
    )

INGEST_LOG_SCHEMA = {
    "source": pl.String,
    "table_name": pl.String,
    "partition_key": pl.String,
    "status": pl.String,  # pending/done/failed/partial
    "rows_fetched": pl.Int32,
    "rows_expected": pl.Int32,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
    "error": pl.String,
}

EMPTY_FLOORSHEET = pl.DataFrame(schema=FLOORSHEET_SCHEMA)


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def validate_floorsheet(
    df: pl.DataFrame, file_date: dt.date, *, check_id_date: bool = False
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split canonical floorsheet rows into (ok, rejects).

    Rejects carry a ``reason`` column. Checks follow SCHEMA.md exactly:
    qty > 0 whole, rate > 0, amount > 0, amount tolerance, no dup
    contract_id, trade_date matches the file date. Null/empty contract ids,
    null brokers and blank symbols are also rejected.
    With ``check_id_date`` (viking source), a contract_id starting with 8
    digits must start with the file date's YYYYMMDD; otherwise the row is
    rejected as ``contract_id date mismatch``. IDs with no date prefix are
    exempt. Brokers are text: numeric ids or dealer codes like ``D01``.
    """
    if df.is_empty():
        return EMPTY_FLOORSHEET.clone(), _rejects(df, "empty file", file_date)
    df = df.with_columns(
        pl.col("quantity").cast(pl.Float64).alias("_qty_f"),
        pl.col("rate").cast(pl.Float64).alias("_rate_f"),
        pl.col("amount").cast(pl.Float64).alias("_amt_f"),
        # Loaders emit text, but tolerate ints from older frames/tests.
        pl.col("buyer_broker").cast(pl.String).alias("_buy"),
        pl.col("seller_broker").cast(pl.String).alias("_sell"),
    )
    diff = (pl.col("_amt_f") - pl.col("_qty_f") * pl.col("_rate_f")).abs()
    tol = (
        pl.when(pl.col("_amt_f") * config.AMOUNT_REL_TOL > config.AMOUNT_ABS_TOL)
        .then(pl.col("_amt_f") * config.AMOUNT_REL_TOL)
        .otherwise(pl.lit(config.AMOUNT_ABS_TOL))
    )
    reason = (
        pl.when(pl.col("contract_id").is_null() | (pl.col("contract_id") == ""))
        .then(pl.lit("null contract_id"))
        .when(pl.col("symbol").is_null() | (pl.col("symbol") == ""))
        .then(pl.lit("null symbol"))
        .when(pl.col("_buy").is_null() | (pl.col("_buy") == "")
              | pl.col("_sell").is_null() | (pl.col("_sell") == ""))
        .then(pl.lit("null broker"))
        .when(~pl.col("_buy").str.contains(BROKER_RE).fill_null(False)
              | ~pl.col("_sell").str.contains(BROKER_RE).fill_null(False))
        .then(pl.lit("bad broker"))
        .when(pl.col("_qty_f").is_null() | (pl.col("_qty_f") <= 0))
        .then(pl.lit("bad quantity"))
        .when((pl.col("_qty_f") % 1) != 0)
        .then(pl.lit("fractional quantity"))
        .when(pl.col("_rate_f").is_null() | (pl.col("_rate_f") <= 0))
        .then(pl.lit("bad rate"))
        .when(pl.col("_amt_f").is_null() | (pl.col("_amt_f") <= 0))
        .then(pl.lit("bad amount"))
        .when(diff > tol)
        .then(pl.lit("amount mismatch"))
        .when(pl.col("trade_date") != pl.lit(file_date))
        .then(pl.lit("trade_date mismatch"))
        .when(
            pl.lit(check_id_date)
            & pl.col("contract_id").str.contains(r"^\d{8}")
            & (pl.col("contract_id").str.slice(0, 8) != pl.lit(file_date.strftime("%Y%m%d")))
        )
        .then(pl.lit("contract_id date mismatch"))
        .when(pl.col("contract_id").is_first_distinct().not_())
        .then(pl.lit("duplicate contract_id"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("reason")
    )
    df = df.with_columns(reason)
    ok = df.filter(pl.col("reason").is_null()).drop(
        ["reason", "_qty_f", "_rate_f", "_amt_f", "_buy", "_sell"])
    bad = df.filter(pl.col("reason").is_not_null()).drop(
        ["_qty_f", "_rate_f", "_amt_f", "_buy", "_sell"])
    # Whole quantities only: cast float->int now that fractions are rejected.
    ok = ok.with_columns(pl.col("quantity").cast(pl.Float64).cast(pl.Int64))
    ok = ok.select(FLOORSHEET_COLUMNS).cast(FLOORSHEET_SCHEMA)  # type: ignore[arg-type]
    return ok, bad


def _rejects(df: pl.DataFrame, reason: str, file_date: dt.date) -> pl.DataFrame:
    if df.is_empty():
        return pl.DataFrame(
            {"reason": pl.Series([], dtype=pl.String), "trade_date": pl.Series([], dtype=pl.Date)}
        )
    return df.with_columns(
        pl.lit(reason).alias("reason"),
        pl.lit(file_date).alias("trade_date"),
    )
