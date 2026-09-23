"""Archive loaders: HF urekmazino69 CSV.gz and AKT8 Parquet -> canonical floorsheet.

Read-only over the source archives; paths come from the caller (CLI flags or
env vars), never hardcoded here.

Contract ids: AKT8 ``contractId`` is unique per day and used as-is (VARCHAR).
HF ``contract_no`` is reused across rows, so the ``id`` column is used as
contract_id when it is unique and non-null for the day; otherwise a
deterministic ``hf-<yyyymmdd>-<row#>`` id is built from file order.
"""
from __future__ import annotations

import datetime as dt
import gzip
from pathlib import Path

import polars as pl

from nepse import schema

AKT8_SOURCE = "akt8_tradedata"
HF_SOURCE = "hf_urekmazino69"

HF_DTYPES = {
    "contract_no": pl.String,
    "calculation_date": pl.String,
    "time": pl.String,
    "stock_symbol": pl.String,
    "buyer": pl.String,
    "seller": pl.String,
    "quantity": pl.String,
    "rate": pl.String,
    "amount": pl.String,
    "id": pl.String,
}


def _clean_num(raw: pl.Expr) -> pl.Expr:
    return raw.str.replace_all(",", "").str.strip_chars()


def load_akt8_day(
    path: str | Path, ingested_at: dt.datetime
) -> tuple[int, pl.DataFrame, pl.DataFrame]:
    """Return (source row count, canonical floorsheet, broker id/name pairs)."""
    raw = pl.read_parquet(
        path,
        columns=[
            "symbol",
            "buyerMemberId",
            "sellerMemberId",
            "contractId",
            "contractQuantity",
            "contractRate",
            "contractAmount",
            "businessDate",
            "buyerBrokerName",
            "sellerBrokerName",
            "tradeTime",
        ],
    )
    day = raw.with_columns(
        pl.col("contractId").cast(pl.String).alias("contract_id"),
        pl.col("businessDate").dt.replace_time_zone(None).dt.date().alias("trade_date"),
        # tradeTime wall clock is Nepal-local market time (09:xx-15:xx) with a
        # UTC label; keep the wall time as the local trade_time.
        pl.col("tradeTime").dt.replace_time_zone(None).dt.time().alias("trade_time"),
        pl.col("symbol").cast(pl.String).str.strip_chars().str.to_uppercase().alias("symbol"),
        _clean_num(pl.col("buyerMemberId")).cast(pl.Int16, strict=False).alias("buyer_broker"),
        _clean_num(pl.col("sellerMemberId")).cast(pl.Int16, strict=False).alias("seller_broker"),
        pl.col("contractQuantity").cast(pl.Float64).alias("quantity"),
        pl.col("contractRate").cast(pl.Decimal(12, 2)).alias("rate"),
        pl.col("contractAmount").cast(pl.Decimal(18, 2)).alias("amount"),
        pl.lit(AKT8_SOURCE).alias("source"),
        pl.lit(ingested_at).alias("ingested_at"),
    ).select(schema.FLOORSHEET_COLUMNS)
    brokers = pl.concat(
        [
            raw.select(
                _clean_num(pl.col("buyerMemberId")).alias("broker_id"),
                pl.col("buyerBrokerName").cast(pl.String).alias("name"),
            ),
            raw.select(
                _clean_num(pl.col("sellerMemberId")).alias("broker_id"),
                pl.col("sellerBrokerName").cast(pl.String).alias("name"),
            ),
        ]
    )
    return raw.height, day, brokers


def load_hf_day(path: str | Path, ingested_at: dt.datetime) -> tuple[int, pl.DataFrame, str]:
    """Return (source row count, canonical floorsheet, contract-id strategy)."""
    with gzip.open(path, "rb") as fh:
        raw = pl.read_csv(
            fh,
            schema_overrides=HF_DTYPES,  # type: ignore[arg-type]
            columns=list(HF_DTYPES),
            null_values=["", "nan", "NaN", "null"],
        )
    date_key = Path(path).name.replace(".csv.gz", "")
    file_date = dt.date.fromisoformat(date_key)
    ids = raw["id"].to_list()
    if all(v is not None and v != "" for v in ids) and len(set(ids)) == len(ids):
        contract_id = pl.col("id").cast(pl.String)
        id_strategy = "id"
    else:
        contract_id = pl.lit(f"hf-{date_key.replace('-', '')}-") + (
            pl.int_range(pl.len()).cast(pl.String).str.zfill(6)
        )
        id_strategy = "synthetic"
    day = raw.with_columns(
        contract_id.alias("contract_id"),
        pl.lit(file_date).alias("trade_date"),
        pl.col("time").str.strptime(pl.Time, "%H:%M:%S", strict=False).alias("trade_time"),
        pl.col("stock_symbol").str.strip_chars().str.to_uppercase().alias("symbol"),
        _clean_num(pl.col("buyer")).cast(pl.Int16, strict=False).alias("buyer_broker"),
        _clean_num(pl.col("seller")).cast(pl.Int16, strict=False).alias("seller_broker"),
        _clean_num(pl.col("quantity")).cast(pl.Float64, strict=False).alias("quantity"),
        _clean_num(pl.col("rate")).cast(pl.Decimal(12, 2), strict=False).alias("rate"),
        _clean_num(pl.col("amount")).cast(pl.Decimal(18, 2), strict=False).alias("amount"),
        pl.lit(HF_SOURCE).alias("source"),
        pl.lit(ingested_at).alias("ingested_at"),
    ).select(schema.FLOORSHEET_COLUMNS)
    return raw.height, day, id_strategy
