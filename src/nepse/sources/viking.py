"""Viking303 Kaggle archive (Merolagani floorsheet scrape, CC0) -> canonical floorsheet.

The zip holds one CSV per trading day; members are read one at a time
directly from the zip (no full extraction). Old files lack the ``Page``
column. ``trade_time`` is always null (Merolagani shows no time).
``trade_date`` comes from the file/member date.
"""
from __future__ import annotations

import datetime as dt
import io
import re
import zipfile
from pathlib import Path

import polars as pl

from nepse import schema

VIKING_SOURCE = "viking303"

_MEMBER_RE = re.compile(r"(\d{4})_(\d{2})_(\d{2})_floorsheet\.csv")
_ALT_RE = re.compile(r"floorsheet_(\d{4})-(\d{2})-(\d{2})\.csv")

VIKING_DTYPES = {
    "#": pl.String,
    "Transact. No.": pl.String,
    "Symbol": pl.String,
    "Buyer": pl.String,
    "Seller": pl.String,
    "Quantity": pl.String,
    "Rate": pl.String,
    "Amount": pl.String,
    "Page": pl.String,
    "Date": pl.String,
}


def _clean_num(raw: pl.Expr) -> pl.Expr:
    # Newer viking CSVs are float-formatted ("33.0", "1,556,928.00"): strip
    # commas and a purely-zero fraction ("3865.0" -> "3865", "3865.50" kept).
    return (
        raw.str.replace_all(",", "")
        .str.strip_chars()
        .str.replace(r"\.0+$", "")
    )


def day_members(zip_path: str | Path) -> dict[str, str]:
    """Map date_key -> zip member for every daily floorsheet CSV in the zip."""
    out: dict[str, str] = {}
    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            m = _MEMBER_RE.search(name) or _ALT_RE.search(name)
            if m:
                y, mo, d = m.group(1), m.group(2), m.group(3)
                out.setdefault(f"{y}-{mo}-{d}", name)
    return out


def load_viking_day(
    zip_path: str | Path, member: str, date_key: str, ingested_at: dt.datetime
) -> tuple[int, pl.DataFrame]:
    """Return (source row count, canonical floorsheet with check_id_date flag)."""
    file_date = dt.date.fromisoformat(date_key)
    with zipfile.ZipFile(zip_path) as zf:
        with zf.open(member) as fh:
            raw = pl.read_csv(
                io.BytesIO(fh.read()),
                schema_overrides={k: v for k, v in VIKING_DTYPES.items()},  # type: ignore[arg-type]
                null_values=["", "nan", "NaN", "null"],
            )
    # Old files lack Page; extra columns (Date) are ignored (file date rules).
    missing = [c for c in ("Transact. No.", "Symbol", "Buyer", "Seller", "Quantity", "Rate", "Amount") if c not in raw.columns]
    if missing:
        raise ValueError(f"{member}: missing columns {missing}")
    day = raw.with_columns(
        _clean_num(pl.col("Transact. No.")).alias("contract_id"),
        pl.lit(file_date).alias("trade_date"),
        pl.lit(None, dtype=pl.Time).alias("trade_time"),
        pl.col("Symbol").cast(pl.String).str.strip_chars().str.to_uppercase().alias("symbol"),
        _clean_num(pl.col("Buyer")).cast(pl.Int16, strict=False).alias("buyer_broker"),
        _clean_num(pl.col("Seller")).cast(pl.Int16, strict=False).alias("seller_broker"),
        _clean_num(pl.col("Quantity")).cast(pl.Float64, strict=False).alias("quantity"),
        _clean_num(pl.col("Rate")).cast(pl.Decimal(12, 2), strict=False).alias("rate"),
        _clean_num(pl.col("Amount")).cast(pl.Decimal(18, 2), strict=False).alias("amount"),
        pl.lit(VIKING_SOURCE).alias("source"),
        pl.lit(ingested_at).alias("ingested_at"),
    ).select(schema.FLOORSHEET_COLUMNS)
    return raw.height, day
