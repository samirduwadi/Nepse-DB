"""Merolagani floorsheet day fetcher (STEP4C re-fetch of truncated viking days).

Fetches every page of one day through the ASP.NET postback: search with the
date filter, then page with PagerControl1 hdnCurrentPage/btnPaging, carrying
the fresh form fields from each response. Loops until page == "Total pages"
(short pages are normal and never stop the loop). Pages within a day are
sequential (viewstate chaining); parallelism is across days (threads, each
with its own session). Raw day files go to
``data/raw/merolagani/floorsheet/<date>.parquet`` (atomic).
"""
from __future__ import annotations

import datetime as dt
import re
import time

import httpx
import polars as pl
from bs4 import BeautifulSoup

from nepse import config, schema
from nepse.sources.merolagani_counts import (
    DATE_FIELD,
    EVENT_TARGET,
    URL,
    _form_fields,
    parse_n,
)

RAW_COLUMNS = ["page", "txn", "symbol", "buyer", "seller", "qty", "rate", "amount"]

RAW_SCHEMA = {
    "page": pl.Int32,
    "txn": pl.String,
    "symbol": pl.String,
    "buyer": pl.String,
    "seller": pl.String,
    "qty": pl.String,
    "rate": pl.String,
    "amount": pl.String,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

_TP_RE = re.compile(r"Total pages:\s*(\d+)", re.IGNORECASE)
PAGE_DELAY = 1.0


def parse_page(html: str) -> tuple[list[list[str]], int]:
    """(8-cell rows, total pages) from one result page."""
    soup = BeautifulSoup(html, "html.parser")
    rows = [
        [c.get_text(strip=True) for c in tr.select("td")]
        for tr in soup.select("table.table tbody tr")
    ]
    rows = [r for r in rows if len(r) == 8]
    text = soup.get_text(" ", strip=True)
    m = _TP_RE.search(re.sub(r"\s+", " ", text))
    if not m:
        raise ValueError("Total pages not found in page")
    return rows, int(m.group(1))


def fetch_day_pages(day: dt.date, client: httpx.Client) -> tuple[int, list[tuple[int, list[str]]]]:
    """All (page, row) pairs for a day. Returns (reported N, pages)."""
    get = client.get(URL, timeout=40)
    get.raise_for_status()
    form = _form_fields(get.text)
    form["__EVENTTARGET"] = EVENT_TARGET
    form[DATE_FIELD] = day.strftime("%m/%d/%Y")
    post = client.post(URL, data=form, timeout=60)
    post.raise_for_status()
    out: list[tuple[int, list[str]]] = []
    page = 1
    while True:
        rows, total = parse_page(post.text)
        out.extend((page, r) for r in rows)
        if page >= total:
            n = parse_n(post.text)
            return (n if n is not None else sum(1 for _ in out)), out
        page += 1
        form = _form_fields(post.text)
        form["__EVENTTARGET"] = ""
        form["ctl00$ContentPlaceHolder1$PagerControl1$hdnCurrentPage"] = str(page)
        form["ctl00$ContentPlaceHolder1$PagerControl1$btnPaging"] = ""
        time.sleep(PAGE_DELAY)
        post = client.post(URL, data=form, timeout=60)
        post.raise_for_status()


def raw_path(day: dt.date) -> "Path":
    from pathlib import Path

    return config.RAW_DIR / "merolagani" / "floorsheet" / f"{day.isoformat()}.parquet"


def write_raw(day: dt.date, pages: list[tuple[int, list[str]]], fetched_at: dt.datetime) -> str:
    """Write one raw day file (source-shaped rows); returns the path."""
    df = pl.DataFrame(
        {
            "page": [p for p, _ in pages],
            "txn": [r[1] for _, r in pages],
            "symbol": [r[2] for _, r in pages],
            "buyer": [r[3] for _, r in pages],
            "seller": [r[4] for _, r in pages],
            "qty": [r[5] for _, r in pages],
            "rate": [r[6] for _, r in pages],
            "amount": [r[7] for _, r in pages],
            "fetched_at": [fetched_at] * len(pages),
        }
    ).cast(RAW_SCHEMA)  # type: ignore[arg-type]
    path = raw_path(day)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    df.write_parquet(tmp)
    import os

    os.replace(tmp, path)
    return str(path)


def read_raw(day: dt.date) -> pl.DataFrame | None:
    path = raw_path(day)
    return pl.read_parquet(path) if path.exists() else None


MERGED_SOURCE = "merolagani+viking303"
COMPARE_COLS = ["symbol", "buyer_broker", "seller_broker", "quantity", "rate", "amount"]


def to_canonical(raw: pl.DataFrame, day: dt.date, ingested_at: dt.datetime) -> pl.DataFrame:
    """Map source-shaped ML rows to canonical floorsheet (same rules as viking)."""
    from nepse import schema
    from nepse.sources.viking import _clean_num

    return raw.with_columns(
        _clean_num(pl.col("txn")).alias("contract_id"),
        pl.lit(day).alias("trade_date"),
        pl.lit(None, dtype=pl.Time).alias("trade_time"),
        pl.col("symbol").cast(pl.String).str.strip_chars().str.to_uppercase().alias("symbol"),
        schema.normalize_broker(pl.col("buyer")).alias("buyer_broker"),
        schema.normalize_broker(pl.col("seller")).alias("seller_broker"),
        _clean_num(pl.col("qty")).cast(pl.Float64, strict=False).alias("quantity"),
        _clean_num(pl.col("rate")).cast(pl.Decimal(12, 2), strict=False).alias("rate"),
        _clean_num(pl.col("amount")).cast(pl.Decimal(18, 2), strict=False).alias("amount"),
        pl.lit("merolagani").alias("source"),
        pl.lit(ingested_at).alias("ingested_at"),
    ).select(schema.FLOORSHEET_COLUMNS)


def merge_days(
    viking_ok: pl.DataFrame, ml_day: pl.DataFrame, ingested_at: dt.datetime
) -> tuple[pl.DataFrame, int]:
    """Union viking-clean and ML-canonical rows on contract_id.

    Viking wins value mismatches (incumbent, already validated). Returns
    (merged candidate with MERGED_SOURCE, mismatch count).

    Broker columns may be Int (old clean files) or text (new code); both are
    compared as text.
    """
    from nepse import schema

    def _comparable(df: pl.DataFrame) -> pl.DataFrame:
        if df.is_empty():
            return df
        return df.with_columns(
            pl.col("buyer_broker").cast(pl.String),
            pl.col("seller_broker").cast(pl.String),
            pl.col("quantity").cast(pl.Float64),
        )

    viking_ok, ml_day = _comparable(viking_ok), _comparable(ml_day)

    vids = set(viking_ok.get_column("contract_id").to_list()) if not viking_ok.is_empty() else set()
    new_ml = ml_day.filter(~pl.col("contract_id").is_in(vids)) if vids else ml_day
    overlap = ml_day.filter(pl.col("contract_id").is_in(vids)) if vids else ml_day.clear()
    mismatches = 0
    if not overlap.is_empty() and not viking_ok.is_empty():
        both = viking_ok.select(["contract_id"] + COMPARE_COLS).join(
            overlap.select(["contract_id"] + COMPARE_COLS),
            on="contract_id",
            suffix="_ml",
        )
        for col in COMPARE_COLS:
            both = both.with_columns(
                (
                    (pl.col(col) != pl.col(f"{col}_ml"))
                    | (pl.col(col).is_null() != pl.col(f"{col}_ml").is_null())
                ).alias(f"_d_{col}")
            )
        mismatches = both.filter(
            pl.any_horizontal([pl.col(f"_d_{c}") for c in COMPARE_COLS])
        ).height
    merged = pl.concat(
        [
            viking_ok.with_columns(pl.col("quantity").cast(pl.Float64)),
            new_ml.with_columns(pl.col("quantity").cast(pl.Float64)),
        ],
        how="diagonal",
    )
    merged = merged.with_columns(
        pl.lit(MERGED_SOURCE).alias("source"), pl.lit(ingested_at).alias("ingested_at")
    ).select(schema.FLOORSHEET_COLUMNS)
    return merged, mismatches
