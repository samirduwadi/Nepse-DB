"""market_summary_daily: official NEPSE summary per trade date (STEP7D).

Table ``data/clean/market_summary_daily/data.parquet``, PK ``trade_date``.
Backfilled from nepalstock ``/api/nots/market-summary-history`` (~1 year;
no market cap server-side). The daily job snapshots today's
``/api/nots/market-summary/`` (with market cap + float cap) and upserts the
same date, preferring the richer row.

    uv run python -m nepse.sources.market_summary --backfill
    uv run python -m nepse.sources.market_summary --verify
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import polars as pl

from nepse import config, storage

TABLE = "market_summary_daily"

SUM_SCHEMA: dict[str, pl.DataType] = {
    "trade_date": pl.Date,
    "turnover": pl.Decimal(18, 2),
    "traded_shares": pl.Int64,
    "transactions": pl.Int64,
    "scrips_traded": pl.Int64,
    "market_cap": pl.Decimal(20, 2),
    "float_market_cap": pl.Decimal(20, 2),
    "source": pl.String,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

# floorsheet_daily_totals sources, best first, for the verification join.
TOTAL_SOURCES = ("nepalstock", "sharehub", "nepsetrading")


def now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def table_path() -> Path:
    return Path(config.CLEAN_DIR) / TABLE / "data.parquet"


def _cache_path() -> Path:
    return Path(config.RAW_DIR) / "nepalstock" / "market_summary_history.json"


def _empty() -> pl.DataFrame:
    return pl.DataFrame(schema=SUM_SCHEMA)


def read_table() -> pl.DataFrame:
    path = table_path()
    if not path.exists():
        return _empty()
    return pl.read_parquet(path)


def parse_history(payload: object, fetched_at: dt.datetime | None = None) -> pl.DataFrame:
    """market-summary-history payload (list of dicts) -> table rows."""
    if not isinstance(payload, list):
        raise ValueError(f"history payload not a list: {type(payload)}")
    fetched_at = fetched_at or now()
    rows = []
    for r in payload:
        if not isinstance(r, dict) or not r.get("businessDate"):
            continue
        try:
            d = dt.date.fromisoformat(str(r["businessDate"])[:10])
        except ValueError:
            continue
        rows.append({
            "trade_date": d,
            "turnover": _dec(r.get("totalTurnover")),
            "traded_shares": _int(r.get("totalTradedShares")),
            "transactions": _int(r.get("totalTransactions")),
            "scrips_traded": _int(r.get("tradedScrips")),
            "market_cap": None,
            "float_market_cap": None,
            "source": "nepalstock",
            "fetched_at": fetched_at,
        })
    return pl.DataFrame(rows, schema=SUM_SCHEMA).sort("trade_date")


def parse_current(payload: object) -> dict[str, object]:
    """market-summary list-of-details -> the 6 figures (no date column)."""
    if not isinstance(payload, list):
        raise ValueError(f"market-summary payload not a list: {type(payload)}")
    by_name = {str(r.get("detail", "")).strip().lower(): r.get("value")
               for r in payload if isinstance(r, dict)}

    def pick(*prefixes: str) -> object:
        for name, value in by_name.items():
            if any(name.startswith(p) for p in prefixes) and value is not None:
                return value
        raise ValueError(f"market-summary missing {prefixes}")

    return {
        "turnover": _dec(pick("total turnover")),
        "traded_shares": _int(pick("total traded shares")),
        "transactions": _int(pick("total transactions")),
        "scrips_traded": _int(pick("total scrips traded")),
        "market_cap": _dec(pick("total market capitalization")),
        "float_market_cap": _dec(pick("total float market capitalization")),
    }


def _dec(v: object) -> Decimal | None:
    if v is None or v == "":
        return None
    try:
        return Decimal(str(v)).quantize(Decimal("0.01"))
    except (ArithmeticError, ValueError):
        return None


def _int(v: object) -> int | None:
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except (ValueError, TypeError):
        return None


def write_snapshot(trade_date: dt.date, payload: object,
                   fetched_at: dt.datetime | None = None) -> pl.DataFrame:
    """Upsert today's row (detail/value payload) for ``trade_date``."""
    fields = parse_current(payload)
    fetched_at = fetched_at or now()
    row = pl.DataFrame([{**fields, "trade_date": trade_date,
                         "source": "nepalstock", "fetched_at": fetched_at}],
                       schema=SUM_SCHEMA)
    return _merge(read_table(), row)


def backfill(history_payload: object, fetched_at: dt.datetime | None = None) -> pl.DataFrame:
    """Merge the history payload into the table (existing richer rows win)."""
    incoming = parse_history(history_payload, fetched_at)
    return _merge(read_table(), incoming)


def _merge(old: pl.DataFrame, new: pl.DataFrame) -> pl.DataFrame:
    """PK upsert on trade_date, preferring the row with market cap."""
    if old.is_empty():
        out = new
    elif new.is_empty():
        out = old
    else:
        both = pl.concat([old.with_columns(pl.lit(1).alias("_old")),
                          new.with_columns(pl.lit(0).alias("_old"))],
                         how="diagonal")
        both = both.with_columns(
            pl.col("market_cap").is_not_null().cast(pl.Int8).alias("_has_cap"))
        out = (both.sort(["trade_date", "_has_cap", "_old"],
                         descending=[False, True, False])
               .unique(subset=["trade_date"], keep="first")
               .drop(["_old", "_has_cap"]))
    out = out.sort("trade_date").select(list(SUM_SCHEMA))
    storage._atomic_write(out, table_path())
    return out


def fetch_history() -> list:
    """Download /api/nots/market-summary-history and cache the raw payload."""
    from nepse.sources.holidays import NepalstockClient

    client = NepalstockClient()
    try:
        payload = client.get_json("/api/nots/market-summary-history")
    finally:
        client.close()
    if not isinstance(payload, list):
        raise ValueError(f"history not a list: {type(payload)}")
    _cache_path().parent.mkdir(parents=True, exist_ok=True)
    _cache_path().write_text(json.dumps(payload))
    return payload


def _totals_by_day() -> pl.DataFrame:
    """floorsheet_daily_totals -> one row per day, best source first."""
    frames = []
    for rank, source in enumerate(TOTAL_SOURCES):
        p = Path(config.CLEAN_DIR) / "floorsheet_daily_totals" / f"{source}.parquet"
        if p.exists():
            frames.append(pl.read_parquet(p).with_columns(
                pl.lit(source).alias("tot_source"), pl.lit(rank).alias("_rank")))
    if not frames:
        return pl.DataFrame()
    return (pl.concat(frames).sort(["trade_date", "_rank"])
            .group_by("trade_date", maintain_order=True)
            .agg(pl.col("tot_source").first(), pl.col("trades").first(),
                 pl.col("quantity").first(), pl.col("amount").first()))


def verify_against_totals() -> dict:
    """Backfilled rows vs floorsheet_daily_totals on the overlapping days."""
    table = read_table()
    if table.is_empty():
        return {"error": "no market_summary_daily rows"}
    tot = _totals_by_day()
    if tot.is_empty():
        return {"error": "no floorsheet totals"}
    j = table.join(tot, on="trade_date", how="inner")
    c_tx = j["transactions"] == j["trades"]
    c_qty = j["traded_shares"] == j["quantity"]
    c_amt = (j["turnover"] - j["amount"]).abs() <= Decimal("0.01")
    checks = c_tx & c_qty & c_amt
    n_ok = int(checks.sum())
    bad = j.filter(~checks)
    return {
        "overlap_rows": j.height, "match": n_ok,
        "match_rate": round(n_ok / j.height, 4) if j.height else None,
        "match_by_field": {"transactions": int(c_tx.sum()),
                           "traded_shares": int(c_qty.sum()),
                           "turnover": int(c_amt.sum())},
        "totals_sources": list(TOTAL_SOURCES),
        "mismatches": bad.select(["trade_date", "tot_source", "transactions", "trades",
                                  "traded_shares", "quantity", "turnover", "amount"]
                                 ).to_dicts(),
    }


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.market_summary")
    p.add_argument("--backfill", action="store_true",
                   help="fetch market-summary-history, merge, write the table")
    p.add_argument("--from-cache", action="store_true",
                   help="merge the cached history payload, no network call")
    p.add_argument("--verify", action="store_true",
                   help="compare the table against floorsheet_daily_totals")
    p.add_argument("--probe", action="store_true",
                   help="try page/size params on the history endpoint once each")
    args = p.parse_args(argv)

    if args.probe:
        from nepse.sources.holidays import NepalstockClient

        client = NepalstockClient()
        try:
            for params in ({"page": "2"}, {"size": "500"}, {"limit": "500"}):
                try:
                    payload = client.get_json("/api/nots/market-summary-history", params)
                    n = len(payload) if isinstance(payload, list) else "n/a"
                    print(f"params {params}: {n} rows")
                except Exception as exc:  # probe result
                    print(f"params {params}: {type(exc).__name__}: {exc}")
        finally:
            client.close()

    if args.backfill:
        out = backfill(fetch_history())
        dates = out["trade_date"].to_list()
        print(f"backfill: {out.height} rows, {dates[0]} .. {dates[-1]} -> {table_path()}")

    if args.from_cache:
        out = backfill(json.loads(_cache_path().read_text()))
        print(f"from cache: {out.height} rows -> {table_path()}")

    if args.verify:
        print(json.dumps(verify_against_totals(), indent=1, default=str))


if __name__ == "__main__":
    main()
