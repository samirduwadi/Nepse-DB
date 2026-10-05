"""indices_daily: NEPSE, the 3 main indices and the 13 sub-indices (STEP7C).

Table ``data/clean/indices_daily/year=YYYY/data.parquet``, PK
``(index_name, trade_date)``, ``index_name`` from the fixed list in
:data:`INDICES` (sharehub's symbols, which are also nepsetrading's codes and
the sub-index names of the ``sectors`` table).

Sources (per field, recorded in ``source``):
- **OHLC + prev_close:** nepsetrading ``GET /api/chart-data?path=
  /historical-chart/daily/unadjusted?code=<CODE>`` (Referer ``/charts``) returns
  column arrays ``t/o/h/l/c/v/pc`` — the whole history in one call (NEPSE back
  to 1997-07-20, sub-indices from 2011-03 or later). nepsetrading's ``v`` is
  **not** the index turnover (for NEPSE it is the float index turnover), so it
  is kept in raw only and never becomes ``turnover``.
- **turnover / volume / transactions:** sharehub ``GET /data/api/v1/index/
  date-wise-data?indexId=<id>&page=&size=`` (2016-10-06 on, ~2,288 rows per
  index, size 500). Its earliest rows carry volume/transactions 0.
- **Daily top-up:** sharehub ``GET /data/api/v1/index/date-wise-analysis?date=
  YYYY-MM-DD`` returns all 17 indices for one day in one call; nepsetrading
  (the 17 history calls) is the fallback.

Raw is kept per index at ``data/raw/nepsetrading/indices/<CODE>.parquet`` and
``data/raw/sharehub/indices/<SYMBOL>.parquet``, plus the daily analysis at
``data/raw/sharehub/indices/analysis/<date>.parquet``. All writes are atomic.

    uv run python -m nepse.sources.indices --fetch          # raw history
    uv run python -m nepse.sources.indices --build          # raw -> clean
    uv run python -m nepse.sources.indices --topup 2026-10-05   # daily
    uv run python -m nepse.sources.indices --verify

At most 1 request per second per site.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import time
from dataclasses import dataclass
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402

from nepse import config, storage  # noqa: E402

try:
    pl.thread_pool_size(int(os.environ.get("POLARS_MAX_THREADS", "2")))
except Exception:  # pragma: no cover - old polars without the knob
    pass

TABLE = "indices_daily"
PK = ["index_name", "trade_date"]
NT_SOURCE = "nepsetrading"
SH_SOURCE = "sharehub"
NT_TABLE = "indices"
SH_TABLE = "indices"
DELAY = 1.0
TIMEOUT = 90.0
PAGE_SIZE = 500

NT_URL = "https://nepsetrading.com/api/chart-data"
NT_REFERER = "https://nepsetrading.com/charts"
SH_URL = "https://sharehubnepal.com/data/api/v1/index"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")

CLEAN_SCHEMA: dict[str, pl.DataType] = {
    "index_name": pl.String,
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "prev_close": pl.Float64,
    "turnover": pl.Float64,
    "volume": pl.Int64,
    "transactions": pl.Int32,
    "index_id": pl.Int32,
    "is_sub_index": pl.Boolean,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

NT_RAW_SCHEMA: dict[str, pl.DataType] = {
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "prev_close": pl.Float64,
    "nt_turnover": pl.Float64,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

SH_RAW_SCHEMA: dict[str, pl.DataType] = {
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "turnover": pl.Float64,
    "volume": pl.Int64,
    "transactions": pl.Int32,
    "change": pl.Float64,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

# The daily analysis raw adds the symbol it is keyed by.
ANALYSIS_RAW_SCHEMA: dict[str, pl.DataType] = {
    **SH_RAW_SCHEMA, "index_name": pl.String,
}


@dataclass(frozen=True)
class Index:
    """One index: the symbols and ids used by every source we merge."""

    name: str
    title: str
    index_id: int  # nepalstock id (official); None-free by construction
    sharehub_id: int
    is_sub_index: bool


INDICES: tuple[Index, ...] = (
    Index("NEPSE", "NEPSE Index", 58, 1, False),
    Index("SENSITIVE", "Sensitive Index", 57, 3, False),
    Index("FLOAT", "Float Index", 62, 2, False),
    Index("SENFLOAT", "Sensitive Float Index", 63, 4, False),
    Index("BANKING", "Banking SubIndex", 51, 5, True),
    Index("HOTELS", "Hotels And Tourism Index", 52, 6, True),
    Index("OTHERS", "Others Index", 53, 7, True),
    Index("HYDROPOWER", "HydroPower Index", 54, 8, True),
    Index("DEVBANK", "Development Bank Index", 55, 9, True),
    Index("MANUFACTURE", "Manufacturing And Processing", 56, 10, True),
    Index("NONLIFEINSU", "Non Life Insurance", 59, 11, True),
    Index("FINANCE", "Finance Index", 60, 12, True),
    Index("TRADING", "Trading Index", 61, 13, True),
    Index("MICROFINANCE", "Microfinance Index", 64, 14, True),
    Index("LIFEINSU", "Life Insurance", 65, 15, True),
    Index("MUTUAL", "Mutual Fund", 66, 16, True),
    Index("INVESTMENT", "Investment Index", 67, 17, True),
)

INDEX_NAMES: tuple[str, ...] = tuple(i.name for i in INDICES)
# The 4 indices nepalstock reports on /api/nots/nepse-index (the others are
# sub-indices it has no endpoint for).
NEPALSTOCK_IDS: dict[int, str] = {i.index_id: i.name for i in INDICES[:4]}

HISTORY_START = "1997-07-20"
SHAREHUB_START = "2016-10-06"

# Where a corrected turnover/volume/transactions came from (STEP7C fix).
# sharehub's index series serves intraday snapshots on ~14% of the days, so
# NEPSE comes from ``floorsheet_daily_totals`` and the sub-indices from our own
# floorsheet (equity securities only, which is what the sub-indices cover).
TOTALS_LABEL = "floorsheet_totals"
OWN_LABEL = "own_floorsheet"
# Reported totals, most authoritative first (nepalstock is the official one).
TOTALS_SOURCES = ("nepalstock", "sharehub", "nepsetrading")
# Our own clean floorsheet day only ever witnesses agreement, never supplies
# the value; the value itself always comes from ``floorsheet_daily_totals``.
WITNESS = "own_floorsheet_day"
MIN_AGREEING = 2
AMOUNT_TOL = 0.01
FLOORSHEET_TABLE = "floorsheet"


def index_by_name(name: str) -> Index:
    for i in INDICES:
        if i.name == name:
            return i
    raise KeyError(name)


# ------------------------------------------------------------------ paths

def raw_path(source: str, key: str) -> Path:
    return Path(config.RAW_DIR) / source / (NT_TABLE if source == NT_SOURCE else SH_TABLE) / f"{key}.parquet"


def analysis_path(date_key: str) -> Path:
    return Path(config.RAW_DIR) / SH_SOURCE / NT_TABLE / "analysis" / f"{date_key}.parquet"


def year_path(year: int) -> Path:
    return Path(config.CLEAN_DIR) / TABLE / f"year={year}" / "data.parquet"


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


# ----------------------------------------------------------------- clients

def _nt_client() -> httpx.Client:
    return httpx.Client(timeout=TIMEOUT, headers={"User-Agent": UA,
                                                  "Referer": NT_REFERER,
                                                  "accept": "application/json"})


def _sh_client() -> httpx.Client:
    return httpx.Client(timeout=TIMEOUT, headers={"User-Agent": UA,
                                                  "Referer": "https://sharehubnepal.com/nepse/index",
                                                  "accept": "application/json"})


def _get(client: httpx.Client, url: str, params: dict, what: str) -> httpx.Response:
    """One GET with a 1 s gap before it; 403/429 raise (the caller backs off)."""
    time.sleep(DELAY)
    try:
        resp = client.get(url, params=params, timeout=TIMEOUT)
    except httpx.TimeoutException as exc:
        raise RuntimeError(f"timeout {what}: {exc}") from exc
    if resp.status_code in (403, 429):
        raise RuntimeError(f"{resp.status_code} {what}")
    resp.raise_for_status()
    return resp


# --------------------------------------------------------------- parsers

def parse_nepsetrading(payload: dict) -> pl.DataFrame:
    """nepsetrading chart-data arrays -> the nepsetrading raw frame.

    ``s`` must be ``ok`` and every array the same length; ``t`` is epoch
    seconds at UTC midnight. ``v`` is kept as ``nt_turnover`` (raw only: for
    NEPSE it is the float index turnover, not the official one).
    """
    if payload.get("s") != "ok":
        raise ValueError(f"nepsetrading status {payload.get('s')!r}")
    cols = {k: payload.get(k) for k in ("t", "o", "h", "l", "c", "v", "pc")}
    if any(not isinstance(v, list) for v in cols.values()):
        raise ValueError("nepsetrading payload has non-list columns")
    n = len(cols["t"])
    if n == 0 or any(len(v) != n for v in cols.values()):
        raise ValueError(f"nepsetrading arrays have different lengths: "
                         f"{ {k: len(v) for k, v in cols.items()} }")
    return pl.DataFrame(
        {
            "trade_date": [dt.datetime.fromtimestamp(int(t), dt.UTC).date()
                           for t in cols["t"]],
            "open": cols["o"], "high": cols["h"], "low": cols["l"], "close": cols["c"],
            "prev_close": cols["pc"], "nt_turnover": cols["v"],
        },
        schema={k: v for k, v in NT_RAW_SCHEMA.items() if k != "fetched_at"},
    ).sort("trade_date")


def parse_sharehub_page(payload: dict) -> tuple[pl.DataFrame, int, int]:
    """One sharehub page -> (rows, totalItems, totalPages)."""
    data = payload["data"]
    content = data.get("content") or []
    rows = pl.DataFrame(
        {
            "trade_date": [dt.date.fromisoformat(str(c["date"])[:10]) for c in content],
            "open": [c.get("open") for c in content],
            "high": [c.get("high") for c in content],
            "low": [c.get("low") for c in content],
            "close": [c.get("close") for c in content],
            "turnover": [c.get("turnover") for c in content],
            "volume": [c.get("volume") for c in content],
            "transactions": [c.get("transactions") for c in content],
            "change": [c.get("change") for c in content],
        },
        schema={k: v for k, v in SH_RAW_SCHEMA.items() if k != "fetched_at"},
    ) if content else pl.DataFrame(schema={k: v for k, v in SH_RAW_SCHEMA.items()
                                           if k != "fetched_at"})
    return rows, int(data.get("totalItems") or 0), int(data.get("totalPages") or 0)


def analysis_content(payload: dict) -> list[dict]:
    """The ``content`` list of a date-wise-analysis payload."""
    data = payload["data"]
    content = data["content"] if isinstance(data, dict) else data
    if not isinstance(content, list):
        raise ValueError(f"bad analysis content: {type(content)}")
    return content


def parse_sharehub_analysis(payload: dict, date_key: str) -> tuple[pl.DataFrame, int]:
    """date-wise-analysis -> (sharehub raw frame for ``date_key``, dropped rows).

    The rows carry no date (it is the request parameter) and are keyed by
    ``symbol``; rows whose symbol is not in :data:`INDICES` are dropped and
    counted.
    """
    known = set(INDEX_NAMES)
    content = analysis_content(payload)
    rows = [c for c in content if c.get("symbol") in known]
    df = pl.DataFrame(
        {
            "trade_date": [dt.date.fromisoformat(date_key)] * len(rows),
            "open": [c.get("open") for c in rows],
            "high": [c.get("high") for c in rows],
            "low": [c.get("low") for c in rows],
            "close": [c.get("close") for c in rows],
            "turnover": [c.get("turnover") for c in rows],
            "volume": [c.get("volume") for c in rows],
            "transactions": [c.get("transactions") for c in rows],
            "change": [c.get("change") for c in rows],
            "index_name": [c["symbol"] for c in rows],
        },
        schema={**{k: v for k, v in SH_RAW_SCHEMA.items() if k != "fetched_at"},
                "index_name": pl.String},
    )
    return df, len(content) - len(rows)


def parse_nepalstock_index(payload: object) -> pl.DataFrame:
    """``/api/nots/nepse-index`` -> (index_name, close, high, low, previous_close).

    nepalstock labels its fields oddly: ``close`` is the **previous** session's
    close and ``currentValue`` is the session's own close, so the close we
    compare against is ``currentValue`` (verified against sharehub).
    """
    if not isinstance(payload, list):
        raise ValueError(f"nepse-index payload is not a list: {type(payload)}")
    out = []
    for row in payload:
        name = NEPALSTOCK_IDS.get(int(row.get("id") or 0))
        if name is None:
            continue
        out.append({"index_name": name,
                    "close": row.get("currentValue") or row.get("close"),
                    "high": row.get("high"), "low": row.get("low"),
                    "previous_close": row.get("close")})
    return pl.DataFrame(out, schema={"index_name": pl.String, "close": pl.Float64,
                                     "high": pl.Float64, "low": pl.Float64,
                                     "previous_close": pl.Float64},
                        orient="row")


# ----------------------------------------------------------------- fetch

def fetch_nepsetrading(index: Index, client: httpx.Client | None = None) -> pl.DataFrame:
    """One call per index; stores the raw frame and returns it."""
    own = client is None
    client = client or _nt_client()
    try:
        payload = _get(client, NT_URL,
                       {"path": f"/historical-chart/daily/unadjusted?code={index.name}"},
                       f"nepsetrading {index.name}").json()
        df = parse_nepsetrading(payload).with_columns(pl.lit(utcnow()).alias("fetched_at"))
        storage._atomic_write(df.select(list(NT_RAW_SCHEMA)), raw_path(NT_SOURCE, index.name))
        return df
    finally:
        if own:
            client.close()


def fetch_sharehub(index: Index, client: httpx.Client | None = None,
                   size: int = PAGE_SIZE) -> pl.DataFrame:
    """All pages of one index's date-wise history (2016-10-06 on)."""
    own = client is None
    client = client or _sh_client()
    try:
        frames: list[pl.DataFrame] = []
        page, total_pages = 1, 1
        while page <= total_pages:
            payload = _get(client, f"{SH_URL}/date-wise-data",
                           {"indexId": index.sharehub_id, "page": page, "size": size},
                           f"sharehub {index.name} p{page}").json()
            rows, _, total_pages = parse_sharehub_page(payload)
            if not rows.is_empty():
                frames.append(rows)
            page += 1
        df = (pl.concat(frames) if frames
              else pl.DataFrame(schema={k: v for k, v in SH_RAW_SCHEMA.items()
                                        if k != "fetched_at"}))
        df = (df.unique(subset=["trade_date"], keep="last").sort("trade_date")
              .with_columns(pl.lit(utcnow()).alias("fetched_at")))
        storage._atomic_write(df.select(list(SH_RAW_SCHEMA)), raw_path(SH_SOURCE, index.name))
        return df
    finally:
        if own:
            client.close()


def fetch_analysis(date_key: str, client: httpx.Client | None = None
                   ) -> tuple[pl.DataFrame, int]:
    """All 17 indices for one day (one call). Returns (rows, dropped symbols)."""
    own = client is None
    client = client or _sh_client()
    try:
        payload = _get(client, f"{SH_URL}/date-wise-analysis", {"date": date_key},
                       f"sharehub analysis {date_key}").json()
        df, dropped = parse_sharehub_analysis(payload, date_key)
        df = df.with_columns(pl.lit(utcnow()).alias("fetched_at"))
        storage._atomic_write(df.select(list(ANALYSIS_RAW_SCHEMA)), analysis_path(date_key))
        return df, dropped
    finally:
        if own:
            client.close()


def fetch_history(indices: list[Index] | None = None) -> dict:
    """Fetch every index's history from both sources (resumable per index)."""
    indices = indices or list(INDICES)
    done = {"nepsetrading": 0, "sharehub": 0, "failed": 0}
    errors: list[str] = []
    for idx in indices:
        if not raw_path(NT_SOURCE, idx.name).exists():
            try:
                fetch_nepsetrading(idx)
                done["nepsetrading"] += 1
                print(f"  nepsetrading {idx.name}: ok", flush=True)
            except Exception as exc:  # noqa: BLE001 - one index must not stop the run
                done["failed"] += 1
                errors.append(f"nepsetrading {idx.name}: {type(exc).__name__}: {exc}")
                print(f"  nepsetrading {idx.name}: FAILED {exc}", flush=True)
        if not raw_path(SH_SOURCE, idx.name).exists():
            try:
                fetch_sharehub(idx)
                done["sharehub"] += 1
                print(f"  sharehub {idx.name}: ok", flush=True)
            except Exception as exc:  # noqa: BLE001
                done["failed"] += 1
                errors.append(f"sharehub {idx.name}: {type(exc).__name__}: {exc}")
                print(f"  sharehub {idx.name}: FAILED {exc}", flush=True)
    print(f"indices fetch: {done}" + (f" errors={errors}" if errors else ""), flush=True)
    return {"stats": done, "errors": errors}


# ------------------------------------------------- our own daily totals

MARKET_SCHEMA: dict[str, pl.DataType] = {
    "trade_date": pl.Date,
    "trades": pl.Int64,
    "quantity": pl.Int64,
    "amount": pl.Float64,
}

OVERRIDE_SCHEMA: dict[str, pl.DataType] = {
    "index_name": pl.String,
    "trade_date": pl.Date,
    "turnover": pl.Float64,
    "volume": pl.Int64,
    "transactions": pl.Int32,
    "_turn": pl.String,
}


def _empty(schema: dict[str, pl.DataType]) -> pl.DataFrame:
    return pl.DataFrame(schema=schema)


def _as_date(values: pl.Series) -> pl.Series:
    """A Series as DATE, from either a Date or a text column.

    The clean day files hold trade_date as text and polars deprecated
    String->Date, so the column's own dtype decides the conversion.
    """
    return values.str.to_date() if values.dtype == pl.String else values.cast(pl.Date)


def floorsheet_day_files(days: list[str] | None = None) -> list[Path]:
    """The clean floorsheet day files to read (all of them, or just ``days``)."""
    if days:
        return [storage.clean_day_path(FLOORSHEET_TABLE, int(d[:4]), d)
                for d in sorted(set(days))]
    return sorted((Path(config.CLEAN_DIR) / FLOORSHEET_TABLE).glob("year=*/*.parquet"))


def _equity_symbols() -> pl.DataFrame:
    """companies rows whose security_class is ``equity`` (symbol, sector_id).

    The sub-indices cover a sector's equity securities only: adding promoter
    shares, debentures or preference shares inflates a sector by 2-5%.
    """
    path = Path(config.CLEAN_DIR) / "companies" / "data.parquet"
    if not path.exists():
        return _empty({"symbol": pl.String, "sector_id": pl.Int64})
    df = pl.read_parquet(path, columns=["symbol", "sector_id", "security_class"])
    return df.filter(pl.col("security_class") == "equity").select("symbol", "sector_id")


def _sub_index_sectors() -> pl.DataFrame:
    """``sectors`` rows with a sub-index, as (sector_id, index_name)."""
    path = Path(config.CLEAN_DIR) / "sectors" / "data.parquet"
    if not path.exists():
        return _empty({"sector_id": pl.Int64, "index_name": pl.String})
    df = pl.read_parquet(path, columns=["sector_id", "sub_index_name"])
    return (df.filter(pl.col("sub_index_name").is_not_null())
            .select("sector_id", pl.col("sub_index_name").alias("index_name")))


def floorsheet_aggregates(days: list[str] | None = None) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Sum our own clean floorsheet, one day file at a time.

    Returns ``(market, sub_index)``:
    - market: one row per day with trades/quantity/amount over every symbol;
    - sub_index: one row per (index, day) with the equity-only sector sums.

    Only 13-14 small rows per day are kept, so the memory cost is one day file.
    """
    symbols = _equity_symbols()
    sectors = _sub_index_sectors()
    market: list[pl.DataFrame] = []
    per_sector: list[pl.DataFrame] = []
    files = floorsheet_day_files(days)
    for i, path in enumerate(files, 1):
        if not path.exists():
            continue
        day = pl.read_parquet(path, columns=["trade_date", "symbol", "quantity", "amount"])
        if day.is_empty():
            continue
        day = day.with_columns(_as_date(day.get_column("trade_date")).alias("trade_date"))
        market.append(day.with_columns(
            pl.len().cast(pl.Int64).alias("trades"),
            pl.col("quantity").sum().cast(pl.Int64).alias("quantity"),
            pl.col("amount").sum().cast(pl.Float64).alias("amount")).unique(
            subset=["trade_date"], keep="first"))
        if symbols.is_empty() or sectors.is_empty():
            continue
        part = (day.join(symbols, on="symbol", how="inner")
                .group_by(["trade_date", "sector_id"]).agg(
                    pl.col("amount").sum().cast(pl.Float64).alias("amount"),
                    pl.col("quantity").sum().alias("quantity"),
                    pl.len().alias("trades")))
        if not part.is_empty():
            per_sector.append(part)
        if i % 250 == 0:
            print(f"  floorsheet: {i}/{len(files)} day file(s)", flush=True)
    mkt = (pl.concat(market, how="diagonal") if market
           else _empty(MARKET_SCHEMA))
    if per_sector:
        sub = (pl.concat(per_sector, how="diagonal")
               .join(sectors, on="sector_id", how="inner")
               .select("index_name", "trade_date",
                       pl.col("amount").alias("turnover"),
                       pl.col("quantity").cast(pl.Int64).alias("volume"),
                       pl.col("trades").cast(pl.Int32).alias("transactions")))
    else:
        sub = _empty({k: v for k, v in OVERRIDE_SCHEMA.items() if k != "_turn"})
    return mkt.sort("trade_date"), sub.sort(["index_name", "trade_date"])


def reported_totals(days: list[str] | None = None,
                    market: pl.DataFrame | None = None) -> pl.DataFrame:
    """NEPSE's turnover/volume/transactions from ``floorsheet_daily_totals``.

    A reported total is only used when at least :data:`MIN_AGREEING` sources
    agree on it (trades and quantity exactly, amount within 0.01) — the same
    rule the daily acceptance check uses. Our own floorsheet day counts as a
    witness only; the value always comes from a reported source, the most
    authoritative one first (nepalstock > sharehub > nepsetrading).

    Returns (index_name, trade_date, turnover, volume, transactions, _turn,
    agreed_by) where ``agreed_by`` lists the sources that agreed (for the log).
    """
    from nepse.sources import daily_totals as dtot

    wanted = [dt.date.fromisoformat(d) for d in days] if days else None
    frames: list[pl.DataFrame] = []
    for rank, source in enumerate(TOTALS_SOURCES):
        df = dtot.read_existing(source)
        if df.is_empty():
            continue
        if wanted:
            df = df.filter(pl.col("trade_date").is_in(wanted))
        frames.append(df.select(
            pl.col("trade_date"), pl.col("trades").cast(pl.Int64),
            pl.col("quantity").cast(pl.Int64),
            pl.col("amount").cast(pl.Float64).alias("amount"),
        ).with_columns(pl.lit(source).alias("src"), pl.lit(rank).alias("rank")))
    if market is None:
        market, _ = floorsheet_aggregates(days)
    if not market.is_empty():
        # The witness: never the value, but its agreement is what makes a
        # single-source day usable.
        frames.append(market.with_columns(pl.lit(WITNESS).alias("src"),
                                          pl.lit(len(TOTALS_SOURCES)).alias("rank")))
    if not frames:
        return _empty({**OVERRIDE_SCHEMA, "agreed_by": pl.String, "agreed_source": pl.String})
    all_rows = pl.concat(frames, how="diagonal")
    others = all_rows.select(
        pl.col("trade_date"), pl.col("trades").alias("trades_b"),
        pl.col("quantity").alias("quantity_b"), pl.col("amount").alias("amount_b"),
        pl.col("src").alias("src_b"))
    # Agreement is numeric (trades and quantity exact, amount within a paisa), so
    # a 0.005 difference between two Decimal sources still counts as agreement.
    pairs = (all_rows.join(others, on="trade_date")
             .filter((pl.col("trades") == pl.col("trades_b"))
                     & (pl.col("quantity") == pl.col("quantity_b"))
                     & ((pl.col("amount") - pl.col("amount_b")).abs() <= AMOUNT_TOL)
                     & (pl.col("src") != pl.col("src_b"))))
    groups = (pairs.group_by(["trade_date", "src", "rank"])
              .agg(pl.col("src_b").unique().sort().alias("others")))
    # Only reported sources may supply the value; the winner of the first group
    # (most authoritative) is used, and only if enough sources agreed.
    winners = (groups.with_columns((pl.col("others").list.len() + 1).alias("n"))
               .filter(pl.col("n") >= MIN_AGREEING)
               .sort(["trade_date", "rank"]).group_by("trade_date").first()
               .with_columns(pl.concat_list([pl.col("src"), pl.col("others")])
                             .alias("agreed_by")))
    if winners.is_empty():
        return _empty({**OVERRIDE_SCHEMA, "agreed_by": pl.String, "agreed_source": pl.String})
    vals = (all_rows.filter(pl.col("src").is_in(list(TOTALS_SOURCES)))
            .join(winners.select("trade_date", "src"), on=["trade_date", "src"], how="inner"))
    out = (vals.join(winners.select("trade_date", "agreed_by"), on="trade_date", how="left")
           .select(pl.col("trade_date"),
                   pl.col("amount").alias("turnover"),
                   pl.col("quantity").cast(pl.Int64).alias("volume"),
                   pl.col("trades").cast(pl.Int32).alias("transactions"),
                   pl.col("agreed_by").list.join(",").alias("agreed_by"),
                   pl.lit("NEPSE").alias("index_name"),
                   # The value came from a reported total, not from sharehub's
                   # index row: the source string says so.
                   pl.lit(TOTALS_LABEL).alias("_turn"),
                   pl.col("src").alias("agreed_source"))
           .select(list(OVERRIDE_SCHEMA) + ["agreed_by", "agreed_source"]))
    return out


def turnover_overrides(days: list[str] | None = None,
                       names: list[str] | None = None) -> pl.DataFrame:
    """The corrected turnover/volume/transactions rows: NEPSE + the sub-indices.

    The sub-index sums are only used on days our own floorsheet is **verified**:
    the market sum of that day must agree with a reported total (the same check
    the daily job accepts a day on). Before 2022 our floorsheet still carries the
    known chukul/viking gaps (0.1-7% per day), and a sector's share of that gap
    can be large, so those days keep sharehub's sub-index values.
    """
    market, sub = floorsheet_aggregates(days)
    nepse = reported_totals(days, market=market)
    if not sub.is_empty() and not nepse.is_empty():
        sub = sub.filter(pl.col("trade_date").is_in(nepse["trade_date"].to_list()))
    frames = [sub.with_columns(pl.lit(OWN_LABEL).alias("_turn"))]
    if not nepse.is_empty():
        frames.append(nepse.select(list(OVERRIDE_SCHEMA) + ["agreed_by", "agreed_source"]))
    frames = [f for f in frames if not f.is_empty()]
    out = (pl.concat(frames, how="diagonal") if frames
           else _empty(OVERRIDE_SCHEMA))
    out = out.unique(subset=["index_name", "trade_date"], keep="last")
    return out.filter(pl.col("index_name").is_in(names)) if names else out


# ----------------------------------------------------------------- merge

def _ohlc_source() -> pl.Expr:
    """The ``ohlc=<source>`` part of the ``source`` string."""
    return (pl.when(pl.col("_ohlc") == NT_SOURCE).then(pl.lit(f"ohlc={NT_SOURCE}"))
            .when(pl.col("_ohlc") == SH_SOURCE).then(pl.lit(f"ohlc={SH_SOURCE}"))
            .otherwise(pl.lit("unknown")))


def _turnover_source() -> pl.Expr:
    """The ``turnover=<source>`` part of the ``source`` string."""
    labels = (SH_SOURCE, TOTALS_LABEL, OWN_LABEL)
    return pl.concat_str([pl.when(pl.col("_turn") == label)
                          .then(pl.lit(f",turnover={label}"))
                          .otherwise(pl.lit("")) for label in labels])


def _flagged(flag: str, part: str, source: str) -> pl.Expr:
    """``,<part>=<source>`` when ``flag`` says that source filled the field."""
    return (pl.when(pl.col(flag) == source).then(pl.lit(f",{part}={source}"))
            .otherwise(pl.lit("")))


def merge_sources(nt: pl.DataFrame, sh: pl.DataFrame,
                  ingested_at: dt.datetime | None = None,
                  overrides: pl.DataFrame | None = None) -> pl.DataFrame:
    """Join the two raw frames on (index_name, trade_date) into clean rows.

    Precedence: OHLC from nepsetrading (falling back to sharehub when nepsetrading
    has no row for that day), prev_close from nepsetrading. turnover/volume/
    transactions from ``overrides`` (our own correct totals) when it has the day,
    otherwise from sharehub's index series; nepsetrading's ``v`` is never used
    (it is not the official turnover). 2016-10-06 is sharehub's first day.
    """
    now = ingested_at or utcnow()
    idx = pl.DataFrame({"index_name": [i.name for i in INDICES],
                        "index_id": [i.index_id for i in INDICES],
                        "is_sub_index": [i.is_sub_index for i in INDICES]})
    shx = (sh.with_columns(pl.when(pl.col("turnover").is_not_null())
                           .then(pl.lit(SH_SOURCE)).otherwise(pl.lit(None, dtype=pl.String))
                           .alias("_turn"))
           .rename({"open": "_o_sh", "high": "_h_sh", "low": "_l_sh", "close": "_c_sh"}))
    ntx = (nt.with_columns(pl.lit(NT_SOURCE).alias("_ohlc"), pl.lit(NT_SOURCE).alias("_pc"))
           .rename({"open": "_o_nt", "high": "_h_nt", "low": "_l_nt", "close": "_c_nt",
                    "prev_close": "_pc_nt"}))
    # Composite key: both frames hold every index, so joining on the date alone
    # would cross-join them.
    df = ntx.join(shx, on=["index_name", "trade_date"], how="full", coalesce=True)
    df = df.join(idx, on="index_name", how="left")
    if overrides is not None and not overrides.is_empty():
        df = df.join(overrides.select(list(OVERRIDE_SCHEMA)), on=["index_name", "trade_date"],
                     how="left", suffix="_ov")
        # The override first: it is the corrected value; sharehub's index row is
        # only the fallback for days our own totals do not cover.
        df = df.with_columns(
            pl.coalesce([pl.col("turnover_ov"), pl.col("turnover")]).alias("turnover"),
            pl.coalesce([pl.col("volume_ov"), pl.col("volume")]).alias("volume"),
            pl.coalesce([pl.col("transactions_ov"), pl.col("transactions")])
            .alias("transactions"),
            pl.coalesce([pl.col("_turn_ov"), pl.col("_turn")]).alias("_turn"),
        ).drop("turnover_ov", "volume_ov", "transactions_ov", "_turn_ov")
    df = df.with_columns(
        pl.coalesce([pl.col("_o_nt"), pl.col("_o_sh")]).alias("open"),
        pl.coalesce([pl.col("_h_nt"), pl.col("_h_sh")]).alias("high"),
        pl.coalesce([pl.col("_l_nt"), pl.col("_l_sh")]).alias("low"),
        pl.coalesce([pl.col("_c_nt"), pl.col("_c_sh")]).alias("close"),
        pl.col("_pc_nt").alias("prev_close"),
        pl.lit(now).alias("ingested_at"),
    )
    # A second pass: an index day without nepsetrading OHLC but with sharehub OHLC
    # is sharehub's, and the source string can only be built once _ohlc is final.
    df = df.with_columns(
        pl.when(pl.col("_o_nt").is_null() & pl.col("_o_sh").is_not_null())
        .then(pl.lit(SH_SOURCE)).otherwise(pl.col("_ohlc")).alias("_ohlc"),
    ).with_columns(
        # Per-field provenance: ohlc first, then turnover, then prev_close.
        (_ohlc_source() + _turnover_source()
         + _flagged("_pc", "prev_close", NT_SOURCE)).alias("source"),
    )
    out = df.select(list(CLEAN_SCHEMA))
    return out.with_columns(
        pl.col("volume").cast(pl.Int64), pl.col("transactions").cast(pl.Int32),
        pl.col("index_id").cast(pl.Int32), pl.col("is_sub_index").fill_null(False),
    ).sort(["index_name", "trade_date"])


def validate(df: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split into (ok, rejects with a ``reason``): close > 0 and the OHLC bounds."""
    if df.is_empty():
        return df.clear(), pl.DataFrame(schema={**{c: df.schema[c] for c in df.columns},
                                                "reason": pl.String})
    reason = (
        pl.when(pl.col("index_name").is_null())
        .then(pl.lit("null index_name"))
        .when(~pl.col("index_name").is_in(list(INDEX_NAMES)))
        .then(pl.lit("unknown index_name"))
        .when(pl.col("trade_date").is_null())
        .then(pl.lit("null trade_date"))
        .when(pl.col("close").is_null() | (pl.col("close") <= 0))
        .then(pl.lit("bad close"))
        .when(pl.col("high") < pl.max_horizontal("open", "close"))
        .then(pl.lit("high below open/close"))
        .when(pl.col("low") > pl.min_horizontal("open", "close"))
        .then(pl.lit("low above open/close"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("reason")
    )
    with_reason = df.with_columns(reason)
    return (with_reason.filter(pl.col("reason").is_null()).drop("reason"),
            with_reason.filter(pl.col("reason").is_not_null()))


# ------------------------------------------------------------------ store

def read_raw(source: str, names: list[str] | None = None) -> pl.DataFrame:
    """Concatenate the raw frames of one source for the given index names."""
    names = names or list(INDEX_NAMES)
    schema = NT_RAW_SCHEMA if source == NT_SOURCE else SH_RAW_SCHEMA
    frames = []
    for name in names:
        path = raw_path(source, name)
        if path.exists():
            frames.append(pl.read_parquet(path).with_columns(pl.lit(name).alias("index_name")))
    if not frames:
        return pl.DataFrame(schema={**schema, "index_name": pl.String})
    return pl.concat(frames, how="diagonal")


def read_raw_analysis(date_keys: list[str]) -> pl.DataFrame:
    """Concatenate the stored daily-analysis frames (sharehub-shaped)."""
    frames = []
    for key in date_keys:
        path = analysis_path(key)
        if path.exists():
            frames.append(pl.read_parquet(path))
    if not frames:
        return pl.DataFrame(schema=ANALYSIS_RAW_SCHEMA)
    return pl.concat(frames, how="diagonal")


def by_year(df: pl.DataFrame) -> list[tuple[int, pl.DataFrame]]:
    """``[(year, rows)]``; rows keep their columns (no helper column added)."""
    if df.is_empty():
        return []
    years = df.get_column("trade_date").dt.year()
    return [(int(y), df.filter(pl.col("trade_date").dt.year() == y))
            for y in sorted(set(years.to_list()))]


def upsert(df: pl.DataFrame) -> dict[int, int]:
    """Replace the (index_name, trade_date) rows of ``df`` in the year files."""
    written: dict[int, int] = {}
    for year, part in by_year(df):
        path = year_path(year)
        cur = pl.read_parquet(path) if path.exists() else pl.DataFrame(schema=CLEAN_SCHEMA)
        merged = (pl.concat([cur, part.select(list(CLEAN_SCHEMA))], how="diagonal")
                  .unique(subset=PK, keep="last").sort(PK))
        storage._atomic_write(merged, path)
        written[year] = part.height
    return written


def build(names: list[str] | None = None, dates: list[str] | None = None,
          own_totals: bool = True) -> dict:
    """Raw -> clean for the whole history (or the given index names / dates).

    With ``own_totals`` (the default) the turnover/volume/transactions come from
    our own data (see :func:`turnover_overrides`) instead of sharehub's index
    series, which serves intraday snapshots on some days.
    """
    nt = read_raw(NT_SOURCE, names)
    sh = read_raw(SH_SOURCE, names)
    if dates:
        days = [dt.date.fromisoformat(d) for d in dates]
        nt = nt.filter(pl.col("trade_date").is_in(days))
        sh = sh.filter(pl.col("trade_date").is_in(days))
    if dates:  # the daily analysis is a sharehub-shaped extra source
        sh = pl.concat([sh, read_raw_analysis(dates)], how="diagonal")
    overrides = turnover_overrides(dates, names) if own_totals else None
    merged = merge_sources(nt, sh, overrides=overrides)
    ok, bad = validate(merged)
    for year, part in by_year(bad):
        storage.write_rejects(part, TABLE, str(year))
    written = upsert(ok)
    per_index = {r["index_name"]: r["len"] for r in
                 ok.group_by("index_name").len().sort("index_name").to_dicts()}
    per_source = {r["source"]: r["len"] for r in
                  ok.group_by("source").len().sort("len", descending=True).to_dicts()}
    print(f"indices build: {ok.height} ok row(s) {written}, {bad.height} rejected "
          f"per_index={per_index}", flush=True)
    print(f"  source mix: {per_source}", flush=True)
    return {"rows": ok.height, "rejected": bad.height, "per_index": per_index,
            "per_source": per_source, "written": written}


# ------------------------------------------------------------- daily top-up

def topup(days: list[str], allow_fallback: bool = True,
          own_totals: bool = True) -> dict:
    """Fetch and store the indices for the given days (the daily path).

    sharehub's ``date-wise-analysis`` covers all 17 indices in one call per day;
    when it fails, nepsetrading's history calls are the fallback. The day's
    turnover/volume/transactions are then replaced by our own correct values
    (NEPSE from ``floorsheet_daily_totals``, the sub-indices from the clean
    floorsheet day that was just accepted).
    """
    out: dict[str, object] = {"days": 0, "failed": 0, "fallback": 0, "rows": 0,
                              "errors": []}
    errors: list[str] = out["errors"]  # type: ignore[assignment]
    sh_frames: list[pl.DataFrame] = []
    nt_frames: list[pl.DataFrame] = []
    client = _sh_client()
    try:
        for day in days:
            try:
                df, dropped = fetch_analysis(day, client)
                if dropped:
                    errors.append(f"{day}: dropped {dropped} unknown symbol(s)")
                if df.is_empty():
                    raise ValueError("empty analysis payload")
                sh_frames.append(df)
                out["days"] = int(out["days"]) + 1  # type: ignore[arg-type]
            except Exception as exc:  # noqa: BLE001 - try the fallback
                errors.append(f"{day} sharehub: {type(exc).__name__}: {exc}")
                if not allow_fallback:
                    out["failed"] = int(out["failed"]) + 1  # type: ignore[arg-type]
                    continue
                df = _nepsetrading_day(dt.date.fromisoformat(day))
                if df is None:
                    out["failed"] = int(out["failed"]) + 1  # type: ignore[arg-type]
                    errors.append(f"{day} nepsetrading: no data")
                    continue
                out["fallback"] = int(out["fallback"]) + 1  # type: ignore[arg-type]
                nt_frames.append(df)
    finally:
        client.close()
    if sh_frames or nt_frames:
        sh = pl.concat(sh_frames, how="diagonal") if sh_frames else _empty_sh()
        nt = pl.concat(nt_frames, how="diagonal") if nt_frames else _stored_prev_close(days)
        # Sharehub's OHLC is the fresh, final one for a day that just closed, so it
        # wins; nepsetrading's stored prev_close is kept (the previous session's
        # close never changes).
        overrides = turnover_overrides(days) if own_totals else None
        out["own_totals_rows"] = 0 if overrides is None else overrides.height
        ok, bad = validate(merge_sources(nt, sh, overrides=overrides))
        for year, part in by_year(bad):
            storage.write_rejects(part, TABLE, str(year))
        out["rows"] = ok.height
        out["rejected"] = bad.height
        out["written"] = upsert(ok)
    return out


def _empty_sh() -> pl.DataFrame:
    return pl.DataFrame(schema={**SH_RAW_SCHEMA, "index_name": pl.String})


def _stored_prev_close(days: list[str]) -> pl.DataFrame:
    """The stored nepsetrading ``prev_close`` for these days, as an nt-shaped frame
    with null OHLC (sharehub's fresh OHLC wins)."""
    wanted = [dt.date.fromisoformat(d) for d in days]
    return (read_raw(NT_SOURCE).filter(pl.col("trade_date").is_in(wanted))
            .select("index_name", "trade_date", "prev_close")
            .with_columns(pl.lit(None, dtype=pl.Float64).alias("open"),
                          pl.lit(None, dtype=pl.Float64).alias("high"),
                          pl.lit(None, dtype=pl.Float64).alias("low"),
                          pl.lit(None, dtype=pl.Float64).alias("close"),
                          pl.lit(None, dtype=pl.Float64).alias("nt_turnover"),
                          pl.lit(None, dtype=pl.Datetime(time_unit="us", time_zone="UTC"))
                          .alias("fetched_at")))


def _nepsetrading_day(day: dt.date) -> pl.DataFrame | None:
    """The fallback: one history call per index, keeping only ``day``.

    Returns a nepsetrading-shaped frame (OHLC and prev_close, no turnover:
    nepsetrading's ``v`` is not the official turnover), so the top-up records
    where each field came from like every other path.
    """
    frames = []
    client = _nt_client()
    try:
        for idx in INDICES:
            try:
                df = fetch_nepsetrading(idx, client)
            except Exception:  # noqa: BLE001 - the fallback is best-effort
                continue
            hit = df.filter(pl.col("trade_date") == day)
            if not hit.is_empty():
                frames.append(hit.with_columns(pl.lit(idx.name).alias("index_name")))
    finally:
        client.close()
    if not frames:
        return None
    return pl.concat(frames, how="diagonal")


# -------------------------------------------------------------- verification

def read_clean(names: list[str] | None = None) -> pl.DataFrame:
    pattern = str(Path(config.CLEAN_DIR) / TABLE / "year=*" / "data.parquet")
    try:
        df = pl.read_parquet(pattern)
    except (FileNotFoundError, pl.exceptions.ComputeError):
        return pl.DataFrame(schema=CLEAN_SCHEMA)
    return df.filter(pl.col("index_name").is_in(names)) if names else df


def verify(names: list[str] | None = None) -> dict:
    """Check the built table: counts, closes vs nepalstock, days vs the floorsheet
    calendar and NEPSE turnover vs ``floorsheet_daily_totals``. Read-only."""
    from nepse import calendar
    from nepse.sources import daily_totals as dtot
    from nepse.sources.holidays import NepalstockClient

    df = read_clean(names)
    rep: dict[str, object] = {"rows": df.height}
    if df.is_empty():
        return rep
    counts = {}
    for name in df.get_column("index_name").unique().sort().to_list():
        part = df.filter(pl.col("index_name") == name)
        counts[name] = {"rows": part.height,
                        "first": str(part["trade_date"].min()),
                        "last": str(part["trade_date"].max())}
    rep["per_index"] = counts

    # 1. last 5 NEPSE closes vs the survey sample and nepalstock's live index.
    nepse = df.filter(pl.col("index_name") == "NEPSE").sort("trade_date")
    last5 = nepse.tail(5).select("trade_date", "close", "turnover")
    rep["nepse_last5"] = [str(r["trade_date"]) for r in last5.to_dicts()]
    rep["nepse_last5_closes"] = [r["close"] for r in last5.to_dicts()]
    try:
        client = NepalstockClient()
        try:
            live = parse_nepalstock_index(client.get_json("/api/nots/nepse-index"))
        finally:
            client.close()
        last_day = nepse["trade_date"].max()
        mine = df.filter(pl.col("trade_date") == last_day)
        for row in live.to_dicts():
            got = mine.filter(pl.col("index_name") == row["index_name"])
            rep.setdefault("nepalstock", []).append(  # type: ignore[union-attr]
                {"index_name": row["index_name"], "live_close": row["close"],
                 "stored_close": None if got.is_empty() else got["close"][0],
                 "match": (not got.is_empty()
                           and abs(float(row["close"]) - float(got["close"][0])) < 0.01)})
    except Exception as exc:  # noqa: BLE001 - a probe failure is reported, not raised
        rep["nepalstock_error"] = f"{type(exc).__name__}: {exc}"

    # 2. index trading days (2025+) vs our floorsheet trading days.
    try:
        start = config.CALENDAR_VALID_FROM
        idx_days = set(nepse.filter(pl.col("trade_date") >= start)["trade_date"].to_list())
        fs_days = {d for d in calendar.trading_days("floorsheet") if d >= start}
        missing, unexpected = calendar.missing_days(start, nepse["trade_date"].max())
        rep["days"] = {
            "index_days": len(idx_days),
            "floorsheet_days": len(fs_days),
            "in_floorsheet_not_index": sorted(str(d) for d in fs_days - idx_days),
            "in_index_not_floorsheet": sorted(str(d) for d in idx_days - fs_days),
            "calendar_missing": [str(d) for d in missing],
            "calendar_unexpected": [str(d) for d in unexpected],
        }
    except Exception as exc:  # noqa: BLE001
        rep["days_error"] = f"{type(exc).__name__}: {exc}"

    # 3. NEPSE turnover (sharehub) vs floorsheet_daily_totals amount, plus the
    #    volume/transactions of the same series against the same day's totals.
    try:
        sh = dtot.read_existing("sharehub")
        if not sh.is_empty():
            j = (nepse.select("trade_date", "turnover", "volume", "transactions")
                 .join(sh.filter(pl.col("trade_date") >= config.CALENDAR_VALID_FROM)
                       .select(pl.col("trade_date"), "trades", "quantity",
                               pl.col("amount").cast(pl.Float64).alias("t_amount")),
                       on="trade_date", how="inner")
                 .filter(pl.col("trades") > 0))
            both = j.filter(pl.col("turnover").is_not_null())
            missing = j.filter(pl.col("turnover").is_null())
            d = (both["turnover"] - both["t_amount"]).abs()
            rep["turnover_check"] = {
                "days": both.height,
                "match": int((d <= 0.01).sum()),
                "match_rate": round(float((d <= 0.01).mean()), 4) if both.height else None,
                "match_within_1_npr": int((d <= 1.0).sum()),
                "max_diff": float(d.max()) if both.height else None,
                "worst": sorted(((float(x), str(td)) for x, td in
                                 zip(d, both["trade_date"], strict=True)), reverse=True)[:3],
                "null_turnover_days": [str(td) for td in missing["trade_date"].to_list()],
                "volume_eq_quantity": int((both["volume"] == both["quantity"]).sum()),
                "transactions_eq_trades": int((both["transactions"] == both["trades"]).sum()),
            }
    except Exception as exc:  # noqa: BLE001
        rep["turnover_error"] = f"{type(exc).__name__}: {exc}"

    # 4. the corrected sub-index rows against sharehub's (uncorrected) index
    #    values: they should be identical except on the days we fixed.
    try:
        own = df.filter(pl.col("source").str.contains(OWN_LABEL))
        if own.is_empty():
            rep["subindex_check"] = {"own_rows": 0}
        else:
            sh_raw = read_raw(SH_SOURCE).select("index_name", "trade_date", "turnover")
            k = own.select("index_name", "trade_date", "turnover").join(
                sh_raw, on=["index_name", "trade_date"], how="inner", suffix="_sh")
            dd = (k["turnover"] - k["turnover_sh"]).abs()
            rep["subindex_check"] = {
                "own_rows": own.height,
                "days": own["trade_date"].n_unique(),
                "first": str(own["trade_date"].min()), "last": str(own["trade_date"].max()),
                "compared_with_sharehub": k.height,
                "identical": int((dd <= 0.01).sum()),
                "identical_rate": round(float((dd <= 0.01).mean()), 4) if k.height else None,
                "corrected_rows": int((dd > 0.01).sum()),
                "max_diff": float(dd.max()) if k.height else None,
            }
    except Exception as exc:  # noqa: BLE001
        rep["subindex_error"] = f"{type(exc).__name__}: {exc}"
    return rep


def verify_turnover_official() -> dict:
    """NEPSE turnover vs nepalstock's official market-summary-history (last year).

    Independent of sharehub's own floorsheet totals, so it shows which of the two
    is wrong on the days they disagree.
    """
    from nepse.sources.holidays import NepalstockClient

    client = NepalstockClient()
    try:
        payload = client.get_json("/api/nots/market-summary-history")
    finally:
        client.close()
    if not isinstance(payload, list):
        raise ValueError(f"market-summary-history is not a list: {type(payload)}")
    official = pl.DataFrame({"trade_date": [dt.date.fromisoformat(str(r["businessDate"])[:10])
                                            for r in payload],
                             "official": [float(r["totalTurnover"]) for r in payload]})
    nepse = read_clean(["NEPSE"])
    j = nepse.select("trade_date", "turnover").join(official, on="trade_date", how="inner")
    j = j.filter(pl.col("turnover").is_not_null())
    d = (j["turnover"] - j["official"]).abs()
    return {"days": j.height, "match": int((d <= 0.01).sum()),
            "match_rate": round(float((d <= 0.01).mean()), 4) if j.height else None,
            "max_diff": float(d.max()) if j.height else None}


# ------------------------------------------------------------------- cli

def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="nepse.sources.indices")
    p.add_argument("--fetch", action="store_true", help="Fetch the raw history (both sources)")
    p.add_argument("--build", action="store_true", help="Build the clean table from raw")
    p.add_argument("--topup", nargs="*", default=None, metavar="YYYY-MM-DD",
                   help="Fetch + store these days (daily path); no args = all days in raw")
    p.add_argument("--verify", action="store_true", help="Run the verification checks")
    p.add_argument("--indices", nargs="*", default=None, metavar="NAME",
                   help="Limit --build/--verify to these index names")
    p.add_argument("--dates", nargs="*", default=None, metavar="YYYY-MM-DD",
                   help="Limit --build to these days (also reads the analysis raw)")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    did = False
    if args.fetch:
        did = True
        fetch_history()
    if args.topup is not None:
        did = True
        days = args.topup or sorted(
            p.stem for p in analysis_path("x").parent.glob("*.parquet"))
        print(f"indices topup {len(days)} day(s)", flush=True)
        print(topup(days), flush=True)
    if args.build:
        did = True
        build(args.indices, args.dates)
    if args.verify:
        did = True
        import json

        print(json.dumps(verify(args.indices), indent=2, default=str))
    if not did:
        _parse_args(["--help"])


if __name__ == "__main__":
    main()