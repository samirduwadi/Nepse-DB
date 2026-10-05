"""Clean OHLCV build (STEP5C).

1. Floorsheet-derived OHLCV per symbol x day (ground truth for volume/
   turnover/trades; OHLC from qty >= 10 lots only), streamed one day file at
   a time (peak ~one day in memory) into
   ``data/clean/ohlcv_floorsheet/year=YYYY/data.parquet``.
2. Priority merge of sharehub / floorsheet-derived / nepsetrading-unadjusted /
   github into ``ohlcv_daily`` (unadjusted), with disagreement logging,
   range validation flags, and computed prev_close.
3. nepsetrading adjusted series normalized to ``ohlcv_adjusted_ref``.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import polars as pl

from nepse import config, schema, storage, symbols

FLOORSHEET_TABLE = "ohlcv_floorsheet"
DAILY_TABLE = "ohlcv_daily"
DISAG_TABLE = "ohlcv_disagreements"
ADJ_TABLE = "ohlcv_adjusted_ref"

OHLCV_SCHEMA = {
    "symbol": pl.String,
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "prev_close": pl.Float64,
    "volume": pl.Int64,
    "turnover": pl.Float64,
    "trades": pl.Int32,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
    "open_fixed": pl.Float64,
    "open_fixed_source": pl.String,  # raw | floorsheet | clamped
    "ohlc_valid": pl.Boolean,
}

DISAG_SCHEMA = {
    "symbol": pl.String,
    "trade_date": pl.Date,
    "field": pl.String,
    "values": pl.String,  # JSON {source: value}
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

ADJ_SCHEMA = {
    "symbol": pl.String,
    "trade_date": pl.Date,
    "adj_open": pl.Float64,
    "adj_high": pl.Float64,
    "adj_low": pl.Float64,
    "adj_close": pl.Float64,
    "adj_volume": pl.Float64,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

# Winner order per field group.
OHLC_PRIORITY = ("sharehub", "floorsheet", "nepsetrading", "github")
VOL_PRIORITY = ("floorsheet", "sharehub", "github")

DISAG_PCT = 0.005


def empty_ohlcv() -> pl.DataFrame:
    return pl.DataFrame(schema=OHLCV_SCHEMA)


def floorsheet_day_to_ohlcv(day: pl.DataFrame, ingested_at: dt.datetime) -> pl.DataFrame:
    """One clean floorsheet day -> per-symbol OHLCV rows (may be empty)."""
    if day.is_empty():
        return pl.DataFrame(schema={k: v for k, v in OHLCV_SCHEMA.items()
                                    if k not in ("prev_close", "source", "ingested_at")})
    t = day.select(
        pl.col("symbol"), pl.col("trade_date"),
        pl.col("trade_time"), pl.col("contract_id"),
        pl.col("quantity").cast(pl.Float64).alias("qty"),
        pl.col("rate").cast(pl.Float64).alias("rate"),
        pl.col("amount").cast(pl.Float64).alias("amount"),
    )
    lots = t.filter(pl.col("qty") >= 10).sort(
        (pl.col("trade_time").is_null()), "trade_time", "contract_id")
    ohlc = (
        lots.group_by(["symbol", "trade_date"]).agg(
            pl.col("rate").first().alias("open"),
            pl.col("rate").max().alias("high"),
            pl.col("rate").min().alias("low"),
            pl.col("rate").last().alias("close"),
        )
        if not lots.is_empty() else
        pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                             "open": pl.Float64, "high": pl.Float64,
                             "low": pl.Float64, "close": pl.Float64})
    )
    vol = t.group_by(["symbol", "trade_date"]).agg(
        pl.col("qty").sum().alias("volume"),
        pl.col("amount").sum().alias("turnover"),
        pl.col("qty").len().alias("trades"),
    )
    out = vol.join(ohlc, on=["symbol", "trade_date"], how="left")
    return out.with_columns(
        pl.col("volume").cast(pl.Int64),
        pl.col("turnover").cast(pl.Float64),
        pl.col("trades").cast(pl.Int32),
        pl.lit(ingested_at).alias("ingested_at"),
    )


def build_floorsheet_year(year: int, ingested_at: dt.datetime) -> dict:
    """Derive one year's OHLCV from its clean day files, one file at a time."""
    frames: list[pl.DataFrame] = []
    n_days = 0
    for path in sorted((config.CLEAN_DIR / "floorsheet").glob(f"year={year}/*.parquet")):
        day = pl.read_parquet(path)
        got = floorsheet_day_to_ohlcv(day, ingested_at)
        if not got.is_empty():
            frames.append(got)
        n_days += 1
    out = (pl.concat(frames, how="diagonal").sort(["symbol", "trade_date"])
           if frames else pl.DataFrame(schema={
               "symbol": pl.String, "trade_date": pl.Date, "open": pl.Float64,
               "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
               "volume": pl.Int64, "turnover": pl.Float64, "trades": pl.Int32,
               "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC")}))
    dest = config.CLEAN_DIR / FLOORSHEET_TABLE / f"year={year}" / "data.parquet"
    storage._atomic_write(out, dest)
    return {"year": year, "days": n_days, "rows": out.height}


def update_floorsheet_days(days: list[dt.date], ingested_at: dt.datetime) -> dict:
    """Incremental ``build_floorsheet_year``: replace only ``days`` in the year files.

    Rows of other days are kept untouched, so it also works when only a few
    day files are on disk (the GitHub runner restores just the current month).
    The result equals a full rebuild for the replaced days; ``ingested_at`` of
    the kept rows is unchanged.
    """
    by_year: dict[int, list[dt.date]] = {}
    for d in sorted(set(days)):
        by_year.setdefault(d.year, []).append(d)
    stats = {"days": 0, "rows": 0}
    for year, ydays in by_year.items():
        dest = config.CLEAN_DIR / FLOORSHEET_TABLE / f"year={year}" / "data.parquet"
        old = pl.read_parquet(dest) if dest.exists() else None
        parts: list[pl.DataFrame] = []
        for d in ydays:
            path = storage.clean_day_path("floorsheet", year, d.isoformat())
            if not path.exists():
                continue
            got = floorsheet_day_to_ohlcv(pl.read_parquet(path), ingested_at)
            stats["days"] += 1
            if not got.is_empty():
                parts.append(got)
                stats["rows"] += got.height
        if old is not None:
            parts = [old.filter(~pl.col("trade_date").is_in(ydays))] + [
                f.select(old.columns).cast(old.schema) for f in parts]  # type: ignore[arg-type]
        if not parts:
            continue
        out = pl.concat(parts, how="diagonal").sort(["symbol", "trade_date"])
        storage._atomic_write(out, dest)
    return stats


def read_floorsheet_derived(years: list[int] | None = None) -> pl.DataFrame:
    base = config.CLEAN_DIR / FLOORSHEET_TABLE
    if years is None:
        files = sorted(base.glob("year=*/data.parquet"))
    else:
        files = [base / f"year={y}" / "data.parquet" for y in years
                 if (base / f"year={y}" / "data.parquet").exists()]
    if not files:
        return pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                    "open": pl.Float64, "high": pl.Float64,
                                    "low": pl.Float64, "close": pl.Float64,
                                    "volume": pl.Int64, "turnover": pl.Float64,
                                    "trades": pl.Int32})
    return pl.read_parquet(files)


# ------------------------------------------------------------- raw sources

def _raw_dir(name: str) -> Path:
    return Path(config.RAW_DIR) / name


def raw_symbols(source: str) -> list[str]:
    """Symbols with a raw price file for a source."""
    mapping = {"sharehub": _raw_dir("sharehub") / "prices",
               "github": _raw_dir("github_prices") / "prices",
               "nepsetrading": _raw_dir("nepsetrading") / "prices_unadjusted"}
    d = mapping[source]
    if not d.exists():
        return []
    return sorted(p.stem for p in d.glob("*.parquet"))


def read_source_symbol(source: str, symbol: str) -> pl.DataFrame:
    """One symbol's raw price history normalized to common columns (may be empty)."""
    cols = ["symbol", "trade_date", "open", "high", "low", "close",
            "volume", "turnover", "trades"]
    empty = pl.DataFrame(schema={c: (pl.Date if c == "trade_date" else pl.Float64)
                                 for c in cols if c not in ("symbol",)})
    empty = empty.with_columns(pl.lit(symbol).cast(pl.String).alias("symbol")).select(cols)
    try:
        if source == "sharehub":
            df = pl.read_parquet(_raw_dir("sharehub") / "prices" / f"{symbol}.parquet")
            if df.is_empty():
                return empty
            out = df.select(
                pl.col("symbol").cast(pl.String).str.to_uppercase().alias("symbol"),
                pl.col("date").alias("trade_date"),
                pl.col("open").cast(pl.Float64), pl.col("high").cast(pl.Float64),
                pl.col("low").cast(pl.Float64), pl.col("close").cast(pl.Float64),
                pl.col("volume").cast(pl.Float64), pl.col("turnover").cast(pl.Float64),
                pl.col("transactions").cast(pl.Float64).alias("trades"),
            )
        elif source == "github":
            df = pl.read_parquet(_raw_dir("github_prices") / "prices" / f"{symbol}.parquet")
            if df.is_empty():
                return empty
            out = df.select(
                pl.col("symbol").cast(pl.String).str.to_uppercase().alias("symbol"),
                pl.col("published_date").alias("trade_date"),
                pl.col("open").cast(pl.Float64), pl.col("high").cast(pl.Float64),
                pl.col("low").cast(pl.Float64), pl.col("close").cast(pl.Float64),
                pl.col("traded_quantity").cast(pl.Float64).alias("volume"),
                pl.col("traded_amount").cast(pl.Float64).alias("turnover"),
                pl.lit(None, dtype=pl.Float64).alias("trades"),
            )
        elif source == "nepsetrading":
            df = pl.read_parquet(
                _raw_dir("nepsetrading") / "prices_unadjusted" / f"{symbol}.parquet")
            if df.is_empty():
                return empty
            out = df.select(
                pl.col("symbol").cast(pl.String).str.to_uppercase().alias("symbol"),
                pl.col("date").alias("trade_date"),
                pl.col("open").cast(pl.Float64), pl.col("high").cast(pl.Float64),
                pl.col("low").cast(pl.Float64), pl.col("close").cast(pl.Float64),
                pl.col("volume").cast(pl.Float64),
                pl.lit(None, dtype=pl.Float64).alias("turnover"),
                pl.lit(None, dtype=pl.Float64).alias("trades"),
            )
        else:
            raise ValueError(f"unknown price source: {source}")
    except FileNotFoundError:
        return empty
    return out.select(cols)


def load_source_frame(source: str, symbols_list: list[str]) -> pl.DataFrame:
    """All requested symbols for one source, as-traded, deduped (symbol, date)."""
    frames = [read_source_symbol(source, s) for s in symbols_list]
    frames = [f for f in frames if not f.is_empty()]
    if not frames:
        return pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                    "open": pl.Float64, "high": pl.Float64,
                                    "low": pl.Float64, "close": pl.Float64,
                                    "volume": pl.Float64, "turnover": pl.Float64,
                                    "trades": pl.Float64})
    df = pl.concat(frames, how="diagonal")
    df = symbols.resolve_as_traded(df, None)
    # Dedupe renamed duplicates within a source (nepsetrading files per era).
    return df.unique(subset=["symbol", "trade_date"], keep="first")


# ------------------------------------------------------------------- merge


def merge_symbol(
    symbol: str,
    per_source: dict[str, pl.DataFrame],
    ingested_at: dt.datetime,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Merge one symbol's sources into (ohlcv rows, disagreement rows)."""
    by_date: dict[dt.date, dict[str, dict]] = {}
    for src, df in per_source.items():
        sub = df.filter(pl.col("symbol") == symbol) if not df.is_empty() else df.clear()
        for r in sub.to_dicts():
            by_date.setdefault(r["trade_date"], {})[src] = r
    rows: list[dict] = []
    disag: list[dict] = []
    for date in sorted(by_date):
        avail = by_date[date]
        rec: dict = {"symbol": symbol, "trade_date": date}
        for f in ("open", "high", "low", "close"):
            rec[f] = next((avail[s][f] for s in OHLC_PRIORITY
                           if s in avail and avail[s][f] is not None), None)
        for f in ("volume", "turnover", "trades"):
            rec[f] = next((avail[s][f] for s in VOL_PRIORITY
                           if s in avail and avail[s][f] is not None), None)
        ohlc_src = next((s for s in OHLC_PRIORITY
                         if s in avail and avail[s]["close"] is not None), None)
        vol_src = next((s for s in VOL_PRIORITY
                        if s in avail and avail[s].get("volume") is not None), None)
        rec["source"] = ohlc_src or vol_src or "unknown"
        _check_disagreement(symbol, date, "close", avail, disag, ingested_at)
        _check_disagreement(symbol, date, "volume", avail, disag, ingested_at)
        for s in avail:
            # Flag bad rows in losing sources too (e.g. old GitHub opens
            # outside high/low); the merged row keeps the priority winner.
            if not _range_ok(avail[s]):
                disag.append({"symbol": symbol, "trade_date": date,
                              "field": f"ohlcv_range:{s}",
                              "values": json.dumps({k: avail[s][k] for k in
                                                    ("open", "high", "low", "close")}),
                              "fetched_at": ingested_at})
        if not _range_ok(rec):
            disag.append({"symbol": symbol, "trade_date": date, "field": "ohlcv_range",
                          "values": json.dumps({k: rec[k] for k in ("open", "high", "low", "close")}),
                          "fetched_at": ingested_at})
        rows.append(rec)
    base_cols = ["symbol", "trade_date", "open", "high", "low", "close",
                 "volume", "turnover", "trades"]
    base_schema = {c: (pl.String if c == "symbol"
                       else pl.Date if c == "trade_date" else pl.Float64)
                   for c in base_cols}
    df = (pl.DataFrame([{c: r[c] for c in base_cols} for r in rows], schema=base_schema)
          if rows else empty_ohlcv().drop(["prev_close", "source", "ingested_at"]))
    if df.is_empty():
        return empty_ohlcv(), pl.DataFrame(schema=DISAG_SCHEMA)
    df = df.sort("trade_date").with_columns(
        pl.col("close").shift(1).alias("prev_close"))
    df = df.with_columns(
        pl.col("volume").cast(pl.Int64, strict=False),
        pl.col("trades").cast(pl.Int32, strict=False),
        pl.Series("source", [r["source"] for r in rows], dtype=pl.String),
    )
    fsub = per_source.get("floorsheet")
    if fsub is not None and not fsub.is_empty():
        fopen = fsub.select("symbol", "trade_date", pl.col("open").alias("fopen"))
    else:
        fopen = pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                     "fopen": pl.Float64})
    df = apply_open_fix(df, fopen)
    df = df.with_columns(pl.lit(ingested_at).alias("ingested_at")).select(
        list(OHLCV_SCHEMA))
    dd = (pl.DataFrame(disag, schema=DISAG_SCHEMA) if disag
          else pl.DataFrame(schema=DISAG_SCHEMA))
    return df, dd


def _spread(vals: list[float]) -> float:
    mx = max(vals)
    return (mx - min(vals)) / mx if mx else 0.0


def _check_disagreement(symbol: str, date: dt.date, field: str,
                        avail: dict[str, dict], disag: list[dict],
                        ingested_at: dt.datetime) -> None:
    vals = {s: avail[s][field] for s in avail
            if avail[s].get(field) is not None}
    if len(vals) < 2:
        return
    if _spread(list(vals.values())) > DISAG_PCT:
        disag.append({"symbol": symbol, "trade_date": date, "field": field,
                      "values": json.dumps(vals), "fetched_at": ingested_at})


def _range_ok(rec: dict) -> bool:
    o, h, lo, c = rec["open"], rec["high"], rec["low"], rec["close"]
    if None in (o, h, lo, c):
        return True  # partial rows are not violations
    return lo <= o <= h and lo <= c <= h


def apply_open_fix(daily: pl.DataFrame, floor_open: pl.DataFrame) -> pl.DataFrame:
    """Add open_fixed / open_fixed_source / ohlc_valid (existing cols untouched).

    ``floor_open`` holds (symbol, trade_date, fopen) from ohlcv_floorsheet.
    Idempotent: re-running on fixed frames changes nothing.
    """
    df = daily.join(floor_open, on=["symbol", "trade_date"], how="left")
    lo_ok = (pl.col("low").is_not_null() & pl.col("high").is_not_null()
             & (pl.col("low") <= pl.col("high")))
    o_ok = (pl.col("open").is_not_null() & lo_ok
            & (pl.col("low") <= pl.col("open")) & (pl.col("open") <= pl.col("high")))
    c_ok = (pl.col("close").is_not_null() & lo_ok
            & (pl.col("low") <= pl.col("close")) & (pl.col("close") <= pl.col("high")))
    f_ok = (pl.col("fopen").is_not_null() & lo_ok
            & (pl.col("low") <= pl.col("fopen")) & (pl.col("fopen") <= pl.col("high")))
    clamped = pl.max_horizontal("low", pl.min_horizontal("high", "open"))
    df = df.with_columns(
        (o_ok.fill_null(False) & c_ok.fill_null(False)).alias("ohlc_valid"),
        pl.when(o_ok.fill_null(False)).then(pl.col("open")).alias("_fix"),
        pl.when(o_ok.fill_null(False)).then(pl.lit("raw")).alias("_fsrc"),
    )
    df = df.with_columns(
        pl.when(pl.col("_fix").is_null() & f_ok.fill_null(False))
        .then(pl.col("fopen")).otherwise(pl.col("_fix")).alias("_fix"),
        pl.when(pl.col("_fsrc").is_null() & f_ok.fill_null(False))
        .then(pl.lit("floorsheet")).otherwise(pl.col("_fsrc")).alias("_fsrc"),
    )
    can_clamp = (pl.col("_fix").is_null() & pl.col("open").is_not_null()
                 & pl.col("low").is_not_null() & pl.col("high").is_not_null())
    df = df.with_columns(
        pl.when(can_clamp).then(clamped).otherwise(
            pl.when(pl.col("_fix").is_null()).then(pl.col("open")).otherwise(pl.col("_fix"))
        ).alias("open_fixed"),
        pl.when(can_clamp).then(pl.lit("clamped")).otherwise(
            pl.when(pl.col("_fsrc").is_null()).then(pl.lit("raw")).otherwise(pl.col("_fsrc"))
        ).alias("open_fixed_source"),
    )
    return df.drop(["fopen", "_fix", "_fsrc"])


# ------------------------------------------------------------------ output

def fix_open_year(year: int) -> dict:
    """Backfill open_fixed cols for one daily year file (atomic rewrite)."""
    dest = config.CLEAN_DIR / DAILY_TABLE / f"year={year}" / "data.parquet"
    if not dest.exists():
        return {"year": year, "rows": 0, "fixed_floorsheet": 0, "invalid": 0}
    daily = pl.read_parquet(dest)
    fpath = config.CLEAN_DIR / FLOORSHEET_TABLE / f"year={year}" / "data.parquet"
    if fpath.exists():
        floor = pl.read_parquet(fpath).select(
            "symbol", "trade_date", pl.col("open").alias("fopen"))
    else:
        floor = pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                     "fopen": pl.Float64})
    out = apply_open_fix(daily, floor)
    storage._atomic_write(out, dest)
    return {"year": year, "rows": out.height,
            "fixed_floorsheet": int((out["open_fixed_source"] == "floorsheet").sum()),
            "invalid": int((~out["ohlc_valid"]).sum())}


def write_daily_year(year: int, new_rows: pl.DataFrame) -> int:
    """Merge new rows into the year's daily file (dedupe symbol+date, keep new)."""
    dest = config.CLEAN_DIR / DAILY_TABLE / f"year={year}" / "data.parquet"
    if dest.exists() and not new_rows.is_empty():
        syms = new_rows.get_column("symbol").unique().to_list()
        old = pl.read_parquet(dest).filter(~pl.col("symbol").is_in(syms))
        new_rows = pl.concat([old, new_rows], how="diagonal")
    elif dest.exists():
        return pl.read_parquet(dest).height
    new_rows = (new_rows.sort(["symbol", "trade_date"])
                .unique(subset=["symbol", "trade_date"], keep="last"))
    storage._atomic_write(new_rows, dest)
    return new_rows.height


def build_symbols(symbols_list: list[str], ingested_at: dt.datetime) -> dict:
    """Merge raw sources for symbols; returns per-year row counts."""
    floor = read_floorsheet_derived()
    sh = load_source_frame("sharehub", symbols_list)
    nt = load_source_frame("nepsetrading", symbols_list)
    gh = load_source_frame("github", symbols_list)
    # Floorsheet frame to merge dict format (trades Int32 -> float ok).
    per_year: dict[int, list[pl.DataFrame]] = {}
    disag_all: list[pl.DataFrame] = []
    for sym in symbols_list:
        fsub = floor.filter(pl.col("symbol") == sym) if not floor.is_empty() else floor.clear()
        per_source = {"sharehub": sh, "floorsheet": fsub,
                      "nepsetrading": nt, "github": gh}
        rows, dd = merge_symbol(sym, per_source, ingested_at)
        if not dd.is_empty():
            disag_all.append(dd)
        if rows.is_empty():
            continue
        for y in rows.get_column("trade_date").dt.year().unique().to_list():
            per_year.setdefault(y, []).append(rows.filter(pl.col("trade_date").dt.year() == y))
    counts = {}
    for y, frames in per_year.items():
        counts[y] = write_daily_year(y, pl.concat(frames, how="diagonal"))
    if disag_all:
        dest = config.CLEAN_DIR / DISAG_TABLE / "data.parquet"
        old = pl.read_parquet(dest) if dest.exists() else pl.DataFrame(schema=DISAG_SCHEMA)
        syms = list({s for frames in per_year.values() for s in
                     pl.concat(frames).get_column("symbol").unique().to_list()} ) if per_year else []
        old = old.filter(~pl.col("symbol").is_in(syms)) if syms else old
        storage._atomic_write(pl.concat([old] + disag_all, how="diagonal"), dest)
    return counts


def build_adjusted_ref(symbols_list: list[str], ingested_at: dt.datetime,
                       partial: bool = False) -> int:
    """Normalize nepsetrading adjusted series to one reference file.

    ``partial=True`` (a subset of symbols, as the daily update passes) replaces
    only those symbols' rows and keeps the rest of the file.
    """
    frames = []
    for sym in symbols_list:
        p = _raw_dir("nepsetrading") / "prices_adjusted" / f"{sym}.parquet"
        if not p.exists():
            continue
        df = pl.read_parquet(p)
        if df.is_empty():
            continue
        frames.append(df.select(
            pl.col("symbol").cast(pl.String).str.to_uppercase().alias("symbol"),
            pl.col("date").alias("trade_date"),
            pl.col("open").cast(pl.Float64).alias("adj_open"),
            pl.col("high").cast(pl.Float64).alias("adj_high"),
            pl.col("low").cast(pl.Float64).alias("adj_low"),
            pl.col("close").cast(pl.Float64).alias("adj_close"),
            pl.col("volume").cast(pl.Float64).alias("adj_volume"),
        ))
    if not frames:
        return 0
    out = (pl.concat(frames, how="diagonal"))
    out = symbols.resolve_as_traded(out, None)
    out = out.unique(subset=["symbol", "trade_date"], keep="first").sort(["symbol", "trade_date"])
    out = out.with_columns(pl.lit(ingested_at).alias("ingested_at")).select(list(ADJ_SCHEMA))
    out = out.cast(ADJ_SCHEMA)  # type: ignore[arg-type]
    dest = config.CLEAN_DIR / ADJ_TABLE / "data.parquet"
    if partial and dest.exists():
        # A subset of symbols: keep every other symbol's rows from the file.
        old = pl.read_parquet(dest)
        out = (pl.concat([old.filter(~pl.col("symbol").is_in(out["symbol"].unique().to_list())), out],
                         how="diagonal")
               .sort(["symbol", "trade_date"]))
    storage._atomic_write(out, dest)
    return out.height


def with_history_partners(symbols_list: list[str]) -> list[str]:
    """Add the old/new partner of every renamed symbol (``symbol_history``), sorted.

    A subset build must see both names of a rename, as the full build does, or
    the old name's rows (resolved from the new name's file) would replace the
    old name's own series.
    """
    out = set(symbols_list)
    for e in symbols.load().to_dicts():
        if e["old_symbol"] in out or e["new_symbol"] in out:
            out.update((e["old_symbol"], e["new_symbol"]))
    return sorted(out)


def all_price_symbols() -> list[str]:
    syms: set[str] = set()
    for src in ("sharehub", "github", "nepsetrading"):
        syms.update(raw_symbols(src))
    fdir = config.CLEAN_DIR / FLOORSHEET_TABLE
    if fdir.exists():
        for f in fdir.glob("year=*/data.parquet"):
            syms.update(pl.scan_parquet(f).select("symbol").collect()["symbol"].unique().to_list())
    return sorted(syms)
