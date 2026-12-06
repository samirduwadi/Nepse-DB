"""Adjusted prices from our own corporate actions (STEP6C, owner Option A).

Two artifacts:

1. ``data/clean/adjustment_factors/data.parquet`` — one row per
   (symbol, ex_date, cause, source): the backward factor that turns an
   unadjusted price into an adjusted one.

   - **2012+ (primary):** for each symbol, ratio(t) = nepsetrading adjusted
     close ÷ our unadjusted close (``ohlcv_daily``). Steps are found with the
     median-level method (5 trading days each side), so single-day rounding
     blips on thin stocks are not counted. Each step gives
     ``factor = ratio_after ÷ ratio_before`` with ``ex_date`` = the first
     trading day of the new level. The cause is labelled by matching
     ``corporate_actions`` within ±5 trading days (bonus / right), else
     ``unknown``.
   - **Elsewhere (pre-2012, or no nepsetrading series):** bonus-only factors
     from ``corporate_actions``: ``factor = 1 + bonus%/100`` and
     ``ex_date`` = the first trading day after the book close.
2. ``data/clean/ohlcv_adjusted/year=YYYY/data.parquet`` — ``ohlcv_daily``
   scaled by the cumulative *future* factor, so the newest row keeps the
   unadjusted price (standard backward-adjustment convention). OHLC × factor,
   volume × factor, turnover untouched.

    uv run python -m nepse.sources.adjust --stage factors
    uv run python -m nepse.sources.adjust --stage adjusted
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import polars as pl  # noqa: E402

from nepse import config  # noqa: E402

NT_ADJUSTED = "prices_adjusted"
NT_UNADJUSTED = "prices_unadjusted"
FACTORS_TABLE = "adjustment_factors"
ADJUSTED_TABLE = "ohlcv_adjusted"
STEP_WINDOW = 5           # trading days each side for the median-level method
STEP_THRESHOLD = 0.01     # >1% level change is an adjustment event
MATCH_TOLERANCE_DAYS = 5  # ± trading days between step and corporate action
BONUS_FACTOR_TOLERANCE = 0.02  # cross-check: |derived - (1+bonus/100)| / expected
FIRST_NT_YEAR = 2012
# A real bonus/rights ex-date moves the raw price. A ratio step with a large
# factor while the raw price stands still is an artifact of the nepsetrading
# adjusted series (verified: CBBL 2012-11-25 adjusted 17.80->22.07 while the
# unadjusted close went 497->493). Those steps are rejected: applying them
# would inject a fake jump into ohlcv_adjusted.
MIN_STEP_FACTOR = 1.02    # only filter steps at least this big
MIN_RAW_REACTION = 0.05    # ... whose raw close moved less than this

FACTORS_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "ex_date": pl.Date,
    "factor": pl.Float64,
    "cause": pl.String,        # bonus / right / unknown
    "source": pl.String,       # nepsetrading+ohlcv / corporate_actions
    "book_close_date": pl.Date,
    "bonus_pct": pl.Float64,
    "built_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

# columns of ohlcv_daily we scale / keep (per docs/SCHEMA.md §4)
# Every price-like column is divided by the same factor. `open_fixed` (step
# 5D) is a price too, so it must be scaled with the rest or the ratio
# open_fixed/close breaks on adjusted rows.
PRICE_COLS = ("open", "open_fixed", "high", "low", "close", "prev_close")
VOLUME_COLS = ("volume",)


# ----------------------------------------------------------------- loading

def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def nt_path(symbol: str, kind: str) -> Path:
    return Path(config.RAW_DIR) / "nepsetrading" / kind / f"{symbol}.parquet"


def ohlcv_daily_path() -> Path:
    return Path(config.CLEAN_DIR) / "ohlcv_daily"


def ohlcv_daily_available() -> bool:
    p = ohlcv_daily_path()
    return p.exists() and any(p.glob("year=*/*.parquet"))


def load_unadjusted(symbol: str, allow_nt_fallback: bool = False) -> pl.DataFrame | None:
    """Unadjusted close series for one symbol: date + close.

    Primary source is our ``ohlcv_daily`` (the unadjusted close). Until the
    builder ships it, tests may pass ``allow_nt_fallback`` to use nepsetrading's
    own unadjusted series instead — never in a real build.

    Only ``close`` is used: a later step may still change opens/highs/lows, and
    that must not move the factors.
    """
    if ohlcv_daily_available():
        df = _ohlcv_close_cache()
        if df is not None and not df.is_empty():
            sub = df.filter(pl.col("symbol") == symbol).select("trade_date", "close")
            if not sub.is_empty():
                return sub.with_columns(pl.col("trade_date").cast(pl.Date)) \
                    .rename({"trade_date": "date"}).sort("date")
    if allow_nt_fallback:
        p = nt_path(symbol, NT_UNADJUSTED)
        if p.exists():
            return (pl.read_parquet(p).select("date", "close")
                    .with_columns(pl.col("date").cast(pl.Date)).sort("date"))
    return None


_CLOSES: pl.DataFrame | None = None


def _ohlcv_close_cache() -> pl.DataFrame | None:
    """(symbol, trade_date, close) for every ohlcv_daily year, read once."""
    global _CLOSES
    if _CLOSES is None:
        p = ohlcv_daily_path()
        files = sorted(p.glob("year=*/*.parquet"))
        if not files:
            return None
        _CLOSES = pl.read_parquet(files, columns=["symbol", "trade_date", "close"])
    return _CLOSES


def load_nt_adjusted(symbol: str) -> pl.DataFrame | None:
    p = nt_path(symbol, NT_ADJUSTED)
    if not p.exists():
        return None
    return (pl.read_parquet(p).select("date", pl.col("close").alias("adj_close"))
            .with_columns(pl.col("date").cast(pl.Date)).sort("date"))


def symbol_series(symbol: str, allow_nt_fallback: bool = False) -> pl.DataFrame | None:
    """date, close (unadjusted), adj_close (nepetrading) joined, or None."""
    un = load_unadjusted(symbol, allow_nt_fallback)
    if un is None:
        return None
    adj = load_nt_adjusted(symbol)
    if adj is None:
        return None
    return un.join(adj, on="date", how="inner").with_columns(
        (pl.col("adj_close") / pl.col("close")).alias("ratio")).filter(
        pl.col("close").is_not_null() & pl.col("adj_close").is_not_null()
        & (pl.col("close") > 0) & (pl.col("adj_close") > 0)).sort("date")


# ------------------------------------------------------------ step finding

def _raw_moves(series: pl.DataFrame) -> list[float | None]:
    """Day-over-day change of the unadjusted close, aligned with ``series``."""
    closes = series.get_column("close").to_list()
    out: list[float | None] = [None]
    for prev, cur in zip(closes, closes[1:]):
        out.append(None if not prev else (cur - prev) / prev)
    return out


def ratio_steps(series: pl.DataFrame, threshold: float = STEP_THRESHOLD,
                window: int = STEP_WINDOW) -> list[dict]:
    """Level changes in the adj/unadjusted ratio (median of ``window`` each side).

    Returns [{'ex_date', 'factor'}] where factor = after ÷ before. One event is
    one step: after a hit the scan jumps past the transition.
    """
    dates = series.get_column("date").to_list()
    ratios = series.get_column("ratio").to_list()
    pairs = [(d, r) for d, r in zip(dates, ratios) if r is not None]
    dates = [d for d, _ in pairs]
    ratios = [r for _, r in pairs]
    steps = []
    i = window
    while i < len(ratios) - window:
        before = sorted(ratios[i - window:i])
        after = sorted(ratios[i:i + window])
        mb, ma = before[len(before) // 2], after[len(after) // 2]
        if mb and abs(ma - mb) / abs(mb) > threshold:
            # the ex_date is the FIRST day of the new level: the earliest row in
            # the after-window that sits on the new level rather than the old one
            ex = dates[i]
            for k in range(i, i + window):
                if abs(ratios[k] - ma) < abs(ratios[k] - mb):
                    ex = dates[k]
                    break
            steps.append({"ex_date": ex, "factor": ma / mb,
                          "before": mb, "after": ma})
            i += 2 * window
        else:
            i += 1
    return steps


# ------------------------------------------------------- corporate actions

def corporate_actions() -> pl.DataFrame:
    p = Path(config.CLEAN_DIR) / "corporate_actions" / "data.parquet"
    if not p.exists():
        return pl.DataFrame(schema={"symbol": pl.String, "action_type": pl.String,
                                    "book_close_date": pl.Date, "ratio": pl.String,
                                    "open_date": pl.Date})
    return pl.read_parquet(p)


def _bonus_pct(ratio: str | None) -> float | None:
    """'1:0.3350' -> 33.5"""
    if not ratio or ":" not in ratio:
        return None
    try:
        return float(ratio.split(":")[1]) * 100
    except (ValueError, IndexError):
        return None


def _rights_ratio(ratio: str | None) -> float | None:
    """'1:9.5157' -> 10.5157 (old+new per 1 new?) -> factor for pre-rights price."""
    if not ratio or ":" not in ratio:
        return None
    try:
        a, b = (float(x) for x in ratio.split(":"))
    except (ValueError, IndexError):
        return None
    if b <= 0:
        return None
    return (a + b) / a if a else None


def trading_dates(clean_daily_available: bool = True, symbol: str | None = None) -> list[dt.date]:
    """Trading calendar: our floorsheet days (union across symbols).

    The union of the floorsheet day files and ``ohlcv_floorsheet`` (derived
    from every floorsheet day), so a partial floorsheet on disk (the GitHub
    runner restores only the current month) gives the same calendar.
    """
    floor = Path(config.CLEAN_DIR) / "floorsheet"
    if clean_daily_available:  # a runner may have no floorsheet dir at all
        days: set[dt.date] = set()
        files = sorted(floor.glob("year=*/*.parquet"))
        if files:
            days.update(pl.read_parquet(files, columns=["trade_date"])["trade_date"]
                        .unique().to_list())
        derived = sorted((Path(config.CLEAN_DIR) / "ohlcv_floorsheet").glob("year=*/data.parquet"))
        if derived:
            days.update(pl.read_parquet(derived, columns=["trade_date"])["trade_date"]
                        .unique().to_list())
        if days:
            return sorted(days)
    if symbol:
        p = nt_path(symbol, NT_UNADJUSTED)
        if p.exists():
            return sorted(set(pl.read_parquet(p, columns=["date"])["date"]
                              .cast(pl.Date).to_list()))
    return []


def first_trading_day_after(day: dt.date, calendar: list[dt.date]) -> dt.date | None:
    for d in calendar:
        if d > day:
            return d
    return None


def label_cause(symbol: str, ex_date: dt.date, acts: pl.DataFrame,
                calendar: list[dt.date]) -> tuple[str, dt.date | None, float | None]:
    """Match a step to a corporate action within ±MATCH_TOLERANCE_DAYS trading days."""
    sub = acts.filter(pl.col("symbol") == symbol)
    best = None
    for r in sub.iter_rows(named=True):
        anchor = r["book_close_date"] or r["open_date"]
        if anchor is None:
            continue
        gap = _trading_day_gap(anchor, ex_date, calendar)
        if gap is not None and abs(gap) <= MATCH_TOLERANCE_DAYS:
            if best is None or abs(gap) < abs(best[0]):
                best = (gap, r)
    if best is None:
        return "unknown", None, None
    r = best[1]
    if r["action_type"] == "bonus":
        return "bonus", r["book_close_date"], _bonus_pct(r["ratio"])
    if r["action_type"] == "right":
        return "right", r["book_close_date"], None
    return r["action_type"] or "unknown", r["book_close_date"], None


def _trading_day_gap(a: dt.date, b: dt.date, calendar: list[dt.date]) -> int | None:
    if not calendar:
        return (b - a).days
    try:
        ia, ib = calendar.index(a), calendar.index(b)
    except ValueError:
        return None
    return ib - ia


# ------------------------------------------------------------------ stage 1

def build_factors(allow_nt_fallback: bool = False, symbols: list[str] | None = None,
                  progress_every: int = 100) -> pl.DataFrame:
    """Derive adjustment factors for every symbol with prices."""
    acts = corporate_actions()
    calendar = trading_dates()
    adj_dir = Path(config.RAW_DIR) / "nepsetrading" / NT_ADJUSTED
    syms = symbols or sorted(p.stem for p in adj_dir.glob("*.parquet"))
    now = utcnow()
    rows: list[dict] = []
    series_start: dict[str, dt.date] = {}
    n_series = n_derived = n_rejected = 0
    for i, sym in enumerate(syms, start=1):
        series = symbol_series(sym, allow_nt_fallback)
        if series is None:
            continue
        n_series += 1
        series_start[sym] = series.get_column("date").min()
        raw_move = dict(zip(series.get_column("date").to_list(),
                            _raw_moves(series)))
        for step in ratio_steps(series):
            ex = step["ex_date"]
            factor = step["factor"]
            move = raw_move.get(ex)
            if factor >= MIN_STEP_FACTOR and move is not None \
                    and abs(move) < MIN_RAW_REACTION:
                n_rejected += 1
                continue  # the raw price did not react: source artifact
            cause, bc, bonus = label_cause(sym, ex, acts, calendar)
            rows.append({"symbol": sym, "ex_date": ex, "factor": factor,
                         "cause": cause, "source": "nepsetrading+ohlcv_daily",
                         "book_close_date": bc, "bonus_pct": bonus,
                         "built_at": now})
            n_derived += 1
        if progress_every and i % progress_every == 0:
            print(f"  adjust: {i}/{len(syms)} symbols, {len(rows)} events", flush=True)

    # Bonus-only factors where the ratio series cannot help: pre-coverage
    # events (before the symbol's first ratio day — typically pre-2012) and
    # symbols with no nepsetrading series at all. Events INSIDE the coverage
    # are left to the derived steps, so nothing is counted twice.
    n_bonus_only = 0
    for sym in sorted(set(acts.get_column("symbol").to_list())):
        start = series_start.get(sym)
        for r in acts.filter((pl.col("symbol") == sym)
                             & (pl.col("action_type") == "bonus")).iter_rows(named=True):
            bc = r["book_close_date"] or r["open_date"]
            pct = _bonus_pct(r["ratio"])
            if bc is None or not pct:
                continue
            ex = first_trading_day_after(bc, calendar)
            if ex is None:
                continue
            if start is not None and ex >= start:
                continue  # inside the ratio coverage: the derived step owns it
            rows.append({"symbol": sym, "ex_date": ex, "factor": 1 + pct / 100,
                         "cause": "bonus", "source": "corporate_actions",
                         "book_close_date": r["book_close_date"], "bonus_pct": pct,
                         "built_at": now})
            n_bonus_only += 1
    df = pl.DataFrame(rows, schema=FACTORS_SCHEMA)
    print(f"adjust factors: {n_series} series, {n_derived} derived steps, "
          f"{n_rejected} rejected (raw price did not react), "
          f"{n_bonus_only} bonus-only, {df.height} rows total", flush=True)
    return df.sort(["symbol", "ex_date"])


def cross_check_factors(factors: pl.DataFrame) -> dict:
    """For 2012+ bonus events, is the derived factor = 1 + bonus%/100?"""
    sub = factors.filter((pl.col("cause") == "bonus") & pl.col("bonus_pct").is_not_null())
    agree, disagree, details = 0, [], []
    for r in sub.iter_rows(named=True):
        expected = 1 + r["bonus_pct"] / 100
        rel = abs(r["factor"] - expected) / expected
        if rel <= BONUS_FACTOR_TOLERANCE:
            agree += 1
        else:
            disagree.append({"symbol": r["symbol"], "ex_date": r["ex_date"].isoformat(),
                             "derived": round(r["factor"], 4),
                             "expected": round(expected, 4), "bonus_pct": r["bonus_pct"]})
    total = sub.height
    return {"bonus_events": total, "agree": agree,
            "agreement_pct": round(100 * agree / total, 1) if total else None,
            "disagreements": disagree[:20], "n_disagreements": len(disagree)}


# ------------------------------------------------------------------ stage 2

def cumulative_factors(factors: pl.DataFrame) -> dict[str, list[tuple[dt.date, float]]]:
    """symbol -> [(ex_date, factor)] sorted, for the backward adjustment."""
    out: dict[str, list[tuple[dt.date, float]]] = {}
    for r in factors.sort(["symbol", "ex_date"]).iter_rows(named=True):
        out.setdefault(r["symbol"], []).append((r["ex_date"], r["factor"]))
    return out


def adjust_frame(df: pl.DataFrame, events: list[tuple[dt.date, float]]) -> pl.DataFrame:
    """Scale OHLC and volume by the cumulative factor of all *later* events.

    ``factor`` is the step in the adjusted/unadjusted ratio (after ÷ before),
    so a 1.335 bonus step divides pre-ex prices by 1.335 — the share count rose
    1.335x. The newest row therefore keeps factor 1.0 and equals the
    unadjusted price; turnover is never scaled.
    """
    if not events or df.is_empty():
        if df.is_empty():
            return df
        return _cast_adjusted(df.with_columns(pl.lit(1.0).alias("adjustment_factor")))
    dates = df.get_column("trade_date").to_list()
    exs = [e[0] for e in events]
    inv = [(1.0 / e[1]) if e[1] else 1.0 for e in events]
    cum = []
    for d in dates:
        f = 1.0
        for ex, mult in zip(exs, inv):
            if d < ex:
                f *= mult
        cum.append(f)
    out = df.with_columns(pl.Series("adjustment_factor", cum, dtype=pl.Float64))
    for c in PRICE_COLS + VOLUME_COLS:
        if c in out.columns:
            # price/volume are scaled by the same factor; volume is a share
            # count in ohlcv_daily, but the adjusted value is fractional by
            # nature -> Float64 so every symbol concatenates
            out = out.with_columns(
                (pl.col(c) * pl.col("adjustment_factor")).cast(pl.Float64).alias(c))
    if "trades" in out.columns:
        out = out.with_columns(pl.col("trades").cast(pl.Float64))
    return _cast_adjusted(out)


def _cast_adjusted(out: pl.DataFrame) -> pl.DataFrame:
    """One stable schema so every symbol concatenates cleanly (volume and
    trades are fractional once prices are adjusted)."""
    for c in PRICE_COLS + VOLUME_COLS + ("trades", "turnover",
                                        "adjustment_factor"):
        if c in out.columns and out.schema[c] != pl.Float64:
            out = out.with_columns(pl.col(c).cast(pl.Float64))
    return out


def _group_keys(key):
    """group_by yields a 1-tuple in this polars version; unwrap it."""
    return key[0] if isinstance(key, tuple) else key


def build_ohlcv_adjusted(factors: pl.DataFrame) -> int:
    """Write data/clean/ohlcv_adjusted/year=YYYY/data.parquet from ohlcv_daily."""
    if not ohlcv_daily_available():
        raise FileNotFoundError("ohlcv_daily is not built yet (wait for STEP5C)")
    daily = (pl.read_parquet(ohlcv_daily_path() / "year=*" / "*.parquet")
             .with_columns(pl.col("trade_date").cast(pl.Date)))
    per_sym = cumulative_factors(factors)
    parts = []
    for key, sub in daily.group_by("symbol", maintain_order=True):
        sym = _group_keys(key)
        parts.append(adjust_frame(sub, per_sym.get(sym, [])))
    out = pl.concat(parts, how="vertical")
    out = out.with_columns(pl.col("source").cast(pl.String)) if "source" in out.columns else out
    years = sorted({y for y in out.get_column("trade_date").dt.year().to_list()
                    if y is not None})
    written = []
    for y in years:
        path = Path(config.CLEAN_DIR) / ADJUSTED_TABLE / f"year={int(y)}" / "data.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = str(path) + ".tmp"
        out.filter(pl.col("trade_date").dt.year() == y).write_parquet(tmp)
        os.replace(tmp, path)
        written.append(str(path))
    print(f"adjust: {out.height} rows -> {len(written)} year files", flush=True)
    return out.height


# ------------------------------------------------------------ verification

def verify(adjusted_check_symbols: list[str] | None = None,
           jump_threshold: float = 0.25) -> dict:
    """NABIL-style comparison against nepsetrading + no-jump-at-ex-date rule."""
    factors = read_factors()
    per_sym = cumulative_factors(factors)
    syms = adjusted_check_symbols or ["NABIL", "EIC", "GRDBL", "NNLB", "NBL", "UIC"]
    out = {"per_symbol": {}, "jumps": []}
    for sym in syms:
        series = symbol_series(sym, allow_nt_fallback=True)
        if series is None:
            out["per_symbol"][sym] = {"error": "no series"}
            continue
        adj = adjust_frame(series.rename({"close": "close", "date": "trade_date"})
                           .with_columns(pl.col("trade_date").cast(pl.Date)),
                           per_sym.get(sym, []))
        cmp_ = adj.select("trade_date", pl.col("close").alias("ours")) \
                   .join(series.select("date", "adj_close"), left_on="trade_date",
                         right_on="date", how="inner")
        cmp_ = cmp_.with_columns(
            ((pl.col("ours") - pl.col("adj_close")).abs()
             / pl.col("adj_close") * 100).alias("abs_pct"))
        row = cmp_.select(pl.col("abs_pct").max()).item()
        out["per_symbol"][sym] = {"max_abs_pct": round(float(row), 4) if row is not None else None,
                                  "rows": cmp_.height}
        # jump rule: a day-to-day change >25% exactly on an ex_date is a failure
        ex_dates = {d for d, _ in per_sym.get(sym, [])}
        s = adj.sort("trade_date").with_columns(
            ((pl.col("close") - pl.col("close").shift(1)).abs()
             / pl.col("close").shift(1)).alias("chg"))
        for r in s.drop_nulls("chg").iter_rows(named=True):
            if r["trade_date"] in ex_dates and r["chg"] > jump_threshold:
                out["jumps"].append({"symbol": sym, "date": r["trade_date"].isoformat(),
                                     "change_pct": round(r["chg"] * 100, 1)})
    return out


def coverage(factors: pl.DataFrame) -> dict:
    by_cause = {r["cause"]: r["len"] for r in factors.group_by("cause").len()
                .sort("cause").iter_rows(named=True)}
    unknown = factors.filter(pl.col("cause") == "unknown")
    return {
        "symbols_with_factors": factors["symbol"].n_unique(),
        "events": factors.height,
        "by_cause": by_cause,
        "unknown_top10": [{"symbol": r["symbol"], "ex_date": r["ex_date"].isoformat(),
                           "factor": round(r["factor"], 4)}
                          for r in unknown.sort("factor", descending=True).head(10)
                          .iter_rows(named=True)],
    }


# -------------------------------------------------------------------- io

def factors_path() -> Path:
    return Path(config.CLEAN_DIR) / FACTORS_TABLE / "data.parquet"


def read_factors() -> pl.DataFrame:
    p = factors_path()
    if not p.exists():
        return pl.DataFrame(schema=FACTORS_SCHEMA)
    return pl.read_parquet(p)


def write_factors(df: pl.DataFrame) -> str:
    p = factors_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(p) + ".tmp"
    df.write_parquet(tmp)
    os.replace(tmp, p)
    return str(p)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.adjust")
    p.add_argument("--stage", choices=["factors", "adjusted", "verify", "cross-check"],
                   default="factors")
    p.add_argument("--allow-nt-fallback", action="store_true",
                   help="dev only: use nepsetrading unadjusted when ohlcv_daily is absent")
    p.add_argument("--dry-run", action="store_true",
                   help="compute and print, do not write")
    args = p.parse_args(argv)

    if args.stage == "factors":
        df = build_factors(allow_nt_fallback=args.allow_nt_fallback)
        print(json.dumps(coverage(df), indent=1, default=str))
        print(json.dumps(cross_check_factors(df), indent=1, default=str))
        if not args.dry_run:
            print("wrote", write_factors(df))
    elif args.stage == "adjusted":
        build_ohlcv_adjusted(read_factors())
    elif args.stage == "cross-check":
        print(json.dumps(cross_check_factors(read_factors()), indent=1, default=str))
    else:
        print(json.dumps(verify(), indent=1, default=str))


if __name__ == "__main__":
    main()
