"""nepsetrading price downloader (raw, BOTH series; STEP5B adjusted cross-check).

Adjusted (2012 ->) at ``data/raw/nepsetrading/prices_adjusted/<SYM>.parquet``
and unadjusted (2019-07 ->) at ``.../prices_unadjusted/<SYM>.parquet``, both
with their own manifest row set. Raw only: never touches ``data/clean/``.

    uv run python -m nepse.sources.nepsetrading_prices --rate 5
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import os
import time
from concurrent.futures import ThreadPoolExecutor

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402

from nepse.sources import _prices_common as pc  # noqa: E402

BASE_URL = "https://nepsetrading.com/api/chart-data"
SOURCE = "nepsetrading"
TABLE_ADJ = "prices_adjusted"
TABLE_UNADJ = "prices_unadjusted"
DEFAULT_RATE = 5.0
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")
REFERER = "https://nepsetrading.com/charts"
SERIES = ("adjusted", "unadjusted")

RAW_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "series": pl.String,
    "date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}
MANIFEST_SCHEMA = pc.manifest_schema({"series": pl.String})


class BlockedError(RuntimeError):
    pass


def _client() -> httpx.Client:
    return httpx.Client(timeout=60.0, follow_redirects=True,
                        headers={"User-Agent": UA, "Referer": REFERER,
                                 "accept": "application/json"})


def chart_path(symbol: str, series: str) -> str:
    return f"/historical-chart/daily/{series}?code={symbol}"


def parse_chart(payload: dict) -> list[dict]:
    """TradingView-style arrays -> row dicts (dates, o/h/l/c/volume)."""
    if payload.get("s") != "ok" or "t" not in payload:
        return []
    t, c, o, h, l, v = (payload[k] for k in ("t", "c", "o", "h", "l", "v"))
    return [{"time": ti, "close": ci, "open": oi, "high": hi, "low": li, "volume": vi}
            for ti, ci, oi, hi, li, vi in zip(t, c, o, h, l, v)]


def fetch_series(client: httpx.Client, symbol: str, series: str,
                 limiter: pc.RateLimiter) -> list[dict]:
    limiter.wait()
    try:
        resp = client.get(BASE_URL, params={"path": chart_path(symbol, series)},
                          timeout=60.0)
    except httpx.TimeoutException as exc:
        raise BlockedError(f"timeout {symbol} {series}: {exc}") from exc
    if resp.status_code in (403, 429):
        raise BlockedError(f"{resp.status_code} {symbol} {series}")
    resp.raise_for_status()
    return parse_chart(resp.json())


def _handle_block(limiter, tracker, what: str) -> None:
    n = tracker.record()
    limiter.set_rate(limiter.rate / 2)
    limiter.pause(pc.BLOCK_PAUSE)
    print(f"  BLOCK ({what}): pause {pc.BLOCK_PAUSE:.0f}s, rate -> {limiter.rate:.2f}/s ({n}/{pc.MAX_BLOCKS})", flush=True)
    if tracker.should_stop():
        limiter.stop()
        raise pc.StopRun(f"{pc.MAX_BLOCKS} blocks in {pc.BLOCK_WINDOW / 60:.0f} min")


def rows_to_frame(symbol: str, series: str, rows: list[dict],
                  fetched_at: dt.datetime) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=RAW_SCHEMA)
    def d(r):
        return dt.datetime.fromtimestamp(r["time"], dt.timezone.utc).date()
    return pl.DataFrame(
        {"symbol": [symbol] * len(rows), "series": [series] * len(rows),
         "date": [d(r) for r in rows],
         "open": [float(r["open"]) for r in rows],
         "high": [float(r["high"]) for r in rows],
         "low": [float(r["low"]) for r in rows],
         "close": [float(r["close"]) for r in rows],
         "volume": [float(r["volume"]) for r in rows],
         "fetched_at": [fetched_at] * len(rows)},
        schema=RAW_SCHEMA,
    )


def _one_with_store(symbol: str, series: str, limiter, tracker,
                    client_factory) -> tuple[tuple[str, str], pc.SymbolResult]:
    table = TABLE_ADJ if series == "adjusted" else TABLE_UNADJ
    if not pc.mem_ok():
        limiter.stop()
        return (symbol, series), pc.SymbolResult("failed", error="low memory, run stopped")
    client = client_factory()
    try:
        rows = None
        for attempt in range(1, 5):
            try:
                rows = fetch_series(client, symbol, series, limiter)
                break
            except pc.StopRun:
                raise
            except BlockedError as exc:
                _handle_block(limiter, tracker, str(exc))
            except Exception:  # noqa: BLE001
                if attempt == 4:
                    raise
                time.sleep(min(2 ** attempt, 30))
        now = pc.utcnow()
        pc.write_price_file(SOURCE, symbol, rows_to_frame(symbol, series, rows, now), table)
        if not rows:
            return (symbol, series), pc.SymbolResult("empty")
        dates = rows_to_frame(symbol, series, rows, now)["date"].to_list()
        del rows
        return (symbol, series), pc.SymbolResult("done", rows=len(dates),
                                                 first_date=min(dates),
                                                 last_date=max(dates))
    except pc.StopRun as exc:
        return (symbol, series), pc.SymbolResult("failed", error=f"stopped: {exc}")
    except Exception as exc:  # noqa: BLE001
        return (symbol, series), pc.SymbolResult("failed", error=f"{type(exc).__name__}: {exc}")
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass


def run_all(symbols: list[str], workers: int, rate: float,
            rss_every: int = 10, rss_limit_mb: float = 800,
            client_factory=_client, series_list=SERIES,
            refresh_before: dt.date | None = None) -> dict:
    m = pc.read_manifest(SOURCE, MANIFEST_SCHEMA)
    done = set()
    if not m.is_empty():
        m = m.filter(pl.col("status").is_in(["done", "empty"]))
        if refresh_before is not None:
            start = dt.datetime(refresh_before.year, refresh_before.month,
                                refresh_before.day, tzinfo=dt.timezone.utc)
            m = m.filter(pl.col("fetched_at") >= start)
        done = set(m.select(["symbol", "series"]).iter_rows())
    tasks = [(s, ser) for s in symbols for ser in series_list if (s, ser) not in done]
    print(f"nepsetrading_prices: {len(tasks)} task(s) to fetch "
          f"({len(symbols) * len(series_list) - len(tasks)} skipped), "
          f"workers={workers}, rate={rate}/s", flush=True)
    limiter, tracker = pc.RateLimiter(rate), pc.BlockTracker()
    stats = {"done": 0, "partial": 0, "empty": 0, "failed": 0}
    exit_code = 0
    n = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {}
        pending = iter(tasks)
        for _ in range(workers):
            try:
                task = next(pending)
            except StopIteration:
                break
            futs[pool.submit(_one_with_store, task[0], task[1], limiter, tracker,
                             client_factory)] = task
        while futs:
            ready, _ = concurrent.futures.wait(
                list(futs), return_when=concurrent.futures.FIRST_COMPLETED)
            for fut in ready:
                key = futs.pop(fut)
                (sym, ser), res = fut.result()
                pc.append_manifest(
                    SOURCE,
                    {"symbol": sym, "series": ser, "rows": res.rows,
                     "first_date": res.first_date, "last_date": res.last_date,
                     "status": res.status, "error": res.error,
                     "fetched_at": pc.utcnow()},
                    MANIFEST_SCHEMA, key_cols=["symbol", "series"])
                stats[res.status] = stats.get(res.status, 0) + 1
                n += 1
                if n % rss_every == 0:
                    print(f"  [rss] {n}: {pc.rss_mb():.0f} MB", flush=True)
                if pc.rss_mb() > rss_limit_mb:
                    print(f"  rss guard: {pc.rss_mb():.0f} MB > {rss_limit_mb:.0f} MB; exit 75", flush=True)
                    exit_code = pc.EXIT_RSS_GUARD
                    futs.clear()
                    break
                if limiter.stopped:
                    futs.clear()
                    break
                try:
                    task = next(pending)
                    futs[pool.submit(_one_with_store, task[0], task[1], limiter,
                                     tracker, client_factory)] = task
                except StopIteration:
                    pass
            if exit_code:
                break
    print(f"nepsetrading_prices done: {stats} exit={exit_code}", flush=True)
    return {"stats": stats, "exit_code": exit_code, "rate": limiter.rate}


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.nepsetrading_prices")
    p.add_argument("--workers", type=int, default=2)
    p.add_argument("--rate", type=float, default=DEFAULT_RATE)
    p.add_argument("--rss-every", type=int, default=10)
    p.add_argument("--rss-limit-mb", type=float, default=800)
    p.add_argument("--symbols", nargs="*", default=None)
    p.add_argument("--series", nargs="*", choices=list(SERIES), default=list(SERIES))
    p.add_argument("--refresh-before", type=dt.date.fromisoformat, default=None,
                   help="refetch symbols last fetched before this date (UTC)")
    args = p.parse_args(argv)
    symbols = args.symbols or sorted(pc.floorsheet_symbols())
    out = run_all(symbols, args.workers, args.rate, args.rss_every, args.rss_limit_mb,
                  series_list=tuple(args.series), refresh_before=args.refresh_before)
    if out.get("exit_code") == pc.EXIT_RSS_GUARD:
        raise SystemExit(pc.EXIT_RSS_GUARD)


if __name__ == "__main__":
    main()
