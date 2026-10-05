"""ShareHub price-history downloader (raw, unadjusted; STEP5B primary).

One raw file per symbol at ``data/raw/sharehub/prices/<SYM>.parquet`` plus
``data/raw/sharehub/prices_manifest.parquet``. Raw only: never touches
``data/clean/`` or ingest_log.

    uv run python -m nepse.sources.sharehub_prices --rate 10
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

BASE_URL = "https://sharehubnepal.com/data/api/v1/price-history"
SOURCE = "sharehub"
TABLE = "prices"
PAGE_SIZE = 100
DEFAULT_RATE = 10.0
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")
REFERER = "https://sharehubnepal.com/nepse/stock-price-history"

RAW_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Int64,
    "turnover": pl.Float64,
    "transactions": pl.Int64,
    "change": pl.Float64,
    "changePercent": pl.Float64,
    "averageTradedPrice": pl.Float64,
    "fiftyTwoWeekHigh": pl.Float64,
    "fiftyTwoWeekLow": pl.Float64,
    "id": pl.Int64,
    "iconUrl": pl.String,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}
MANIFEST_SCHEMA = pc.manifest_schema()


class BlockedError(RuntimeError):
    pass


def _client() -> httpx.Client:
    return httpx.Client(timeout=60.0, follow_redirects=True,
                        headers={"User-Agent": UA, "Referer": REFERER,
                                 "accept": "application/json"})


def parse_page(payload: dict) -> tuple[list[dict], int, int]:
    data = payload["data"]
    return data["content"], int(data["totalItems"]), int(data["totalPages"])


def fetch_page(client: httpx.Client, symbol: str, page: int,
               limiter: pc.RateLimiter) -> dict:
    limiter.wait()
    try:
        resp = client.get(BASE_URL, params={"symbol": symbol, "Size": PAGE_SIZE,
                                            "page": page}, timeout=60.0)
    except httpx.TimeoutException as exc:
        raise BlockedError(f"timeout {symbol} p{page}: {exc}") from exc
    if resp.status_code in (403, 429):
        raise BlockedError(f"{resp.status_code} {symbol} p{page}")
    resp.raise_for_status()
    return resp.json()


def _handle_block(limiter: pc.RateLimiter, tracker: pc.BlockTracker, what: str) -> None:
    n = tracker.record()
    limiter.set_rate(limiter.rate / 2)
    limiter.pause(pc.BLOCK_PAUSE)
    print(f"  BLOCK ({what}): pause {pc.BLOCK_PAUSE:.0f}s, rate -> {limiter.rate:.2f}/s ({n}/{pc.MAX_BLOCKS})", flush=True)
    if tracker.should_stop():
        limiter.stop()
        raise pc.StopRun(f"{pc.MAX_BLOCKS} blocks in {pc.BLOCK_WINDOW / 60:.0f} min")


def fetch_symbol(client: httpx.Client, symbol: str, limiter: pc.RateLimiter,
                 tracker: pc.BlockTracker) -> tuple[list[dict], int, int]:
    """All pages of one symbol; returns (rows, total_items, total_pages)."""
    def get_page(page: int) -> dict:
        for attempt in range(1, 5):
            try:
                return fetch_page(client, symbol, page, limiter)
            except pc.StopRun:
                raise
            except BlockedError as exc:
                _handle_block(limiter, tracker, str(exc))
            except Exception:  # noqa: BLE001 - transient 5xx/network
                if attempt == 4:
                    raise
                time.sleep(min(2 ** attempt, 30))
        raise RuntimeError("unreachable")

    rows, total, pages = parse_page(get_page(1))
    out = list(rows)
    for page in range(2, pages + 1):
        rows, _, _ = parse_page(get_page(page))
        out.extend(rows)
    return out, total, pages


def rows_to_frame(symbol: str, rows: list[dict], fetched_at: dt.datetime) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=RAW_SCHEMA)
    return pl.DataFrame(
        {"symbol": [symbol] * len(rows),
         "date": [dt.date.fromisoformat(r["date"][:10]) for r in rows],
         "open": [float(r["open"]) for r in rows],
         "high": [float(r["high"]) for r in rows],
         "low": [float(r["low"]) for r in rows],
         "close": [float(r["close"]) for r in rows],
         "volume": [int(r["volume"]) for r in rows],
         "turnover": [float(r["turnover"] or 0) for r in rows],
         "transactions": [int(r["transactions"] or 0) for r in rows],
         "change": [float(r["change"] or 0) for r in rows],
         "changePercent": [float(r["changePercent"] or 0) for r in rows],
         "averageTradedPrice": [float(r["averageTradedPrice"] or 0) for r in rows],
         "fiftyTwoWeekHigh": [float(r["fiftyTwoWeekHigh"] or 0) for r in rows],
         "fiftyTwoWeekLow": [float(r["fiftyTwoWeekLow"] or 0) for r in rows],
         "id": [int(r["id"]) for r in rows],
         "iconUrl": [r.get("iconUrl") for r in rows],
         "fetched_at": [fetched_at] * len(rows)},
        schema=RAW_SCHEMA,
    )


def run_all(symbols: list[str], workers: int, rate: float, rss_every: int = 10,
            rss_limit_mb: float = 800, client_factory=_client,
            refresh_before: dt.date | None = None) -> dict:
    done = pc.manifest_done_symbols(SOURCE, MANIFEST_SCHEMA, since=refresh_before)
    todo = [s for s in symbols if s not in done]
    print(f"sharehub_prices: {len(todo)} symbol(s) to fetch ({len(symbols) - len(todo)} skipped), "
          f"workers={workers}, rate={rate}/s", flush=True)
    limiter, tracker = pc.RateLimiter(rate), pc.BlockTracker()
    stats = {"done": 0, "partial": 0, "empty": 0, "failed": 0}
    exit_code = 0
    n = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {}
        pending = iter(todo)
        for _ in range(workers):
            try:
                sym = next(pending)
            except StopIteration:
                break
            futs[pool.submit(_one_with_store, sym, limiter, tracker, client_factory)] = sym
        while futs:
            ready, _ = concurrent.futures.wait(
                list(futs), return_when=concurrent.futures.FIRST_COMPLETED)
            for fut in ready:
                sym = futs.pop(fut)
                _, res = fut.result()
                # Manifest is appended only after the file is written (above).
                pc.append_manifest(
                    SOURCE,
                    {"symbol": sym, "rows": res.rows, "first_date": res.first_date,
                     "last_date": res.last_date, "status": res.status,
                     "error": res.error, "fetched_at": pc.utcnow()},
                    MANIFEST_SCHEMA)
                stats[res.status] = stats.get(res.status, 0) + 1
                n += 1
                if n % rss_every == 0:
                    print(f"  [rss] {n}: {pc.rss_mb():.0f} MB", flush=True)
                if pc.rss_mb() > rss_limit_mb:
                    print(f"  rss guard: {pc.rss_mb():.0f} MB > {rss_limit_mb:.0f} MB; exit 75", flush=True)
                    exit_code = pc.EXIT_RSS_GUARD
                    for f in futs:
                        f.cancel()
                    futs.clear()
                    break
                if limiter.stopped:
                    futs.clear()
                    break
                if sym in todo:
                    try:
                        nxt = next(pending)
                        futs[pool.submit(_one_with_store, nxt, limiter, tracker,
                                         client_factory)] = nxt
                    except StopIteration:
                        pass
            if exit_code:
                break
    print(f"sharehub_prices done: {stats} exit={exit_code}", flush=True)
    return {"stats": stats, "exit_code": exit_code, "rate": limiter.rate}


def _one_with_store(symbol: str, limiter, tracker,
                    client_factory) -> tuple[str, pc.SymbolResult]:
    """Fetch one symbol, write its file, release its rows immediately."""
    if not pc.mem_ok():
        limiter.stop()
        return symbol, pc.SymbolResult("failed", error="low memory, run stopped")
    client = client_factory()
    try:
        rows, total, _ = fetch_symbol(client, symbol, limiter, tracker)
        now = pc.utcnow()
        if total == 0 and not rows:
            res = pc.SymbolResult("empty")
            pc.write_price_file(SOURCE, symbol, rows_to_frame(symbol, [], now), TABLE)
        else:
            dates = [dt.date.fromisoformat(r["date"][:10]) for r in rows]
            status = "done" if len(rows) == total else "partial"
            err = None if status == "done" else f"count mismatch: rows={len(rows)} total={total}"
            pc.write_price_file(SOURCE, symbol, rows_to_frame(symbol, rows, now), TABLE)
            res = pc.SymbolResult(status, rows=len(rows), first_date=min(dates),
                                  last_date=max(dates), error=err)
        del rows  # release the symbol before the next one starts
        return symbol, res
    except pc.StopRun as exc:
        return symbol, pc.SymbolResult("failed", error=f"stopped: {exc}")
    except Exception as exc:  # noqa: BLE001
        return symbol, pc.SymbolResult("failed", error=f"{type(exc).__name__}: {exc}")
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.sharehub_prices")
    p.add_argument("--workers", type=int, default=2)
    p.add_argument("--rate", type=float, default=DEFAULT_RATE)
    p.add_argument("--rss-every", type=int, default=10)
    p.add_argument("--rss-limit-mb", type=float, default=800)
    p.add_argument("--symbols", nargs="*", default=None,
                   help="explicit symbol list (default: floorsheet union)")
    p.add_argument("--refresh-before", type=dt.date.fromisoformat, default=None,
                   help="refetch symbols last fetched before this date (UTC)")
    args = p.parse_args(argv)
    symbols = args.symbols or sorted(pc.floorsheet_symbols())
    out = run_all(symbols, args.workers, args.rate, args.rss_every, args.rss_limit_mb,
                  refresh_before=args.refresh_before)
    if out.get("exit_code") == pc.EXIT_RSS_GUARD:
        raise SystemExit(pc.EXIT_RSS_GUARD)


if __name__ == "__main__":
    main()
