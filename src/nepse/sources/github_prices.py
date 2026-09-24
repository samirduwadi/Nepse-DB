"""GitHub Aabishkar2/nepse-data downloader (raw prices; STEP5B backup).

One CSV per symbol, fetched at a **pinned commit SHA** (recorded in the
manifest) at ``data/raw/github_prices/prices/<SYM>.parquet`` plus
``data/raw/github_prices/prices_manifest.parquet``. Raw only: rows are kept
exactly as published, including known bad old rows (open outside
[low, high]) — the clean step flags them.

    uv run python -m nepse.sources.github_prices --sha <commit>
"""
from __future__ import annotations

import argparse
import concurrent.futures
import csv
import datetime as dt
import io
import os
import time
from concurrent.futures import ThreadPoolExecutor

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402

from nepse.sources import _prices_common as pc  # noqa: E402

REPO = "Aabishkar2/nepse-data"
API_TREE = "https://api.github.com/repos/Aabishkar2/nepse-data"
RAW_BASE = "https://raw.githubusercontent.com/Aabishkar2/nepse-data"
SOURCE = "github_prices"
TABLE = "prices"
DEFAULT_RATE = 5.0
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"

RAW_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "published_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "per_change": pl.Float64,
    "traded_quantity": pl.Float64,
    "traded_amount": pl.Float64,
    "status": pl.Float64,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}
MANIFEST_SCHEMA = pc.manifest_schema({"commit_sha": pl.String})


class BlockedError(RuntimeError):
    pass


def _client() -> httpx.Client:
    return httpx.Client(timeout=60.0, follow_redirects=True,
                        headers={"User-Agent": UA, "accept": "text/plain, */*"})


def head_sha(client: httpx.Client, ref: str = "main") -> str:
    """Resolve the commit SHA the raw files are pinned to."""
    resp = client.get(f"{API_TREE}/commits/{ref}", timeout=30.0)
    resp.raise_for_status()
    return resp.json()["sha"]


def list_symbols(client: httpx.Client, sha: str) -> list[str]:
    """Symbols the repo has a CSV for (from the pinned tree)."""
    resp = client.get(f"{API_TREE}/git/trees/{sha}", params={"recursive": "1"},
                      timeout=60.0)
    resp.raise_for_status()
    out = []
    for node in resp.json().get("tree", []):
        path = node.get("path", "")
        if path.startswith("data/company-wise/") and path.endswith(".csv"):
            out.append(path.rsplit("/", 1)[-1][:-4])
    return sorted(set(out))


def csv_url(symbol: str, sha: str) -> str:
    return f"{RAW_BASE}/{sha}/data/company-wise/{symbol}.csv"


def parse_csv(symbol: str, text: str, fetched_at: dt.datetime) -> pl.DataFrame:
    reader = csv.DictReader(io.StringIO(text))
    rows = []
    for r in reader:
        if not r.get("published_date"):
            continue
        rows.append(r)
    if not rows:
        return pl.DataFrame(schema=RAW_SCHEMA)

    def f(r, k):
        v = r.get(k)
        return float(v) if v not in (None, "", "nan") else None

    return pl.DataFrame(
        {"symbol": [symbol] * len(rows),
         "published_date": [dt.date.fromisoformat(r["published_date"][:10]) for r in rows],
         "open": [f(r, "open") for r in rows],
         "high": [f(r, "high") for r in rows],
         "low": [f(r, "low") for r in rows],
         "close": [f(r, "close") for r in rows],
         "per_change": [f(r, "per_change") for r in rows],
         "traded_quantity": [f(r, "traded_quantity") for r in rows],
         "traded_amount": [f(r, "traded_amount") for r in rows],
         "status": [f(r, "status") for r in rows],
         "fetched_at": [fetched_at] * len(rows)},
        schema=RAW_SCHEMA,
    )


def fetch_csv(client: httpx.Client, symbol: str, sha: str,
              limiter: pc.RateLimiter) -> str | None:
    """CSV text, or None when the repo has no file for the symbol."""
    limiter.wait()
    try:
        resp = client.get(csv_url(symbol, sha), timeout=60.0)
    except httpx.TimeoutException as exc:
        raise BlockedError(f"timeout {symbol}: {exc}") from exc
    if resp.status_code in (403, 429):
        raise BlockedError(f"{resp.status_code} {symbol}")
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.text


def _handle_block(limiter, tracker, what: str) -> None:
    n = tracker.record()
    limiter.set_rate(limiter.rate / 2)
    limiter.pause(pc.BLOCK_PAUSE)
    print(f"  BLOCK ({what}): pause {pc.BLOCK_PAUSE:.0f}s, rate -> {limiter.rate:.2f}/s ({n}/{pc.MAX_BLOCKS})", flush=True)
    if tracker.should_stop():
        limiter.stop()
        raise pc.StopRun(f"{pc.MAX_BLOCKS} blocks in {pc.BLOCK_WINDOW / 60:.0f} min")


def _one_with_store(symbol: str, sha: str, limiter, tracker,
                    client_factory) -> tuple[str, pc.SymbolResult]:
    if not pc.mem_ok():
        limiter.stop()
        return symbol, pc.SymbolResult("failed", error="low memory, run stopped")
    client = client_factory()
    try:
        text = None
        for attempt in range(1, 5):
            try:
                text = fetch_csv(client, symbol, sha, limiter)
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
        if text is None:
            pc.write_price_file(SOURCE, symbol, parse_csv(symbol, "", now), TABLE)
            return symbol, pc.SymbolResult("empty")
        frame = parse_csv(symbol, text, now)
        pc.write_price_file(SOURCE, symbol, frame, TABLE)
        if frame.is_empty():
            return symbol, pc.SymbolResult("empty")
        dates = frame["published_date"].to_list()
        return symbol, pc.SymbolResult("done", rows=frame.height,
                                       first_date=min(dates), last_date=max(dates))
    except pc.StopRun as exc:
        return symbol, pc.SymbolResult("failed", error=f"stopped: {exc}")
    except Exception as exc:  # noqa: BLE001
        return symbol, pc.SymbolResult("failed", error=f"{type(exc).__name__}: {exc}")
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass


def run_all(symbols: list[str], workers: int, rate: float, sha: str,
            rss_every: int = 10, rss_limit_mb: float = 800,
            client_factory=_client) -> dict:
    """Download CSVs at the pinned ``sha`` for every symbol."""
    done = pc.manifest_done_symbols(SOURCE, MANIFEST_SCHEMA)
    todo = [s for s in symbols if s not in done]
    print(f"github_prices: {len(todo)} symbol(s) to fetch ({len(symbols) - len(todo)} skipped), "
          f"workers={workers}, rate={rate}/s, sha={sha[:12]}", flush=True)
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
            futs[pool.submit(_one_with_store, sym, sha, limiter, tracker,
                             client_factory)] = sym
        while futs:
            ready, _ = concurrent.futures.wait(
                list(futs), return_when=concurrent.futures.FIRST_COMPLETED)
            for fut in ready:
                sym = futs.pop(fut)
                _, res = fut.result()
                pc.append_manifest(
                    SOURCE,
                    {"symbol": sym, "rows": res.rows, "first_date": res.first_date,
                     "last_date": res.last_date, "status": res.status,
                     "error": res.error, "commit_sha": sha,
                     "fetched_at": pc.utcnow()},
                    MANIFEST_SCHEMA)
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
                    nxt = next(pending)
                    futs[pool.submit(_one_with_store, nxt, sha, limiter, tracker,
                                     client_factory)] = nxt
                except StopIteration:
                    pass
            if exit_code:
                break
    print(f"github_prices done: {stats} exit={exit_code}", flush=True)
    return {"stats": stats, "exit_code": exit_code, "rate": limiter.rate, "sha": sha}


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.github_prices")
    p.add_argument("--workers", type=int, default=2)
    p.add_argument("--rate", type=float, default=DEFAULT_RATE)
    p.add_argument("--sha", default=None, help="pinned commit SHA (default: resolve main HEAD)")
    p.add_argument("--rss-every", type=int, default=10)
    p.add_argument("--rss-limit-mb", type=float, default=800)
    p.add_argument("--symbols", nargs="*", default=None)
    args = p.parse_args(argv)
    client = _client()
    try:
        sha = args.sha or head_sha(client)
    finally:
        client.close()
    symbols = args.symbols or sorted(pc.floorsheet_symbols())
    out = run_all(symbols, args.workers, args.rate, sha, args.rss_every,
                  args.rss_limit_mb)
    if out.get("exit_code") == pc.EXIT_RSS_GUARD:
        raise SystemExit(pc.EXIT_RSS_GUARD)


if __name__ == "__main__":
    main()
