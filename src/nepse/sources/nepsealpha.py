"""NepseAlpha search downloader (raw fundamentals; STEP6A).

One request per symbol against ``https://nepsealpha.com/search?q=<SYM>`` with
browser headers (Cloudflare). Parses the ``#nepse_app_content[data-page]``
Inertia JSON and stores the **whole props JSON** per symbol at
``data/raw/nepsealpha/company/<SYM>.json``, plus a manifest with fetched_at.
Raw only: never touches ``data/clean/`` or ingest_log.

    uv run python -m nepse.sources.nepsealpha --workers 1
"""
from __future__ import annotations

import argparse
import concurrent.futures
import html as html_lib
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402

from nepse import config  # noqa: E402
from nepse.sources import _prices_common as pc  # noqa: E402
from nepse.sources import yonepse  # noqa: E402

BASE_URL = "https://nepsealpha.com/search"
SOURCE = "nepsealpha"
TABLE = "company"
DEFAULT_RATE = 1.0
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")

MANIFEST_SCHEMA = pc.manifest_schema()

# 404 = the site has no page for this symbol (delisted/merged, promoter shares).
# That is "empty", not a failure (STEP6B): it must not be retried forever.
def _manifest_file() -> Path:
    """company_manifest.parquet (renamed from prices_manifest.parquet, 2026-09-24)."""
    path = Path(config.RAW_DIR) / SOURCE / "company_manifest.parquet"
    if not path.exists():
        legacy = Path(config.RAW_DIR) / SOURCE / "prices_manifest.parquet"
        if legacy.exists():
            os.replace(legacy, path)
    return path

_DATA_PAGE_RE = re.compile(r'id="nepse_app_content"[^>]*data-page="([^"]+)"', re.S)


class BlockedError(RuntimeError):
    """403/429: the site (Cloudflare) is refusing us — stop the run."""


def _client() -> httpx.Client:
    return httpx.Client(timeout=60.0, follow_redirects=True, headers={
        "User-Agent": UA, "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "en-US,en;q=0.9", "Referer": "https://nepsealpha.com/",
    })


def parse_props(html: str) -> dict:
    """Inertia props JSON from #nepse_app_content[data-page] (HTML-unescaped)."""
    m = _DATA_PAGE_RE.search(html)
    if not m:
        raise ValueError("no #nepse_app_content[data-page] in page")
    page = json.loads(html_lib.unescape(m.group(1)))
    props = page.get("props")
    if not isinstance(props, dict):
        raise ValueError(f"bad props: {type(props)}")
    return props


def quarter_count(props: dict) -> int:
    """Distinct quarters in quartesGrowths (entries are per metric, not per quarter)."""
    qg = props.get("quartesGrowths") or []
    return len({(e.get("fiscal_year"), e.get("quarter")) for e in qg})


def company_path(symbol: str) -> Path:
    return Path(config.RAW_DIR) / SOURCE / TABLE / f"{symbol}.json"


def store_props(symbol: str, props: dict) -> str:
    path = company_path(symbol)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(props, separators=(",", ":")))
    os.replace(tmp, path)
    return str(path)


def fetch_props(client: httpx.Client, symbol: str,
                limiter: pc.RateLimiter) -> tuple[dict | None, str | None]:
    limiter.wait()
    try:
        resp = client.get(BASE_URL, params={"q": symbol}, timeout=60.0)
    except httpx.TimeoutException as exc:
        raise BlockedError(f"timeout {symbol}: {exc}") from exc
    if resp.status_code in (403, 429):
        raise BlockedError(f"{resp.status_code} {symbol}")
    if resp.status_code == 404:
        return None, "404: no page for this symbol (delisted/merged/promoter)"
    resp.raise_for_status()
    props = parse_props(resp.text)
    if (props.get("symbol") or "").upper() != symbol.upper():
        return None, f"symbol mismatch: got {props.get('symbol')!r}"
    return props, None


def _handle_block(limiter, tracker, what: str) -> None:
    n = tracker.record()
    limiter.set_rate(limiter.rate / 2)
    limiter.pause(pc.BLOCK_PAUSE)
    print(f"  BLOCK ({what}): pause {pc.BLOCK_PAUSE:.0f}s, rate -> {limiter.rate:.2f}/s ({n}/{pc.MAX_BLOCKS})", flush=True)
    if tracker.should_stop():
        limiter.stop()
        raise pc.StopRun(f"{pc.MAX_BLOCKS} blocks in {pc.BLOCK_WINDOW / 60:.0f} min")


def _one_with_store(symbol: str, limiter, tracker, client_factory):
    if not pc.mem_ok():
        limiter.stop()
        return symbol, pc.SymbolResult("failed", error="low memory, run stopped")
    client = client_factory()
    try:
        props, err = None, None
        for attempt in range(1, 4):
            try:
                props, err = fetch_props(client, symbol, limiter)
                break
            except pc.StopRun:
                raise
            except BlockedError as exc:
                _handle_block(limiter, tracker, str(exc))
            except ValueError as exc:
                return symbol, pc.SymbolResult("empty", error=str(exc)[:200])
            except Exception:  # noqa: BLE001
                if attempt == 3:
                    raise
                time.sleep(2)
        if props is None:
            return symbol, pc.SymbolResult("empty", error=err)
        rows = quarter_count(props)
        store_props(symbol, props)
        del props
        return symbol, pc.SymbolResult("done", rows=rows)
    except pc.StopRun as exc:
        return symbol, pc.SymbolResult("failed", error=f"stopped: {exc}")
    except Exception as exc:  # noqa: BLE001
        return symbol, pc.SymbolResult("failed", error=f"{type(exc).__name__}: {exc}")
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass


def run_all(symbols: list[str], workers: int, rate: float = DEFAULT_RATE,
            rss_every: int = 10, rss_limit_mb: float = 800,
            client_factory=_client) -> dict:
    _manifest_file()  # rename prices_manifest.parquet -> company_manifest.parquet
    done = pc.manifest_done_symbols(SOURCE, MANIFEST_SCHEMA)
    todo = [s for s in symbols if s not in done]
    print(f"nepsealpha: {len(todo)} symbol(s) to fetch ({len(symbols) - len(todo)} skipped), "
          f"workers={workers}, rate={rate}/s", flush=True)
    limiter, tracker = pc.RateLimiter(rate), pc.BlockTracker()
    stats = {"done": 0, "partial": 0, "empty": 0, "failed": 0}
    exit_code, n = 0, 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs, pending = {}, iter(todo)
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
                pc.append_manifest(
                    SOURCE,
                    {"symbol": sym, "rows": res.rows, "first_date": None,
                     "last_date": None, "status": res.status, "error": res.error,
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
                    futs[pool.submit(_one_with_store, nxt, limiter, tracker,
                                     client_factory)] = nxt
                except StopIteration:
                    pass
            if exit_code:
                break
    print(f"nepsealpha done: {stats} exit={exit_code}", flush=True)
    return {"stats": stats, "exit_code": exit_code, "rate": limiter.rate}


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.nepsealpha")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--rate", type=float, default=DEFAULT_RATE)
    p.add_argument("--rss-every", type=int, default=10)
    p.add_argument("--rss-limit-mb", type=float, default=800)
    p.add_argument("--symbols", nargs="*", default=None)
    args = p.parse_args(argv)
    symbols = args.symbols or yonepse.symbol_universe()
    out = run_all(symbols, args.workers, args.rate, args.rss_every, args.rss_limit_mb)
    if out.get("exit_code") == pc.EXIT_RSS_GUARD:
        raise SystemExit(pc.EXIT_RSS_GUARD)


if __name__ == "__main__":
    main()
