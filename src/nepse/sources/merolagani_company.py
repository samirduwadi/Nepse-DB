"""Merolagani CompanyDetail downloader (raw fundamentals; STEP6A).

One GET plus ASP.NET tab postbacks per symbol against
``https://aichart.merolagani.com/CompanyDetail.aspx?symbol=<SYM>``, storing
the raw HTML per symbol and tab at
``data/raw/merolagani/company/<SYM>/<tab>.html``. Raw only: never touches
``data/clean/`` or ingest_log.

    uv run python -m nepse.sources.merolagani_company --workers 4

Bonus-share history with book-close dates is NOT published on this route
(``bonus-panel`` is empty for every symbol we checked; the dividend panel
carries a single total % by fiscal year, with no split and no book close).
What we can keep is everything the page shows — the panels are stored raw.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402

from nepse import config  # noqa: E402
from nepse.sources import _prices_common as pc  # noqa: E402
from nepse.sources import yonepse  # noqa: E402

URL = "https://aichart.merolagani.com/CompanyDetail.aspx"
SOURCE = "merolagani_company"
TABLE = "company"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"

PREFIX = "ctl00$ContentPlaceHolder1$CompanyDetail1$"
# The site spells it "Quaterly" — the typo is literal and load-bearing.
TABS = {
    "dividend": f"{PREFIX}lnkDividendTab",
    "announcement": f"{PREFIX}lnkAnnouncementTab",
    "quarterly": f"{PREFIX}lnkQuaterlyTab",
}

MANIFEST_SCHEMA = pc.manifest_schema({"tabs": pl.String})


class BlockedError(RuntimeError):
    pass


def _client() -> httpx.Client:
    return httpx.Client(timeout=60.0, follow_redirects=True,
                        headers={"User-Agent": UA})


def form_fields(html: str) -> dict[str, str]:
    """Every form input with a name (except submit/image); value defaults ''."""
    soup = BeautifulSoup(html, "html.parser")
    out = {}
    for tag in soup.select("form input"):
        name = tag.get("name")
        if not name or tag.get("type") in ("submit", "image"):
            continue
        out[name] = tag.get("value", "")
    return out


def tab_postback_form(html: str, event_target: str) -> dict[str, str]:
    form = form_fields(html)
    form["__EVENTTARGET"] = event_target
    form["__EVENTARGUMENT"] = ""
    return form


# ------------------------------------------------------------- mini parsers
# (used by the merge step and by the tests; the downloader stores raw HTML)

def parse_snapshot(html: str) -> dict[str, str]:
    """table#accordion th/td pairs (EPS, P/E Ratio, Book Value, PBV, %...).

    Only the accordion's own rows: nested panel tables (dividend/bonus/right
    lists live inside it) are skipped.
    """
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id="accordion")
    out: dict[str, str] = {}
    if table is None:
        return out
    # each key/value pair is its own <tbody> > <tr> on this page
    for section in table.find_all("tbody"):
        row = section.find("tr", recursive=False)
        if row is None:
            continue
        cells = row.find_all(["th", "td"], recursive=False)
        if len(cells) < 2 or cells[0].find("table") is not None:
            continue
        key = cells[0].get_text(" ", strip=True).split("(")[0].strip()
        val = cells[1].get_text(" ", strip=True)
        if key and key not in out:
            out[key] = val
    return out


def parse_company_info(html: str) -> dict[str, str]:
    """Symbol/Company Name/Sector/Listed Shares/Paidup Value/Total Paidup Value."""
    soup = BeautifulSoup(html, "html.parser")
    want = {"Symbol", "Company Name", "Sector", "Listed Shares", "Paidup Value",
            "Total Paidup Value", "Shares Outstanding"}
    for table in soup.find_all("table"):
        out: dict[str, str] = {}
        for tr in table.find_all("tr"):
            cells = tr.find_all(["th", "td"])
            if len(cells) == 2:
                k = cells[0].get_text(" ", strip=True)
                if k in want:
                    out[k] = cells[1].get_text(" ", strip=True)
        if {"Symbol", "Sector"} <= set(out) or ("Listed Shares" in out and "Sector" in out):
            if out:
                return out
    return out if out else {}


def _panel_rows(html: str, panel: str) -> list[list[str]]:
    soup = BeautifulSoup(html, "html.parser")
    row = soup.find("tr", id=panel)
    if row is None:
        return []
    out = []
    for tr in row.find_all("tr"):
        tds = [td.get_text(" ", strip=True) for td in tr.find_all("td")]
        if tds:
            out.append(tds)
    return out


def parse_panel(html: str, panel: str) -> list[tuple[str, str]]:
    """[(value, '082-083'), ...] from one panel row; dups kept (seq per SCHEMA)."""
    out = []
    for tds in _panel_rows(html, panel):
        cells = [c for c in tds if c and not c.rstrip(".").isdigit()]
        if len(cells) >= 2:
            fy = re.search(r"(\d{3}-\d{3})", cells[-1])
            out.append((cells[0], fy.group(1) if fy else ""))
    return out


def parse_dividend_panel(html: str) -> list[tuple[str, str]]:
    """[(total_pct, '082-083'), ...] from #dividend-panel."""
    return parse_panel(html, "dividend-panel")


def parse_bonus_panel(html: str) -> list[tuple[str, str]]:
    """[(value, '080-081'), ...] from #bonus-panel — empty on this route."""
    return parse_panel(html, "bonus-panel")


def parse_right_panel(html: str) -> list[tuple[str, str]]:
    return parse_panel(html, "right-panel")


# ----------------------------------------------------------------- fetch

def company_dir(symbol: str) -> Path:
    return Path(config.RAW_DIR) / SOURCE / TABLE / symbol


def store_tab(symbol: str, tab: str, html: str) -> str:
    d = company_dir(symbol)
    d.mkdir(parents=True, exist_ok=True)
    path = d / f"{tab}.html"
    tmp = str(path) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(html)
    os.replace(tmp, path)
    return str(path)


def _one_with_store(symbol: str, limiter, tracker, client_factory, tabs=TABS):
    if not pc.mem_ok():
        limiter.stop()
        return symbol, pc.SymbolResult("failed", error="low memory, run stopped")
    client = client_factory()
    written = []
    try:
        limiter.wait()
        try:
            resp = client.get(URL, params={"symbol": symbol}, timeout=60.0)
        except httpx.TimeoutException as exc:
            raise BlockedError(f"timeout {symbol}: {exc}") from exc
        if resp.status_code in (403, 429):
            raise BlockedError(f"{resp.status_code} {symbol}")
        resp.raise_for_status()
        if f"symbol={symbol}" not in str(resp.url) and symbol.lower() not in resp.text.lower():
            return symbol, pc.SymbolResult("empty", error="symbol not on page")
        written.append(store_tab(symbol, "page", resp.text))
        html = resp.text
        for tab, target in tabs.items():
            time.sleep(1.0)  # ~1 s between this worker's requests
            limiter.wait()
            try:
                post = client.post(URL, params={"symbol": symbol},
                                   data=tab_postback_form(html, target), timeout=60.0)
            except httpx.TimeoutException as exc:
                raise BlockedError(f"timeout {symbol} {tab}: {exc}") from exc
            if post.status_code in (403, 429):
                raise BlockedError(f"{post.status_code} {symbol} {tab}")
            post.raise_for_status()
            written.append(store_tab(symbol, tab, post.text))
        del html
        return symbol, pc.SymbolResult("done", rows=len(written))
    except pc.StopRun as exc:
        return symbol, pc.SymbolResult("failed", error=f"stopped: {exc}")
    except BlockedError as exc:
        _handle_block(limiter, tracker, str(exc))
        return symbol, pc.SymbolResult("failed", error=f"blocked: {exc}")
    except Exception as exc:  # noqa: BLE001
        return symbol, pc.SymbolResult("failed", error=f"{type(exc).__name__}: {exc}")
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass


def _handle_block(limiter, tracker, what: str) -> None:
    n = tracker.record()
    limiter.set_rate(limiter.rate / 2)
    limiter.pause(pc.BLOCK_PAUSE)
    print(f"  BLOCK ({what}): pause {pc.BLOCK_PAUSE:.0f}s, rate -> {limiter.rate:.2f}/s ({n}/{pc.MAX_BLOCKS})", flush=True)
    if tracker.should_stop():
        limiter.stop()
        raise pc.StopRun(f"{pc.MAX_BLOCKS} blocks in {pc.BLOCK_WINDOW / 60:.0f} min")


def run_all(symbols: list[str], workers: int, rate: float = 4.0,
            rss_every: int = 10, rss_limit_mb: float = 800,
            client_factory=_client, refresh_before: dt.date | None = None) -> dict:
    if workers > 4:
        print("merolagani_company: capping workers at 4 (site protection)", flush=True)
        workers = 4
    done = pc.manifest_done_symbols(SOURCE, MANIFEST_SCHEMA, since=refresh_before)
    todo = [s for s in symbols if s not in done]
    print(f"merolagani_company: {len(todo)} symbol(s) to fetch "
          f"({len(symbols) - len(todo)} skipped), workers={workers}, rate={rate}/s", flush=True)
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
                     "tabs": ",".join(TABS) if res.status == "done" else "",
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
    print(f"merolagani_company done: {stats} exit={exit_code}", flush=True)
    return {"stats": stats, "exit_code": exit_code, "rate": limiter.rate}


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.merolagani_company")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--rate", type=float, default=4.0)
    p.add_argument("--rss-every", type=int, default=10)
    p.add_argument("--rss-limit-mb", type=float, default=800)
    p.add_argument("--symbols", nargs="*", default=None)
    p.add_argument("--refresh-before", type=dt.date.fromisoformat, default=None,
                   help="refetch symbols last fetched before this date (YYYY-MM-DD)")
    args = p.parse_args(argv)
    symbols = args.symbols or yonepse.symbol_universe()
    out = run_all(symbols, args.workers, args.rate, args.rss_every, args.rss_limit_mb,
                  refresh_before=args.refresh_before)
    if out.get("exit_code") == pc.EXIT_RSS_GUARD:
        raise SystemExit(pc.EXIT_RSS_GUARD)


if __name__ == "__main__":
    main()
