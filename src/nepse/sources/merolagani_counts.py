"""Merolagani reported floorsheet totals (gap logging for viking days).

One request per day against ``Floorsheet.aspx`` with the date filter, reading
"of N records". I/O-bound, so threads (``--workers``, default 4): each thread
has its own httpx.Client and waits >=1.0 s between its own requests. Only the
main thread writes the cache, in batches of 25. On any 403/429/timeout the
concurrency halves (min 1). Results are cached in
``data/raw/merolagani/floorsheet_counts.parquet`` (trade_date PK,
n_expected null when the fetch failed), so runs resume.
"""
from __future__ import annotations

import concurrent.futures
import datetime as dt
import os
import re
import threading
import time

import httpx
import polars as pl
from bs4 import BeautifulSoup

from nepse import config, schema

TABLE = "merolagani"
# aichart.merolagani.com serves the same backend and stayed up during the
# 2026-09-24 main-domain outage; override with NEPSE_ML_URL if needed.
URL = os.environ.get("NEPSE_ML_URL", "https://aichart.merolagani.com/Floorsheet.aspx")
EVENT_TARGET = "ctl00$ContentPlaceHolder1$lbtnSearchFloorsheet"
DATE_FIELD = "ctl00$ContentPlaceHolder1$txtFloorsheetDateFilter"

COUNTS_SCHEMA = {
    "trade_date": pl.Date,
    "n_expected": pl.Int32,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
    "error": pl.String,
}

_N_RE = re.compile(r"of\s+([\d,]+)\s*records", re.IGNORECASE)


def _form_fields(html: str) -> dict[str, str]:
    """Every form input with a name (except submit/image); value defaults to ''."""
    soup = BeautifulSoup(html, "html.parser")
    fields = {}
    for tag in soup.select("form input"):
        name = tag.get("name")
        if not name or tag.get("type") in ("submit", "image"):
            continue
        fields[name] = tag.get("value", "")
    return fields


def parse_n(html: str) -> int | None:
    """Reported total N from a floorsheet result page, else None."""
    text = re.sub(r"<[^>]+>", " ", html)
    text = re.sub(r"\s+", " ", text)
    m = _N_RE.search(text)
    return int(m.group(1).replace(",", "")) if m else None


def fetch_day(day: dt.date, client: httpx.Client) -> tuple[int | None, str | None]:
    """GET the form, POST the date filter. Returns (N, error); N None on failure."""
    last: str | None = None
    for attempt in range(3):
        try:
            get = client.get(URL, timeout=40)
            get.raise_for_status()
            form = _form_fields(get.text)
            form["__EVENTTARGET"] = EVENT_TARGET
            form[DATE_FIELD] = day.strftime("%m/%d/%Y")
            post = client.post(URL, data=form, timeout=60)
            post.raise_for_status()
            n = parse_n(post.text)
            if n is None:
                return None, "N not found in page"
            return n, None
        except httpx.HTTPStatusError as e:
            last = f"HTTP {e.response.status_code}"
        except Exception as e:  # noqa: BLE001 - recorded per day, run continues
            last = f"{type(e).__name__}: {e}"
        time.sleep(2 * (attempt + 1))
    return None, last


def read_cache() -> pl.DataFrame:
    path = config.ML_COUNTS_PATH
    if not path.exists():
        return pl.DataFrame(schema=COUNTS_SCHEMA)
    return pl.read_parquet(path)


def cached_days() -> set[dt.date]:
    cache = read_cache()
    return set(cache.get_column("trade_date").to_list()) if not cache.is_empty() else set()


def expected_for() -> dict[dt.date, int | None]:
    """trade_date -> n_expected (None when the fetch failed)."""
    cache = read_cache()
    if cache.is_empty():
        return {}
    return dict(zip(cache.get_column("trade_date").to_list(), cache.get_column("n_expected").to_list()))


def cached_error(day: dt.date) -> str | None:
    """The recorded fetch error for a day, if any."""
    cache = read_cache()
    if cache.is_empty():
        return None
    row = cache.filter(pl.col("trade_date") == day).get_column("error").to_list()
    return row[0] if row else None


def append(day: dt.date, n: int | None, error: str | None = None) -> None:
    row = pl.DataFrame(
        {
            "trade_date": [day],
            "n_expected": [n],
            "fetched_at": [schema.utcnow()],
            "error": [error],
        }
    ).cast(COUNTS_SCHEMA)  # type: ignore[arg-type]
    path = config.ML_COUNTS_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        row = pl.concat([pl.read_parquet(path), row], how="diagonal").unique(
            subset=["trade_date"], keep="last"
        )
    row.write_parquet(str(path) + ".tmp")
    import os

    os.replace(str(path) + ".tmp", path)


def append_many(rows: list[tuple[dt.date, int | None, str | None]]) -> None:
    """Append a batch of (day, n, error) to the cache with one atomic write."""
    if not rows:
        return
    batch = pl.DataFrame(
        {
            "trade_date": [d for d, _, _ in rows],
            "n_expected": [n for _, n, _ in rows],
            "fetched_at": [schema.utcnow()] * len(rows),
            "error": [e for _, _, e in rows],
        }
    ).cast(COUNTS_SCHEMA)  # type: ignore[arg-type]
    path = config.ML_COUNTS_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        batch = pl.concat([pl.read_parquet(path), batch], how="diagonal").unique(
            subset=["trade_date"], keep="last"
        )
    tmp = str(path) + ".tmp"
    batch.write_parquet(tmp)
    import os

    os.replace(tmp, path)


def fetch_counts(days: list[dt.date], *, workers: int = 4) -> dict[str, int]:
    """Fetch N for days missing from the cache. Returns {ok, failed} counts.

    Thread pool (I/O-bound): each thread owns one httpx.Client and waits
    >=1.0 s between its own requests. Only this (main) thread writes the
    cache, flushed every 25 results. Adaptive safety: any 403/429/timeout
    halves concurrency (min 1). Circuit breaker: aborts with RuntimeError if
    the first 5 completions fail or any 10 in a row fail.
    """
    have = cached_days()
    todo = [d for d in days if d not in have]
    stats = {"ok": 0, "failed": 0}
    if not todo:
        print("counts: cache complete, nothing to fetch")
        return stats
    workers = max(1, workers)
    print(f"counts: {len(todo)} day(s) to fetch (workers={workers})")
    start = time.monotonic()
    local = threading.local()
    clients: list[httpx.Client] = []
    clients_lock = threading.Lock()

    def get_client() -> httpx.Client:
        client = getattr(local, "client", None)
        if client is None:
            client = local.client = httpx.Client(
                headers={"User-Agent": "Mozilla/5.0"}, follow_redirects=True
            )
            with clients_lock:
                clients.append(client)
        return client

    def work(day: dt.date) -> tuple[dt.date, int | None, str | None]:
        try:
            wait = 1.0 - (time.monotonic() - getattr(local, "last", 0.0))
            if wait > 0:
                time.sleep(wait)
            local.last = time.monotonic()
            n, error = fetch_day(day, get_client())
            return day, n, error
        except Exception as e:  # noqa: BLE001 - recorded, run continues
            return day, None, f"{type(e).__name__}: {e}"

    cap = workers
    batch: list[tuple[dt.date, int | None, str | None]] = []
    streak = 0
    completed = 0

    def flush() -> None:
        append_many(batch)
        batch.clear()

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            pending = iter(todo)
            futures: dict[concurrent.futures.Future, dt.date] = {}

            def pump() -> None:
                while len(futures) < cap:
                    try:
                        day = next(pending)
                    except StopIteration:
                        return
                    futures[pool.submit(work, day)] = day

            pump()
            while futures:
                for fut in concurrent.futures.as_completed(list(futures)):
                    day = futures.pop(fut)
                    _, n, error = fut.result()
                    completed += 1
                    batch.append((day, n, error))
                    if n is None:
                        stats["failed"] += 1
                        streak += 1
                        print(f"  {day}: FAILED ({error})", flush=True)
                        if is_throttle_error(error) and cap > 1:
                            cap = max(1, cap // 2)
                            print(f"  throttled; halving workers to {cap}", flush=True)
                    else:
                        stats["ok"] += 1
                        streak = 0
                    if len(batch) >= 25:
                        flush()
                    if (completed == 5 and stats["ok"] == 0) or streak >= 10:
                        raise RuntimeError(
                            f"circuit breaker: {stats['failed']} failures "
                            f"(streak={streak}); last error: {error}; aborting"
                        )
                    if completed % 50 == 0 or completed == len(todo):
                        print(
                            f"  {completed}/{len(todo)} "
                            f"(ok={stats['ok']} failed={stats['failed']} cap={cap})",
                            flush=True,
                        )
                    pump()
    finally:
        flush()
        for client in clients:
            client.close()
    elapsed = time.monotonic() - start
    print(
        f"counts done: ok={stats['ok']} failed={stats['failed']} "
        f"in {elapsed:.0f}s = {completed / elapsed * 60:.1f} days/min"
    )
    return stats


def is_throttle_error(error: str | None) -> bool:
    """True for back-off signals: 403/429/timeouts/connection errors."""
    return error is not None and any(
        mark in error for mark in ("403", "429", "Timeout", "Connect", "PoolTimeout")
    )
