"""nepsetrading.com floorsheet scraper (raw only, STEP4J).

Range 2024-09-02 -> 2024-12-31 (history starts 2024-09-02; used for the
2024 trade_time backfill and cross-check). One raw file per day at
``data/raw/nepsetrading/floorsheet/<YYYY-MM-DD>.parquet`` plus an own
manifest at ``data/raw/nepsetrading/manifest.parquet``. Never touches
``data/clean/`` or ``ingest_log``; the builder merges later.

Runnable as::

    uv run python -m nepse.sources.nepsetrading --from 2024-09-02 --to 2024-12-31 --workers 2

Only reuses ``config``/``storage`` helpers read-only. Writes are atomic
(temp file + rename) via :func:`nepse.storage.write_raw`.

API notes: pages are 0-based, ``page_size`` capped at 2000; no cookies or
login. The top-level ``date`` echoes *today*, so the requested date is
verified via the ``contract`` prefix (YYYYMMDD) on every row. A day with
no trades returns ``total: 0`` with empty ``trades``.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import math
import os
import subprocess
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402

from nepse import config, storage  # noqa: E402

try:
    pl.thread_pool_size(int(os.environ.get("POLARS_MAX_THREADS", "2")))
except Exception:  # pragma: no cover - old polars without the knob
    pass

BASE_URL = "https://nepsetrading.com/api/chart-data"
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"
)
REFERER = "https://nepsetrading.com/floorsheet"
PAGE_SIZE = 2000
SOURCE = "nepsetrading"
TABLE = "floorsheet"
HISTORY_START = "2024-09-02"
TIMEOUT = 60.0
BLOCK_PAUSE = 60.0
BLOCK_WINDOW = 600.0
MAX_BLOCKS = 3
MIN_FREE_MB = 1500
DEFAULT_RATE = 8.0
AMOUNT_TOL = 1.0

RAW_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "contract": pl.String,
    "dir": pl.String,
    "ts": pl.Datetime(time_unit="us", time_zone="UTC"),
    "rate": pl.Float64,
    "qty": pl.Int64,
    "amt": pl.Float64,
    "buyer": pl.String,
    "seller": pl.String,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}
RAW_COLUMNS = list(RAW_SCHEMA)

MANIFEST_SCHEMA: dict[str, pl.DataType] = {
    "date": pl.String,
    "rows": pl.Int64,
    "last_page": pl.Int32,
    "status": pl.String,  # done/partial/failed/empty
    "error": pl.String,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}


class BlockedError(RuntimeError):
    """The host refused us (403/429 even after backing off). Slow down."""


class StopRun(RuntimeError):
    """Too many blocks (or low memory): abort the whole run."""


@dataclass
class DayResult:
    status: str  # done/partial/failed/empty
    rows: list[dict] = field(default_factory=list)
    last_page: int = 0
    total_amount: float = 0.0
    error: str | None = None


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _manifest_path() -> Path:
    return Path(config.RAW_DIR) / SOURCE / "manifest.parquet"


def _day_prefix(date_key: str) -> str:
    return date_key.replace("-", "")


def _inner_path(date_key: str, page: int) -> str:
    return (f"/floorsheet/day?symbol=NEPSE&page={page}"
            f"&page_size={PAGE_SIZE}&date={date_key}")


def num_pages(total: int) -> int:
    return math.ceil(total / PAGE_SIZE) if total else 0


# ---------------------------------------------------------------- parsing

def parse_page(payload: dict) -> tuple[list[dict], int, float]:
    """Split one API response into (rows, total, totalAmount).

    The top-level ``date`` is ignored: it echoes today, not the requested date.
    """
    try:
        rows, total = payload["trades"], payload["total"]
        total_amount = payload.get("totalAmount", 0.0) or 0.0
    except (KeyError, TypeError) as exc:
        raise ValueError(f"bad payload shape: {exc}") from exc
    if not isinstance(rows, list) or not isinstance(total, int):
        raise ValueError(
            f"bad payload types: trades={type(rows)}, total={type(total)}")
    for row in rows:
        if not isinstance(row, dict) or "contract" not in row:
            raise ValueError(f"bad row shape: {row!r}")
    return rows, total, float(total_amount)


def validate_day(rows: list[dict], total: int, total_amount: float,
                 date_key: str) -> tuple[bool, int, str | None]:
    """Return (ok, unique_count, reason). Unique contracts must equal total,
    sum(amt) must match totalAmount within ±1, and every row's contract
    prefix must equal the requested date."""
    prefix = _day_prefix(date_key)
    unique = len({str(r.get("contract")) for r in rows})
    if unique != total:
        return False, unique, f"count mismatch: unique={unique} total={total}"
    bad_dates = {str(r.get("contract", ""))[:8] for r in rows
                 if str(r.get("contract", ""))[:8] != prefix}
    if bad_dates:
        return False, unique, f"wrong contract-date rows: {sorted(bad_dates)}"
    try:
        amt_sum = sum(float(r.get("amt") or 0.0) for r in rows)
    except (TypeError, ValueError):
        return False, unique, "non-numeric amt in rows"
    if abs(amt_sum - total_amount) > AMOUNT_TOL:
        return False, unique, (
            f"amount mismatch: sum(amt)={amt_sum:.2f} totalAmount={total_amount:.2f}")
    return True, unique, None


# ------------------------------------------------------------- rate limit

class RateLimiter:
    """Global token bucket shared by all workers. Thread-safe."""

    def __init__(self, rate: float) -> None:
        self.rate = rate
        self._cond = threading.Condition()
        self._tokens = 1.0
        self._last = time.monotonic()
        self.pause_until = 0.0
        self.stopped = False

    def _capacity(self) -> float:
        return max(1.0, self.rate)

    def set_rate(self, rate: float) -> None:
        with self._cond:
            self.rate = max(0.25, rate)
            self._tokens = min(self._tokens, self._capacity())
            self._cond.notify_all()

    def pause(self, seconds: float) -> None:
        with self._cond:
            self.pause_until = max(self.pause_until, time.monotonic() + seconds)
            self._cond.notify_all()

    def stop(self) -> None:
        with self._cond:
            self.stopped = True
            self._cond.notify_all()

    def wait(self) -> None:
        with self._cond:
            while True:
                if self.stopped:
                    raise StopRun("run stopped")
                now = time.monotonic()
                if now < self.pause_until:
                    self._cond.wait(timeout=self.pause_until - now)
                    continue
                elapsed = now - self._last
                self._tokens = min(self._capacity(), self._tokens + elapsed * self.rate)
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                self._cond.wait(timeout=(1.0 - self._tokens) / self.rate)


class BlockTracker:
    """Three blocks inside 10 minutes -> stop the run."""

    def __init__(self, max_blocks: int = MAX_BLOCKS, window: float = BLOCK_WINDOW) -> None:
        self.max_blocks = max_blocks
        self.window = window
        self._lock = threading.Lock()
        self._blocks: list[float] = []

    def record(self) -> int:
        now = time.monotonic()
        with self._lock:
            self._blocks.append(now)
            self._blocks = [b for b in self._blocks if now - b <= self.window]
            return len(self._blocks)

    def should_stop(self) -> bool:
        now = time.monotonic()
        with self._lock:
            self._blocks = [b for b in self._blocks if now - b <= self.window]
            return len(self._blocks) >= self.max_blocks

    def count(self) -> int:
        now = time.monotonic()
        with self._lock:
            self._blocks = [b for b in self._blocks if now - b <= self.window]
            return len(self._blocks)


_BLOCK_LOCK = threading.Lock()


def _handle_block(limiter: RateLimiter, tracker: BlockTracker, what: str) -> None:
    """Pause 60 s, halve the rate; stop the run on 3 blocks in 10 minutes."""
    with _BLOCK_LOCK:
        n = tracker.record()
        limiter.set_rate(limiter.rate / 2)
        limiter.pause(BLOCK_PAUSE)
        print(f"  BLOCK ({what}): pause {BLOCK_PAUSE:.0f}s, rate -> {limiter.rate:.2f}/s ({n}/{MAX_BLOCKS})", flush=True)
        if tracker.should_stop():
            limiter.stop()
            raise StopRun(f"{MAX_BLOCKS} blocks in {BLOCK_WINDOW / 60:.0f} min ({what})")


# ----------------------------------------------------------------- fetch

def _real_client() -> httpx.Client:
    return httpx.Client(
        timeout=TIMEOUT,
        headers={"User-Agent": BROWSER_UA, "Referer": REFERER,
                 "accept": "application/json"},
    )


def fetch_page(client: httpx.Client, date_key: str, page: int,
               limiter: RateLimiter, timeout: float = TIMEOUT) -> dict:
    """One GET (pages are 0-based); 403/429/timeout raise BlockedError,
    5xx raise HTTPStatusError."""
    limiter.wait()
    try:
        resp = client.get(BASE_URL, params={"path": _inner_path(date_key, page)},
                          timeout=timeout)
    except httpx.TimeoutException as exc:
        raise BlockedError(f"timeout {date_key} p{page}: {exc}") from exc
    if resp.status_code in (403, 429):
        raise BlockedError(f"{resp.status_code} {date_key} p{page}")
    resp.raise_for_status()
    return resp.json()


def fetch_day(client: httpx.Client, date_key: str, limiter: RateLimiter,
              tracker: BlockTracker, page_workers: int = 4,
              max_attempts: int = 4) -> DayResult:
    """Fetch every page of one day (0-based); pages 1..N concurrently.
    Retries missing pages; a count/amount mismatch, a wrong-date row, or an
    unfetched page marks the day partial."""

    def get_page(page: int) -> dict:
        backoff = 2.0
        for attempt in range(1, max_attempts + 1):
            try:
                return fetch_page(client, date_key, page, limiter)
            except StopRun:
                raise
            except BlockedError as exc:
                _handle_block(limiter, tracker, str(exc))
            except httpx.HTTPStatusError:
                time.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
            except (httpx.NetworkError, ValueError) as exc:
                if attempt == max_attempts:
                    raise RuntimeError(f"{date_key} p{page}: {exc}") from exc
                time.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
        raise RuntimeError(f"{date_key} p{page}: attempts exhausted")

    try:
        first, total, total_amount = parse_page(get_page(0))
    except StopRun:
        raise
    except Exception as exc:  # noqa: BLE001 - one bad day must not kill the run
        return DayResult(status="failed", last_page=0, error=f"{type(exc).__name__}: {exc}")

    if total == 0:
        return DayResult(status="empty", last_page=0)

    npages = num_pages(total)
    pages: dict[int, list[dict]] = {0: first}
    failed: dict[int, str] = {}
    if npages > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=page_workers) as pool:
            futs = {pool.submit(get_page, p): p for p in range(1, npages)}
            for fut in concurrent.futures.as_completed(futs):
                p = futs[fut]
                try:
                    rows, _, _ = parse_page(fut.result())
                    pages[p] = rows
                except StopRun:
                    pool.shutdown(wait=False, cancel_futures=True)
                    raise
                except Exception as exc:  # noqa: BLE001
                    failed[p] = f"{type(exc).__name__}: {exc}"

    if failed:
        rows = [r for p in sorted(pages) for r in pages[p]]
        return DayResult(status="partial", rows=rows, last_page=npages,
                         total_amount=total_amount,
                         error=f"missing pages {sorted(failed)}")
    rows = [r for p in sorted(pages) for r in pages[p]]
    ok, unique, reason = validate_day(rows, total, total_amount, date_key)
    if ok:
        return DayResult(status="done", rows=rows, last_page=npages,
                         total_amount=total_amount)
    return DayResult(status="partial", rows=rows, last_page=npages,
                     total_amount=total_amount, error=reason)


# ----------------------------------------------------------------- store

def _as_utc(value: object) -> dt.datetime | None:
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value if value.tzinfo else value.replace(tzinfo=dt.timezone.utc)
    try:
        parsed = dt.datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)


def rows_to_frame(rows: list[dict], fetched_at: dt.datetime) -> pl.DataFrame:
    """Values exactly as received, plus ``fetched_at``."""
    if not rows:
        return pl.DataFrame(schema=RAW_SCHEMA)
    return pl.DataFrame(
        {
            "symbol": [r.get("symbol") for r in rows],
            "contract": [str(r.get("contract")) for r in rows],
            "dir": [None if r.get("dir") is None else str(r.get("dir")) for r in rows],
            "ts": [_as_utc(r.get("ts")) for r in rows],
            "rate": [float(r["rate"]) for r in rows],
            "qty": [int(r["qty"]) for r in rows],
            "amt": [float(r["amt"]) for r in rows],
            "buyer": [str(r.get("buyer")) for r in rows],
            "seller": [str(r.get("seller")) for r in rows],
            "fetched_at": [fetched_at] * len(rows),
        },
        schema=RAW_SCHEMA,
    )


def write_day(date_key: str, frame: pl.DataFrame) -> str:
    return storage.write_raw(frame, SOURCE, TABLE, date_key)


def read_manifest() -> pl.DataFrame:
    path = _manifest_path()
    if not path.exists():
        return pl.DataFrame(schema=MANIFEST_SCHEMA)
    return pl.read_parquet(path)


def append_manifest(date_key: str, rows: int, last_page: int,
                    status: str, error: str | None, fetched_at: dt.datetime) -> None:
    row = pl.DataFrame(
        {"date": [date_key], "rows": [rows], "last_page": [last_page],
         "status": [status], "error": [error], "fetched_at": [fetched_at]},
        schema=MANIFEST_SCHEMA,
    )
    cur = read_manifest()
    # One row per date: a re-fetch overwrites the old row.
    cur = cur.filter(pl.col("date") != date_key) if not cur.is_empty() else cur
    storage._atomic_write(pl.concat([cur, row], how="diagonal"), _manifest_path())


def manifest_done_dates() -> set[str]:
    m = read_manifest()
    if m.is_empty():
        return set()
    return set(m.filter(pl.col("status").is_in(["done", "empty"]))["date"].to_list())


EXIT_RSS_GUARD = 75


def rss_mb() -> float:
    """Own RSS in MB from /proc; 0.0 when unreadable (non-Linux)."""
    try:
        with open("/proc/self/status") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except Exception:  # noqa: BLE001
        pass
    return 0.0


def mem_ok(min_mb: int = MIN_FREE_MB) -> bool:
    """Stop the run if free memory drops below 1.5 GB."""
    try:
        out = subprocess.run(["free", "-m"], capture_output=True, text=True, timeout=10).stdout
        for line in out.splitlines():
            if line.startswith("Mem:"):
                avail = int(line.split()[6])
                return avail >= min_mb
    except Exception:  # pragma: no cover - free missing; don't block the run
        return True
    return True


def date_range(from_date: str, to_date: str) -> list[str]:
    start, end = dt.date.fromisoformat(from_date), dt.date.fromisoformat(to_date)
    out, day = [], start
    while day <= end:
        out.append(day.isoformat())
        day += dt.timedelta(days=1)
    return out


# ------------------------------------------------------------------- run

def _gap_str(gap: float | None) -> str:
    return f" gap={gap * 100:.1f}%" if gap is not None else " gap=n/a"


def _fetch_one_day(date_key: str, limiter: RateLimiter, tracker: BlockTracker,
                   page_workers: int, client_factory) -> tuple[str, DayResult]:
    if not mem_ok():
        limiter.stop()
        return date_key, DayResult(status="failed", error="low memory, run stopped")
    client = client_factory()
    try:
        return date_key, fetch_day(client, date_key, limiter, tracker, page_workers)
    except StopRun as exc:
        return date_key, DayResult(status="failed", error=f"stopped: {exc}")
    except Exception as exc:  # noqa: BLE001
        return date_key, DayResult(status="failed", error=f"{type(exc).__name__}: {exc}")
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass


def read_counts_n() -> dict[str, int]:
    """Merolagani reported N per day: YYYY-MM-DD -> n_expected (N>0 only)."""
    path = Path(config.ML_COUNTS_PATH)
    if not path.exists():
        return {}
    df = pl.read_parquet(path)
    if df.is_empty():
        return {}
    return dict(
        df.filter(pl.col("n_expected") > 0)
        .select(pl.col("trade_date").cast(pl.String).alias("date"), "n_expected")
        .iter_rows()
    )


def read_viking_gaps() -> dict[str, tuple[int, int | None]]:
    """Latest viking303/floorsheet log row per day: key -> (rows_fetched, rows_expected).

    Read-only (never written by this module); the builder owns ingest_log.
    """
    frames = sorted((Path(config.CLEAN_DIR) / "ingest_log").glob("year=*/*.parquet"))
    if not frames:
        return {}
    df = (
        pl.read_parquet(frames)
        .filter((pl.col("source") == "viking303") & (pl.col("table_name") == "floorsheet"))
        .sort("fetched_at")
        .unique(subset=["partition_key"], keep="last")
    )
    return {r["partition_key"]: (r["rows_fetched"] or 0, r["rows_expected"])
            for r in df.to_dicts()}


def clean_rows(date_key: str) -> int | None:
    """Row count of the merged clean day file (read-only); None if absent."""
    try:
        year = int(date_key[:4])
        path = storage.clean_day_path(TABLE, year, date_key)
        if not path.exists():
            return None
        return pl.scan_parquet(path).select(pl.len()).collect().item()
    except Exception:  # noqa: BLE001 - a bad clean file never blocks the fetch
        return None


def order_days(days: list[str], counts: dict[str, int],
               vlog: dict[str, tuple[int, int | None]]) -> list[tuple[str, float | None]]:
    """Fetch order: (1) N>0 but no viking day, (2) viking gap% desc, (3) rest.

    Returns (date, gap fraction or None); gap None means unknown (no N).
    """
    no_viking, gapped, rest = [], [], []
    for d in days:
        n = counts.get(d)
        v = vlog.get(d)
        if v is not None and (v[0] or 0) > 0:
            fetched, expected = v
            gap = (expected - fetched) / expected if expected else None
            gapped.append((d, gap))
        elif n is not None and n > 0:
            no_viking.append((d, None))
        else:
            rest.append((d, None))
    gapped.sort(key=lambda t: (t[1] is None, -(t[1] or 0.0)))
    return no_viking + gapped + rest


def skip_clean_complete(days: list[str], counts: dict[str, int],
                        vlog: dict[str, tuple[int, int | None]]) -> tuple[list[str], list[str]]:
    """Split days into (todo, skipped): a day is skipped when its clean file
    already holds rows_fetched >= rows_expected (nothing to gain). Read-only."""
    todo, skipped = [], []
    for d in days:
        v = vlog.get(d)
        expected = (v[1] if v is not None else None) or counts.get(d)
        if expected:
            have = clean_rows(d)
            if have is not None and have >= expected:
                skipped.append(d)
                continue
        todo.append(d)
    return todo, skipped


def run_range(from_date: str, to_date: str, workers: int, rate: float,
              page_workers: int = 4, client_factory=_real_client,
              rss_every: int = 10, rss_limit_mb: float = 800,
              order: str = "gap", include_complete: bool = False) -> dict:
    """Download every day in [from_date, to_date]; resume skips done/empty.

    Memory discipline (the 2026-09-23 leak fix): each completed future is
    removed from ``futs`` the moment its result is consumed, so a finished
    day's row list is never retained; only ``workers`` days are ever held.
    Every ``rss_every`` days the RSS is logged; above ``rss_limit_mb`` the
    pending days are cancelled, the in-flight days finish and log, and the
    run exits with code 75 so a supervisor loop can restart it (resumable).
    """
    days = date_range(from_date, to_date)
    counts, vlog = read_counts_n(), read_viking_gaps()
    fresh = [d for d in days if d not in manifest_done_dates()]
    if include_complete:
        todo, clean_skipped = fresh, []
    else:
        todo, clean_skipped = skip_clean_complete(fresh, counts, vlog)
    if order == "gap":
        ordered = order_days(todo, counts, vlog)
    else:
        ordered = [(d, None) for d in todo]
    gaps = dict(ordered)
    n_gap = sum(1 for _, g in ordered if g is not None)
    print(f"nepsetrading: {len(ordered)} day(s) to fetch "
          f"({len(days) - len(ordered)} resume-skipped, {len(clean_skipped)} clean-complete), "
          f"workers={workers}, rate={rate}/s, order={order} ({n_gap} with known gap)", flush=True)
    limiter, tracker = RateLimiter(rate), BlockTracker()
    stats: dict[str, int] = {"done": 0, "partial": 0, "empty": 0, "failed": 0}
    per_year: dict[str, int] = {}
    stopped: str | None = None
    exit_code = 0
    n_completed = 0
    rss_tripped = False
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {pool.submit(_fetch_one_day, d, limiter, tracker, page_workers,
                            client_factory): d for d, _ in ordered}
        try:
            for fut in concurrent.futures.as_completed(futs):
                try:
                    date_key, res = fut.result()
                except concurrent.futures.CancelledError:
                    del futs[fut]
                    continue
                del futs[fut]  # LEAK FIX: release the day's rows immediately
                fetched_at = utcnow()
                frame = None
                if res.status == "empty":
                    write_day(date_key, rows_to_frame([], fetched_at))
                    append_manifest(date_key, 0, 0, "empty", None, fetched_at)
                elif res.status == "done":
                    frame = rows_to_frame(res.rows, fetched_at)
                    write_day(date_key, frame)
                    append_manifest(date_key, len(res.rows), res.last_page,
                                    "done", None, fetched_at)
                    per_year[date_key[:4]] = per_year.get(date_key[:4], 0) + len(res.rows)
                elif res.status == "partial":
                    if res.rows:
                        frame = rows_to_frame(res.rows, fetched_at)
                        write_day(date_key, frame)
                    append_manifest(date_key, len(res.rows), res.last_page,
                                    "partial", res.error, fetched_at)
                    per_year[date_key[:4]] = per_year.get(date_key[:4], 0) + len(res.rows)
                else:
                    append_manifest(date_key, 0, res.last_page, "failed", res.error, fetched_at)
                    if res.error and res.error.startswith("stopped:"):
                        stopped = res.error
                stats[res.status] = stats.get(res.status, 0) + 1
                n_completed += 1
                if n_completed % rss_every == 0:
                    print(f"  [rss] day {n_completed}: {rss_mb():.0f} MB", flush=True)
                if not rss_tripped and rss_mb() > rss_limit_mb:
                    rss_tripped = True
                    exit_code = EXIT_RSS_GUARD
                    stopped = f"rss guard: {rss_mb():.0f} MB > {rss_limit_mb:.0f} MB"
                    for f in futs:
                        f.cancel()  # pending only; in-flight days finish below
                    print(f"  {stopped}; draining in-flight days, exit {EXIT_RSS_GUARD}",
                          flush=True)
                print(f"  {date_key}: {res.status} rows={len(res.rows)} "
                      f"lp={res.last_page}" + (f" ({res.error})" if res.error else "") +
                      (_gap_str(gaps.get(date_key))), flush=True)
                del res, frame
                if rss_tripped and not futs:
                    break
                if (stopped is not None and not rss_tripped) or limiter.stopped:
                    stopped = stopped or "stop flag set"
                    break
        finally:
            for f in futs:
                f.cancel()
    print(f"nepsetrading done: {stats} rows/year={per_year}" + (f" STOPPED: {stopped}" if stopped else ""),
          flush=True)
    return {"stats": stats, "per_year": per_year, "rate": limiter.rate,
            "blocks": tracker.count(), "stopped": stopped, "exit_code": exit_code,
            "clean_skipped": clean_skipped}


# ------------------------------------------------------------------- cli

def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="nepse.sources.nepsetrading")
    p.add_argument("--from", dest="from_date", required=True)
    p.add_argument("--to", dest="to_date", required=True)
    p.add_argument("--workers", type=int, default=2)
    p.add_argument("--rate", type=float, default=DEFAULT_RATE,
                   help="req/s (default 8, 70%% of the best clean ramp level)")
    p.add_argument("--page-workers", type=int, default=4,
                   help="concurrent page fetches within one day")
    p.add_argument("--order", choices=["gap", "date"], default="gap",
                   help="fetch order: viking gap worst-first (default) or calendar")
    p.add_argument("--include-complete", action="store_true",
                   help="fetch even clean-complete days (for 2024 trade_time backfill)")
    p.add_argument("--rss-every", type=int, default=10,
                   help="log RSS every N completed days")
    p.add_argument("--rss-limit-mb", type=float, default=800,
                   help="exit 75 for supervisor restart above this RSS")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    if args.workers < 1:
        raise SystemExit("--workers must be >= 1")
    out = run_range(args.from_date, args.to_date, args.workers, args.rate,
                    args.page_workers, rss_every=args.rss_every,
                    rss_limit_mb=args.rss_limit_mb, order=args.order,
                    include_complete=args.include_complete)
    if out.get("exit_code") == EXIT_RSS_GUARD:
        raise SystemExit(EXIT_RSS_GUARD)


if __name__ == "__main__":
    main()
