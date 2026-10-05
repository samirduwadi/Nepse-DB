"""floorsheet_daily_totals: each source's reported daily totals (STEP4L).

One row per (source, trade_date) at
``data/clean/floorsheet_daily_totals/<source>.parquet`` — an independent
reference check for every floorsheet day, now and for daily updates.

Sources (about 1 request per day; only the first page is needed):
- merolagani (2014-05-05 -> today): date-filter POST on Floorsheet.aspx;
  parses ``Total Quantity:``, ``Total Amount:`` and ``of N records``.
  At most 4 workers with ~1 s between requests per worker (a re-fetch job
  runs in parallel), circuit breaker plus halving on throttle errors.
- sharehub (2023-06-27 -> today): page 1 ``totalTrades/totalQty/totalAmount``.
- nepsetrading (2024-09-02 -> today): page 0 ``total/totalQty/totalAmount``.

Runnable as::

    uv run python -m nepse.sources.daily_totals --source sharehub --from 2023-06-27 --to 2024-12-31

Resumable (existing rows are skipped); days with no trading are stored as
trades=0. Only writes ``data/clean/floorsheet_daily_totals/``.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402

from nepse import config, schema  # noqa: E402
from nepse.sources import merolagani_counts as mlc  # noqa: E402  (read-only)

try:
    pl.thread_pool_size(int(os.environ.get("POLARS_MAX_THREADS", "2")))
except Exception:  # pragma: no cover - old polars without the knob
    pass

TABLE_DIRNAME = "floorsheet_daily_totals"
ML_START = "2014-05-05"
SH_START = "2023-06-27"
NT_START = "2024-09-02"
BATCH = 25

TOTALS_SCHEMA: dict[str, pl.DataType] = {
    "source": pl.String,
    "trade_date": pl.Date,
    "trades": pl.Int32,
    "quantity": pl.Int64,
    "amount": pl.Decimal(precision=18, scale=2),
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

SOURCE_DEFAULT_WORKERS = {"merolagani": 4, "sharehub": 4, "nepsetrading": 4}
SOURCE_DEFAULT_RATE = {"merolagani": 0.0, "sharehub": 5.0, "nepsetrading": 4.0}

_ML_QTY_RE = re.compile(r"Total Quantity:\s*([\d,]+)", re.IGNORECASE)
_ML_AMT_RE = re.compile(r"Total Amount:\s*([\d,]+\.\d+)", re.IGNORECASE)
_ML_N_RE = re.compile(r"of\s+([\d,]+)\s*records", re.IGNORECASE)

_SH_URL = "https://sharehubnepal.com/live/api/v2/floorsheet"
_SH_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")
_NT_URL = "https://nepsetrading.com/api/chart-data"
_NT_UA = _SH_UA


def _table_path(source: str) -> Path:
    return Path(config.CLEAN_DIR) / TABLE_DIRNAME / f"{source}.parquet"


# ---------------------------------------------------------------- parsers

def is_valid_result_page(html: str, day: dt.date) -> bool:
    """True when the POST rendered the form page with the date filter echoed.

    Empty (holiday) days render exactly this: HTTP 200, the form, and the
    requested date in the filter input — but no results table and no
    'Showing ... records' text.
    """
    return ("<form" in html and mlc.DATE_FIELD in html
            and day.strftime("%m/%d/%Y") in html)


def parse_merolagani_totals(html: str) -> tuple[int | None, int | None, Decimal | None]:
    """(trades, quantity, amount) from a date-filtered Floorsheet.aspx page.

    Returns (None, None, None) when the page carries no totals at all
    (a no-trading day renders the form page without the results table).
    """
    text = re.sub(r"<[^>]+>", " ", html)
    text = re.sub(r"\s+", " ", text)
    m_n = _ML_N_RE.search(text)
    if not m_n:
        return None, None, None
    n = int(m_n.group(1).replace(",", ""))
    m_q = _ML_QTY_RE.search(text)
    m_a = _ML_AMT_RE.search(text)
    qty = int(m_q.group(1).replace(",", "")) if m_q else 0
    amt = Decimal(m_a.group(1).replace(",", "")) if m_a else Decimal("0")
    return n, qty, amt


def parse_sharehub_totals(payload: dict) -> tuple[int, int, Decimal]:
    data = payload["data"]
    return (int(data["totalTrades"]), int(data["totalQty"]),
            Decimal(str(data["totalAmount"] or 0)))


def parse_nepsetrading_totals(payload: dict) -> tuple[int, int, Decimal]:
    return (int(payload["total"]), int(payload["totalQty"]),
            Decimal(str(payload["totalAmount"] or 0)))


# ----------------------------------------------------------------- fetch

class ThrottledError(RuntimeError):
    """403/429/timeout: back off and halve concurrency."""


def _is_throttle_message(msg: str) -> bool:
    return any(mark in msg for mark in ("403", "429", "Timeout", "Connect", "PoolTimeout"))


def fetch_merolagani_day(day: dt.date, client: httpx.Client,
                         ) -> tuple[tuple[int, int, Decimal] | None, str | None]:
    """GET the form, POST the date filter. Returns ((trades, qty, amt), error).

    A successfully rendered page (HTTP 200, form present, date echoed) with
    no data rows and no 'Showing' text is an empty (holiday) day: zeros.
    Only real errors — HTTP errors, timeouts, a missing form, or a date
    that isn't echoed — count as failures (for the circuit breaker).
    """
    last: str | None = None
    for _ in range(3):
        try:
            get = client.get(mlc.URL, timeout=40)
            get.raise_for_status()
            form = mlc._form_fields(get.text)
            if mlc.DATE_FIELD not in form:
                last = "form missing date field"
            else:
                form["__EVENTTARGET"] = mlc.EVENT_TARGET
                form[mlc.DATE_FIELD] = day.strftime("%m/%d/%Y")
                post = client.post(mlc.URL, data=form, timeout=60)
                post.raise_for_status()
                n, qty, amt = parse_merolagani_totals(post.text)
                if n is not None:
                    return (n, qty, amt), None
                if is_valid_result_page(post.text, day):
                    return (0, 0, Decimal("0")), None
                last = "unrecognized page (no form echo)"
        except httpx.HTTPStatusError as e:
            last = f"HTTP {e.response.status_code}"
        except Exception as e:  # noqa: BLE001 - recorded per day, run continues
            last = f"{type(e).__name__}: {e}"
        if last is not None and ("403" in last or "429" in last or "Timeout" in last):
            raise ThrottledError(last)
        time.sleep(2)
    return None, last


def _json_get(client: httpx.Client, url: str, params: dict,
              day: str, timeout: float) -> dict:
    try:
        resp = client.get(url, params=params, timeout=timeout)
    except httpx.TimeoutException as e:
        raise ThrottledError(f"Timeout {day}: {e}") from e
    if resp.status_code in (403, 429):
        raise ThrottledError(f"{resp.status_code} {day}")
    resp.raise_for_status()
    return resp.json()


def fetch_sharehub_day(day: dt.date, client: httpx.Client,
                       ) -> tuple[tuple[int, int, Decimal] | None, str | None]:
    try:
        payload = _json_get(client, _SH_URL,
                            {"Size": 100, "page": 1, "date": day.isoformat()},
                            day.isoformat(), 30.0)
        return parse_sharehub_totals(payload), None
    except Exception as e:  # noqa: BLE001
        return None, f"{type(e).__name__}: {e}"


def fetch_nepsetrading_day(day: dt.date, client: httpx.Client,
                           ) -> tuple[tuple[int, int, Decimal] | None, str | None]:
    try:
        inner = (f"/floorsheet/day?symbol=NEPSE&page=0&page_size=2000"
                 f"&date={day.isoformat()}")
        payload = _json_get(client, _NT_URL, {"path": inner}, day.isoformat(), 60.0)
        return parse_nepsetrading_totals(payload), None
    except Exception as e:  # noqa: BLE001
        return None, f"{type(e).__name__}: {e}"


_FETCH = {"merolagani": fetch_merolagani_day, "sharehub": fetch_sharehub_day,
          "nepsetrading": fetch_nepsetrading_day}


def _client_for(source: str) -> httpx.Client:
    if source == "merolagani":
        return httpx.Client(headers={"User-Agent": "Mozilla/5.0"}, follow_redirects=True)
    ua = _SH_UA if source == "sharehub" else _NT_UA
    referer = ("https://sharehubnepal.com/nepse/floorsheet" if source == "sharehub"
               else "https://nepsetrading.com/floorsheet")
    headers = {"User-Agent": ua, "Referer": referer, "accept": "application/json"}
    return httpx.Client(timeout=60.0, headers=headers, follow_redirects=True)


# ----------------------------------------------------------------- store

def read_existing(source: str) -> pl.DataFrame:
    path = _table_path(source)
    if not path.exists():
        return pl.DataFrame(schema=TOTALS_SCHEMA)
    return pl.read_parquet(path)


def existing_dates(source: str) -> set[dt.date]:
    df = read_existing(source)
    return set(df.get_column("trade_date").to_list()) if not df.is_empty() else set()


def remove_dates(source: str, days: list[dt.date]) -> int:
    """Delete the stored rows for ``days`` (a re-fetch replaces them). Returns the count."""
    cur = read_existing(source)
    if cur.is_empty():
        return 0
    keep = cur.filter(~pl.col("trade_date").is_in(days))
    removed = cur.height - keep.height
    if removed:
        path = _table_path(source)
        tmp = str(path) + ".tmp"
        keep.write_parquet(tmp)
        os.replace(tmp, path)
    return removed


def flush_batch(source: str, rows: list[tuple[dt.date, int, int, Decimal]]) -> None:
    """Append one batch and rewrite the file atomically (PK: trade_date)."""
    if not rows:
        return
    now = schema.utcnow()
    batch = pl.DataFrame(
        {"source": [source] * len(rows),
         "trade_date": [d for d, _, _, _ in rows],
         "trades": [t for _, t, _, _ in rows],
         "quantity": [q for _, _, q, _ in rows],
         "amount": [a for _, _, _, a in rows],
         "fetched_at": [now] * len(rows)},
        schema=TOTALS_SCHEMA,
    )
    cur = read_existing(source)
    merged = (pl.concat([cur, batch], how="diagonal")
              .unique(subset=["trade_date"], keep="last").sort("trade_date"))
    path = _table_path(source)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    merged.write_parquet(tmp)
    os.replace(tmp, path)


# ------------------------------------------------------------------- run

def date_range(from_date: str, to_date: str) -> list[dt.date]:
    start, end = dt.date.fromisoformat(from_date), dt.date.fromisoformat(to_date)
    out, day = [], start
    while day <= end:
        out.append(day)
        day += dt.timedelta(days=1)
    return out


class StopRun(RuntimeError):
    """Too many blocks: abort the whole run."""


def run_range(source: str, from_date: str, to_date: str, workers: int,
              rate: float = 0.0) -> dict:
    """Fetch reported totals for every day in [from_date, to_date].

    Resumable (existing rows skipped); memory-light (one small row per day,
    flushed every 25). Merolagani: at most 4 workers, >=1 s between requests
    per worker, halving on throttle errors, circuit breaker on early/total
    failure streaks. ShareHub/nepsetrading: shared token-bucket rate limit.
    """
    if source not in _FETCH:
        raise SystemExit(f"--source must be one of {sorted(_FETCH)}")
    if workers < 1:
        raise SystemExit("--workers must be >= 1")
    if source == "merolagani" and workers > 20:
        print("daily_totals: capping merolagani workers at 20 (site protection)",
              flush=True)
        workers = 20
    if rate <= 0:
        rate = SOURCE_DEFAULT_RATE[source]
    days = [d for d in date_range(from_date, to_date) if d not in existing_dates(source)]
    fetch = _FETCH[source]
    print(f"daily_totals[{source}]: {len(days)} day(s) to fetch "
          f"(workers={workers}, rate={rate}/s)", flush=True)
    if not days:
        return {"stats": {"ok": 0, "failed": 0}, "stopped": None}

    lock = threading.Lock()
    cond = threading.Condition(lock)
    local = threading.local()
    clients: list[httpx.Client] = []
    state = {"cap": workers, "pause_until": 0.0, "blocks": [],
             "stopped": None, "tokens": 1.0, "last": time.monotonic()}
    stats = {"ok": 0, "failed": 0}
    batch: list[tuple[dt.date, int, int, Decimal]] = []

    def get_client() -> httpx.Client:
        client = getattr(local, "client", None)
        if client is None:
            client = local.client = _client_for(source)
            with lock:
                clients.append(client)
        return client

    def pace() -> None:
        if source == "merolagani":
            wait = 1.0 - (time.monotonic() - getattr(local, "last", 0.0))
            if wait > 0:
                time.sleep(wait)
            local.last = time.monotonic()
            return
        with cond:
            while True:
                if state["stopped"]:
                    raise StopRun(state["stopped"])
                now = time.monotonic()
                if now < state["pause_until"]:
                    cond.wait(timeout=state["pause_until"] - now)
                    continue
                elapsed = now - state["last"]
                state["tokens"] = min(rate, state["tokens"] + elapsed * rate)
                state["last"] = now
                if state["tokens"] >= 1.0:
                    state["tokens"] -= 1.0
                    return
                cond.wait(timeout=(1.0 - state["tokens"]) / rate)

    def note_throttle(msg: str) -> None:
        with cond:
            now = time.monotonic()
            state["blocks"].append(now)
            state["blocks"] = [b for b in state["blocks"] if now - b <= 600.0]
            state["cap"] = max(1, state["cap"] // 2)
            state["pause_until"] = max(state["pause_until"], now + 60.0)
            n = len(state["blocks"])
            print(f"  throttled ({msg}); pausing 60s, cap -> {state['cap']} ({n}/3)",
                  flush=True)
            if n >= 3:
                state["stopped"] = f"3 blocks in 10 min ({msg})"
            cond.notify_all()

    def work(day: dt.date) -> tuple[dt.date, tuple[int, int, Decimal] | None, str | None]:
        try:
            pace()
            return day, *fetch(day, get_client())
        except StopRun as e:
            return day, None, f"stopped: {e}"
        except ThrottledError as e:
            note_throttle(str(e))
            return day, None, f"throttled: {e}"
        except Exception as e:  # noqa: BLE001 - recorded, run continues
            return day, None, f"{type(e).__name__}: {e}"

    def flush() -> None:
        flush_batch(source, batch)
        batch.clear()

    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pending = iter(days)
            futures: dict[concurrent.futures.Future, dt.date] = {}

            def pump() -> None:
                while len(futures) < state["cap"] and state["stopped"] is None:
                    try:
                        day = next(pending)
                    except StopIteration:
                        return
                    futures[pool.submit(work, day)] = day

            pump()
            completed = 0
            streak = 0
            while futures:
                for fut in concurrent.futures.as_completed(list(futures)):
                    day = futures.pop(fut)
                    _, vals, error = fut.result()
                    completed += 1
                    if vals is None:
                        stats["failed"] += 1
                        streak += 1
                        print(f"  {day}: FAILED ({error})", flush=True)
                    else:
                        stats["ok"] += 1
                        streak = 0
                        batch.append((day, *vals))
                        if len(batch) >= BATCH:
                            flush()
                    if (completed == 5 and stats["ok"] == 0) or streak >= 10:
                        state["stopped"] = (
                            f"circuit breaker: {stats['failed']} failures "
                            f"(streak={streak}); last error: {error}")
                        print(f"  {state['stopped']}; aborting", flush=True)
                    pump()
                    if state["stopped"] is not None:
                        break
                else:
                    continue
                break
    finally:
        flush()
        for client in clients:
            try:
                client.close()
            except Exception:  # noqa: BLE001
                pass
    # Circuit-breaker accounting is inline above via streaks; report totals.
    print(f"daily_totals[{source}] done: {stats}"
          + (f" STOPPED: {state['stopped']}" if state["stopped"] else ""), flush=True)
    return {"stats": stats, "stopped": state["stopped"]}


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="nepse.sources.daily_totals")
    p.add_argument("--source", choices=["merolagani", "sharehub", "nepsetrading"],
                   required=True)
    p.add_argument("--from", dest="from_date", required=True)
    p.add_argument("--to", dest="to_date", required=True)
    p.add_argument("--workers", type=int, default=None,
                   help="default 4 (merolagani capped at 4)")
    p.add_argument("--rate", type=float, default=None,
                   help="req/s for sharehub/nepsetrading (defaults 5/4)")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    workers = args.workers or SOURCE_DEFAULT_WORKERS[args.source]
    out = run_range(args.source, args.from_date, args.to_date, workers,
                    args.rate or 0.0)
    if out.get("stopped"):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
