"""Shared raw-price helpers (STEP5B): paths, manifest, limiter, RSS guard.

One raw file per symbol per source at ``data/raw/<source>/prices/<SYM>.parquet``
plus ``data/raw/<source>/prices_manifest.parquet`` (one row per symbol,
appended only after the file is written). Nothing ever holds more than one
symbol's rows in memory: pages are written straight into a list that is
flushed per symbol and released immediately.
"""
from __future__ import annotations

import datetime as dt
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from nepse import config, schema

BLOCK_PAUSE = 60.0
BLOCK_WINDOW = 600.0
MAX_BLOCKS = 3
MIN_FREE_MB = 1500
EXIT_RSS_GUARD = 75


def utcnow() -> dt.datetime:
    return schema.utcnow()


def manifest_path(source: str) -> Path:
    return Path(config.RAW_DIR) / source / "prices_manifest.parquet"


def prices_dir(source: str, table: str = "prices") -> Path:
    return Path(config.RAW_DIR) / source / table


def price_path(source: str, symbol: str, table: str = "prices") -> Path:
    return prices_dir(source, table) / f"{symbol}.parquet"


def write_price_file(source: str, symbol: str, frame: pl.DataFrame,
                     table: str = "prices") -> str:
    path = price_path(source, symbol, table)
    path.parent.mkdir(parents=True, exist_ok=True)
    from nepse import storage

    storage._atomic_write(frame, path)
    return str(path)


def manifest_schema(extra: dict[str, pl.DataType] | None = None) -> dict[str, pl.DataType]:
    base: dict[str, pl.DataType] = {
        "symbol": pl.String,
        "rows": pl.Int64,
        "first_date": pl.Date,
        "last_date": pl.Date,
        "status": pl.String,  # done/partial/failed/empty
        "error": pl.String,
        "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
    }
    if extra:
        base.update(extra)
    return base


def read_manifest(source: str,
                  schema_map: dict[str, pl.DataType]) -> pl.DataFrame:
    path = manifest_path(source)
    if not path.exists():
        return pl.DataFrame(schema=schema_map)
    return pl.read_parquet(path)


def append_manifest(source: str, row: dict, schema_map: dict[str, pl.DataType],
                    key_cols: list[str] | None = None) -> None:
    """Rewrite the manifest atomically, replacing the symbol's old row."""
    keys = key_cols or ["symbol"]
    cur = read_manifest(source, schema_map)
    if not cur.is_empty():
        # Keep rows that differ on ANY key column (drop the old row for this key).
        keep = pl.any_horizontal(
            [pl.col(c) != row[c] for c in keys])
        cur = cur.filter(keep)
    new = pl.DataFrame([row], schema=schema_map)
    merged = pl.concat([cur, new], how="diagonal") if not cur.is_empty() else new
    path = manifest_path(source)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    merged.write_parquet(tmp)
    os.replace(tmp, path)


def manifest_done_symbols(source: str,
                          schema_map: dict[str, pl.DataType],
                          since: dt.date | None = None) -> set[str]:
    """Symbols whose latest manifest row is done/empty.

    With ``since``, the row's ``fetched_at`` must also be on or after that
    date (UTC); older rows count as stale and are fetched again.
    """
    m = read_manifest(source, schema_map)
    if m.is_empty():
        return set()
    m = m.filter(pl.col("status").is_in(["done", "empty"]))
    if since is not None:
        start = dt.datetime(since.year, since.month, since.day, tzinfo=dt.timezone.utc)
        m = m.filter(pl.col("fetched_at") >= start)
    return set(m["symbol"].to_list())


def floorsheet_symbols() -> set[str]:
    """Every distinct traded symbol (read-only DuckDB).

    Read from ``ohlcv_floorsheet`` (derived from every floorsheet day, and part
    of the state bundle) so a runner without the floorsheet files gets the same
    set; falls back to the clean floorsheet day files when it does not exist.
    """
    import duckdb

    clean = Path(config.CLEAN_DIR)
    glob = clean / "ohlcv_floorsheet" / "year=*" / "data.parquet"
    if not any(glob.parent.parent.glob("year=*/data.parquet")):
        glob = clean / "floorsheet" / "year=*" / "*.parquet"
    con = duckdb.connect()
    try:
        con.execute("PRAGMA memory_limit='1GB'; PRAGMA threads=2;")
        rows = con.sql(f"SELECT DISTINCT symbol FROM read_parquet('{glob}') ORDER BY 1").fetchall()
        return {r[0] for r in rows}
    finally:
        con.close()


# ------------------------------------------------------------- rate limit

class StopRun(RuntimeError):
    """Too many blocks: abort the whole run."""


class RateLimiter:
    """Global token bucket shared by all workers. Thread-safe."""

    def __init__(self, rate: float) -> None:
        self.rate = rate
        self._cond = threading.Condition()
        self._tokens = 1.0
        self._last = time.monotonic()
        self.pause_until = 0.0
        self.stopped = False

    def set_rate(self, rate: float) -> None:
        with self._cond:
            self.rate = max(0.25, rate)
            self._tokens = min(self._tokens, max(1.0, self.rate))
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
                self._tokens = min(max(1.0, self.rate), self._tokens + elapsed * self.rate)
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                self._cond.wait(timeout=(1.0 - self._tokens) / self.rate)


class BlockTracker:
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


@dataclass
class SymbolResult:
    status: str  # done/partial/failed/empty
    rows: int = 0
    first_date: dt.date | None = None
    last_date: dt.date | None = None
    error: str | None = None


def rss_mb() -> float:
    try:
        with open("/proc/self/status") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except Exception:  # noqa: BLE001
        pass
    return 0.0


def mem_ok(min_mb: int = MIN_FREE_MB) -> bool:
    import subprocess

    try:
        out = subprocess.run(["free", "-m"], capture_output=True, text=True,
                             timeout=10).stdout
        for line in out.splitlines():
            if line.startswith("Mem:"):
                return int(line.split()[6]) >= min_mb
    except Exception:  # noqa: BLE001
        return True
    return True
