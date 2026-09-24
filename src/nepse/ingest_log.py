"""ingest_log: pipeline manifest (docs/SCHEMA.md section 10).

``done`` only when rows_fetched == rows_expected with a known total; a
mismatch is ``partial``. Sources with no total use ``done`` + null expected.

Concurrency (STEP4D): several processes may append at once (e.g. the
Merolagani re-fetch and the Chukul merge). The old read-modify-write of a
single ``data.parquet`` lost rows under concurrent writers, so every
``append`` writes its own part file,
``year=<Y>/part-<utc-timestamp>-<pid>-<seq>.parquet`` (atomic rename, never a
read-modify-write). One small file per append is fine; ``nepse compact-log``
merges them back later. Flushing synchronously (no buffer, no atexit
dependence) means a SIGKILLed job never loses the days it already logged.
Readers glob every file in ``year=*/``. ``nepse compact-log`` merges the
parts back into one file per year when no job runs.
"""
from __future__ import annotations

import datetime as dt
import os
import threading
from pathlib import Path

import polars as pl

from nepse import config, schema, storage

TABLE = "ingest_log"

_lock = threading.Lock()
_seq = 0


def is_done(rows_fetched: int | None, rows_expected: int | None) -> bool:
    if rows_expected is None:
        return True
    return rows_fetched == rows_expected


def status_for(rows_fetched: int | None, rows_expected: int | None) -> str:
    if rows_expected is None:
        return "done"
    return "done" if rows_fetched == rows_expected else "partial"


def status_for_at_least(rows_fetched: int | None, rows_expected: int | None) -> str:
    """Merge done rule: ``done`` when rows_fetched >= rows_expected.

    Merged days can exceed Merolagani's reported N (its count includes ghost
    rows no page ever shows, while the union adds rows it dropped).
    """
    if rows_expected is None:
        return "done"
    if rows_fetched is None:
        return "partial"
    return "done" if rows_fetched >= rows_expected else "partial"


def append(
    source: str,
    table_name: str,
    partition_key: str,
    status: str,
    rows_fetched: int | None = None,
    rows_expected: int | None = None,
    error: str | None = None,
    fetched_at: dt.datetime | None = None,
) -> None:
    """Durable append: one atomic part file per call, visible immediately.

    No buffering, so a SIGKILL between appends loses nothing already logged.
    """
    global _seq
    row = pl.DataFrame(
        {
            "source": [source],
            "table_name": [table_name],
            "partition_key": [partition_key],
            "status": [status],
            "rows_fetched": [rows_fetched],
            "rows_expected": [rows_expected],
            "fetched_at": [fetched_at or schema.utcnow()],
            "error": [error],
        }
    ).cast(schema.INGEST_LOG_SCHEMA)  # type: ignore[arg-type]
    with _lock:
        _seq += 1
        seq = _seq
    ts = schema.utcnow().strftime("%Y%m%dT%H%M%S%f")
    year: int = row["fetched_at"][0].year
    path = config.CLEAN_DIR / TABLE / f"year={year}" / f"part-{ts}-{os.getpid()}-{seq:04d}.parquet"
    storage._atomic_write(row, path)


def flush() -> int:
    """No-op kept for callers (appends are already durable). Returns 0."""
    return 0


def read_all() -> pl.DataFrame:
    frames = sorted((config.CLEAN_DIR / TABLE).glob("year=*/*.parquet"))
    if not frames:
        return pl.DataFrame(schema=schema.INGEST_LOG_SCHEMA)
    return pl.read_parquet(frames).sort("fetched_at")


def remove_keys(source: str, table_name: str, keys: list[str]) -> int:
    """Drop existing rows for ``keys`` so a ``--reload`` re-run re-logs cleanly.

    Returns the number of rows removed.
    """
    wanted = set(keys)
    removed = 0
    for path in sorted((config.CLEAN_DIR / TABLE).glob("year=*/*.parquet")):
        df = pl.read_parquet(path)
        keep = df.filter(
            ~(
                (pl.col("source") == source)
                & (pl.col("table_name") == table_name)
                & (pl.col("partition_key").is_in(wanted))
            )
        )
        if keep.height != df.height:
            removed += df.height - keep.height
            storage._atomic_write(keep, path)
    return removed


def compact() -> dict[str, int]:
    """Merge every part file into one ``data.parquet`` per year dir.

    Only run when no writer is active: a writer flushing mid-compact keeps its
    own part file, which stays readable and compacts next time.
    Returns {year_dir: row count}.
    """
    flush()
    out: dict[str, int] = {}
    base = config.CLEAN_DIR / TABLE
    for year_dir in sorted(base.glob("year=*")):
        files = sorted(year_dir.glob("*.parquet"))
        if not files:
            continue
        df = pl.read_parquet(files).sort("fetched_at")
        data_path = year_dir / "data.parquet"
        storage._atomic_write(df, data_path)
        for path in files:
            if path.name != "data.parquet":
                try:
                    Path(path).unlink()
                except FileNotFoundError:
                    pass
        out[year_dir.name] = df.height
    return out


def logged_keys(source: str, table_name: str) -> set[str]:
    """Partition keys already logged (any status) — used to skip on re-run."""
    log = read_all()
    if log.is_empty():
        return set()
    return set(
        log.filter((pl.col("source") == source) & (pl.col("table_name") == table_name))[
            "partition_key"
        ].to_list()
    )


def latest_by_key(source: str, table_name: str) -> dict[str, dict]:
    """Latest log row per partition key for one source (for resume checks)."""
    log = read_all()
    if log.is_empty():
        return {}
    sub = (
        log.filter((pl.col("source") == source) & (pl.col("table_name") == table_name))
        .sort("fetched_at")
        .unique(subset=["partition_key"], keep="last")
    )
    return {r["partition_key"]: r for r in sub.to_dicts()}


def done_keys_from_others(source: str, table_name: str) -> set[str]:
    """Keys with a `done` row from a *different* source (complete beats placeholder)."""
    log = read_all()
    if log.is_empty():
        return set()
    return set(
        log.filter(
            (pl.col("table_name") == table_name)
            & (pl.col("status") == "done")
            & (pl.col("source") != source)
        )["partition_key"].to_list()
    )
