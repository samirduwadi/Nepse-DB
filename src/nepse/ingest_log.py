"""ingest_log: pipeline manifest (docs/SCHEMA.md section 10).

``done`` only when rows_fetched == rows_expected with a known total; a
mismatch is ``partial``. Sources with no total use ``done`` + null expected.
"""
from __future__ import annotations

import datetime as dt

import polars as pl

from nepse import config, schema, storage

TABLE = "ingest_log"


def is_done(rows_fetched: int | None, rows_expected: int | None) -> bool:
    if rows_expected is None:
        return True
    return rows_fetched == rows_expected


def status_for(rows_fetched: int | None, rows_expected: int | None) -> str:
    if rows_expected is None:
        return "done"
    return "done" if rows_fetched == rows_expected else "partial"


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
    year: int = row["fetched_at"][0].year
    path = config.CLEAN_DIR / TABLE / f"year={year}" / "data.parquet"
    if path.exists():
        row = pl.concat([pl.read_parquet(path), row], how="diagonal")
    storage._atomic_write(row, path)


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
