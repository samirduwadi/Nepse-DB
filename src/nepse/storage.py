"""Parquet storage: one file per day for raw and for large clean tables.

All writes are atomic (temp file + rename). Clean day-files overwrite on
re-run, so re-runs are idempotent with no global merge. Dedupe on the PK is
within the day only (floorsheet contract_ids embed the date, so cross-day
duplicates can't happen). Rejects are written per day with a ``reason``
column and are never silently dropped.
"""
from __future__ import annotations

import os
import tempfile
from pathlib import Path

import polars as pl

from nepse import config


def _atomic_write(df: pl.DataFrame, path: Path | str) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
    os.close(fd)
    try:
        df.write_parquet(tmp)
        os.replace(tmp, path)
    finally:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass


def write_raw(df: pl.DataFrame, source: str, table: str, key: str) -> str:
    """Write one raw file (source-shaped) per day key; returns the path."""
    path = config.RAW_DIR / source / table / f"{key}.parquet"
    _atomic_write(df, path)
    return str(path)


def clean_day_path(table: str, year: int, date_key: str) -> Path:
    """Path of one clean day file: ``clean/<table>/year=<Y>/<date>.parquet``."""
    return config.CLEAN_DIR / table / f"year={year}" / f"{date_key}.parquet"


def write_clean_day(df: pl.DataFrame, table: str, year: int, date_key: str, pk: list[str]) -> str:
    """Overwrite one clean day file, deduping on ``pk`` within the day only."""
    if not df.is_empty():
        df = df.unique(subset=pk, keep="first")
    path = clean_day_path(table, year, date_key)
    _atomic_write(df, path)
    return str(path)


def write_clean_year(df: pl.DataFrame, table: str, year: int, pk: list[str]) -> str:
    """Append ``df`` into the year's clean file, deduping on ``pk``.

    Small tables only (brokers, companies). Large tables (floorsheet) use
    per-day files via :func:`write_clean_day` (STEP0_FIX memory rules).
    """
    path = config.CLEAN_DIR / table / f"year={year}" / "data.parquet"
    if path.exists() and not df.is_empty():
        existing = pl.read_parquet(path)
        df = pl.concat([existing, df], how="diagonal").unique(subset=pk, keep="first")
    elif path.exists():
        return str(path)
    _atomic_write(df, path)
    return str(path)


def read_clean_year(table: str, year: int) -> pl.DataFrame | None:
    path = config.CLEAN_DIR / table / f"year={year}" / "data.parquet"
    return pl.read_parquet(path) if path.exists() else None


def write_rejects(df: pl.DataFrame, table: str, key: str) -> str | None:
    """Write rejects for one day; skips when there is nothing to write."""
    if df.is_empty():
        return None
    path = config.REJECTS_DIR / table / f"{key}.parquet"
    _atomic_write(df, path)
    return str(path)
