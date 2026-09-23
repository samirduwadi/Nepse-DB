"""Trading-day calendar derived from the data we have.

NEPSE changed its week (Sun-Thu -> Mon-Fri) around 2026-04-10, so no weekday
set is ever assumed: a trading day is a date with floorsheet rows on disk.
"""
from __future__ import annotations

import datetime as dt

import polars as pl

from nepse import config


def trading_days(table: str = "floorsheet") -> list[dt.date]:
    """Sorted distinct trade dates present in the clean table."""
    pattern = str(config.CLEAN_DIR / table / "year=*" / "*.parquet")
    try:
        days = (
            pl.scan_parquet(pattern)
            .select("trade_date")
            .unique()
            .collect()
            .get_column("trade_date")
            .to_list()
        )
    except FileNotFoundError:
        return []
    return sorted(days)


def is_trading_day(day: dt.date, table: str = "floorsheet") -> bool:
    return day in set(trading_days(table))
