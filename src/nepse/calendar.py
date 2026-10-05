"""Trading-day calendar.

``trading_days()`` is derived from the data we have (dates with floorsheet rows
on disk). ``expected_trading_days()`` is the rule: workdays (Sun-Thu up to
2026-04-09, Mon-Fri from ``config.WEEK_SWITCH_DATE``) minus the official
holiday list (``nepse_holidays``, STEP6G). The rule is only valid from
``config.CALENDAR_VALID_FROM`` (2025-01-01): earlier weekday sets are unknown
(e.g. Fridays traded in 2022), so earlier ranges raise ``ValueError``.
"""
from __future__ import annotations

import datetime as dt
from decimal import Decimal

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


_SUN_THU = frozenset({6, 0, 1, 2, 3})
_MON_FRI = frozenset({0, 1, 2, 3, 4})


def workdays(start: dt.date, end: dt.date) -> list[dt.date]:
    """Weekdays in [start, end]: Sun-Thu before the week switch, Mon-Fri from it."""
    out: list[dt.date] = []
    day = start
    while day <= end:
        days = _MON_FRI if day >= config.WEEK_SWITCH_DATE else _SUN_THU
        if day.weekday() in days:
            out.append(day)
        day += dt.timedelta(days=1)
    return out


def holidays(
    source_priority: tuple[str, ...] = ("nepalstock", "sharehub"),
) -> dict[dt.date, str]:
    """Holiday date -> description. Per year, the first source that has the year wins."""
    from nepse.sources import holidays as h

    df = h.read_table()
    out: dict[dt.date, str] = {}
    for year in sorted(df.get_column("year").unique().to_list()):
        yr = df.filter(pl.col("year") == year)
        for source in source_priority:
            rows = yr.filter(pl.col("source") == source)
            if rows.height:
                out.update(zip(rows["holiday_date"], rows["description"], strict=True))
                break
    return out


def _check_valid(start: dt.date) -> None:
    if start < config.CALENDAR_VALID_FROM:
        raise ValueError(
            f"calendar is only valid from {config.CALENDAR_VALID_FROM} (got {start})")


def expected_trading_days(
    start: dt.date, end: dt.date,
    holiday_map: dict[dt.date, str] | None = None,
) -> list[dt.date]:
    """Workdays minus holidays. Raises ValueError before 2025-01-01."""
    _check_valid(start)
    hol = holidays() if holiday_map is None else holiday_map
    return [d for d in workdays(start, end) if d not in hol]


def missing_days(
    start: dt.date, end: dt.date,
    table: str = "floorsheet",
    holiday_map: dict[dt.date, str] | None = None,
) -> tuple[list[dt.date], list[dt.date]]:
    """Return ``(missing, unexpected)``.

    missing: expected trading days with no clean floorsheet file.
    unexpected: days with data that are not expected (a listed holiday or a
    non-workday), e.g. a reopening.
    """
    _check_valid(start)
    expected = set(expected_trading_days(start, end, holiday_map))
    have = {d for d in trading_days(table) if start <= d <= end}
    return sorted(expected - have), sorted(have - expected)


def market_status(client=None) -> tuple[str, dt.datetime]:  # noqa: ANN001
    """nepalstock market-open endpoint -> ``(is_open, as_of)`` (``as_of`` in NPT, naive)."""
    from nepse.sources.holidays import NepalstockClient

    own = client is None
    client = client or NepalstockClient()
    try:
        d = client.get_json("/api/nots/nepse-data/market-open")
    finally:
        if own:
            client.close()
    return str(d["isOpen"]), dt.datetime.fromisoformat(d["asOf"])


def session_final(day: dt.date, status: tuple[str, dt.datetime] | None = None) -> bool:
    """True only if status is CLOSE, asOf is on ``day`` and at/after 15:00."""
    is_open, as_of = status if status is not None else market_status()
    return (
        is_open == "CLOSE"
        and as_of.date() == day
        and as_of.time() >= config.SESSION_FINAL_TIME
    )


def parse_market_summary(payload: object) -> tuple[int, int, Decimal]:
    """nepalstock market-summary list -> ``(trades, quantity, amount)``.

    Total Transactions = trades, Total Traded Shares = quantity, Total
    Turnover = amount. Raises ``ValueError`` when a figure is missing.
    """
    if not isinstance(payload, list):
        raise ValueError(f"market-summary payload is not a list: {type(payload)}")
    by_name = {str(r.get("detail", "")).strip().lower(): r.get("value") for r in payload}

    def pick(prefix: str) -> object:
        for name, value in by_name.items():
            if name.startswith(prefix) and value is not None:
                return value
        raise ValueError(f"market-summary has no {prefix!r}")

    return (int(float(pick("total transactions"))),
            int(float(pick("total traded shares"))),
            Decimal(str(pick("total turnover"))).quantize(Decimal("0.01")))


def market_summary(client=None) -> tuple[int, int, Decimal]:  # noqa: ANN001
    """nepalstock market-summary endpoint (the latest session's totals)."""
    from nepse.sources.holidays import NepalstockClient

    own = client is None
    client = client or NepalstockClient()
    try:
        payload = client.get_json("/api/nots/market-summary/")
    finally:
        if own:
            client.close()
    return parse_market_summary(payload)
