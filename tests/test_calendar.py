"""Tests: workdays, holiday source priority, expected/missing/unexpected,
session_final, holiday parsers (STEP6G). No network."""
from __future__ import annotations

import datetime as dt
import json
import pathlib

import httpx
import polars as pl
import pytest

from nepse import calendar, config
from nepse.sources import holidays as h

D = dt.date
NOW = dt.datetime(2026, 10, 5, tzinfo=dt.UTC)
SAMPLES = pathlib.Path("docs/samples/calendar")


@pytest.fixture()
def data_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    return tmp_path


def _store(source: str, year: int, items: list[tuple[str, str]]) -> None:
    h.replace_source_year(source, year, h._rows(source, year, items, NOW))


def _floorsheet_day(day: dt.date) -> None:
    p = config.CLEAN_DIR / "floorsheet" / f"year={day.year}" / f"{day}.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"trade_date": [day]}).write_parquet(p)


def test_workdays_week_switch():
    # Thu 2026-04-09 is the last Sun-Thu day; Fri 04-10 is the first Mon-Fri day.
    got = calendar.workdays(D(2026, 4, 5), D(2026, 4, 14))
    assert got == [D(2026, 4, 5), D(2026, 4, 6), D(2026, 4, 7), D(2026, 4, 8),
                   D(2026, 4, 9), D(2026, 4, 10), D(2026, 4, 13), D(2026, 4, 14)]
    assert D(2026, 4, 12) not in got  # Sunday after the switch
    assert D(2026, 4, 3) not in calendar.workdays(D(2026, 4, 1), D(2026, 4, 4))  # Fri before
    assert D(2026, 4, 2) in calendar.workdays(D(2026, 4, 1), D(2026, 4, 4))  # Thu


def test_source_priority_per_year(data_dir):
    _store("nepalstock", 2026, [("2026-01-01", "NS only")])
    _store("sharehub", 2026, [("2026-01-02", "SH 2026")])
    _store("sharehub", 2027, [("2027-01-03", "SH 2027")])
    got = calendar.holidays()
    assert got == {D(2026, 1, 1): "NS only", D(2027, 1, 3): "SH 2027"}
    assert calendar.holidays(("sharehub", "nepalstock")) == {
        D(2026, 1, 2): "SH 2026", D(2027, 1, 3): "SH 2027"}


def test_expected_valid_from_2025():
    with pytest.raises(ValueError):
        calendar.expected_trading_days(D(2024, 12, 31), D(2025, 1, 10), {})
    with pytest.raises(ValueError):
        calendar.missing_days(D(2024, 1, 1), D(2025, 1, 10))


def test_expected_missing_unexpected(data_dir):
    # Sun 2025-01-05 .. Thu 2025-01-09 are workdays; Mon 01-06 is a holiday.
    _store("nepalstock", 2025, [("2025-01-06", "Holiday")])
    exp = calendar.expected_trading_days(D(2025, 1, 5), D(2025, 1, 10))
    assert exp == [D(2025, 1, 5), D(2025, 1, 7), D(2025, 1, 8), D(2025, 1, 9)]
    for d in (D(2025, 1, 5), D(2025, 1, 7), D(2025, 1, 6)):  # 6th: reopening
        _floorsheet_day(d)
    missing, unexpected = calendar.missing_days(D(2025, 1, 5), D(2025, 1, 10))
    assert missing == [D(2025, 1, 8), D(2025, 1, 9)]
    assert unexpected == [D(2025, 1, 6)]


def test_session_final():
    ok = ("CLOSE", dt.datetime(2026, 10, 5, 15, 0))
    assert calendar.session_final(D(2026, 10, 5), ok)
    assert not calendar.session_final(D(2026, 10, 6), ok)  # stale day
    assert not calendar.session_final(D(2026, 10, 5), ("OPEN", ok[1]))
    assert not calendar.session_final(D(2026, 10, 5),
                                      ("CLOSE", dt.datetime(2026, 10, 5, 14, 59)))


def test_market_status_mocked():
    class C:
        def get_json(self, path, params=None):
            assert path == "/api/nots/nepse-data/market-open"
            return json.loads((SAMPLES / "nepalstock_market_open.json").read_text())

    assert calendar.market_status(C()) == ("CLOSE", dt.datetime(2026, 10, 5, 15, 0))
    assert calendar.session_final(D(2026, 10, 5), calendar.market_status(C()))


def test_parse_nepalstock_sample():
    payload = json.loads((SAMPLES / "nepalstock_holiday_2026.json").read_text())
    df = h.parse_nepalstock(payload, 2026, NOW)
    assert df.height == 40
    assert set(df["source"]) == {"nepalstock"}
    assert df.schema == h.HOLIDAYS_SCHEMA


def test_fetch_sharehub_paging_and_inactive():
    def page(n):
        content = [{"id": n * 10 + i, "date": f"2027-01-{n * 10 + i:02d}T00:00:00",
                    "description": f"h{n}{i}", "isActive": not (n == 2 and i == 1)}
                   for i in range(1, 4)]
        return {"data": {"pageIndex": n, "pageSize": 3, "totalItems": 6, "content": content}}

    def handler(request):
        n = int(request.url.params["page"])
        return httpx.Response(200, json=page(n))

    http = httpx.Client(transport=httpx.MockTransport(handler))
    df, inactive = h.fetch_sharehub(http, 2027, NOW, delay=0)
    assert df.height == 5 and inactive == 1
    assert df["year"].unique().to_list() == [2027]


def test_replace_source_year_is_scoped(data_dir):
    _store("nepalstock", 2025, [("2025-01-01", "a")])
    _store("nepalstock", 2026, [("2026-01-01", "b")])
    _store("sharehub", 2025, [("2025-01-01", "c")])
    _store("nepalstock", 2025, [("2025-02-02", "a2")])
    df = h.read_table()
    assert df.height == 3
    assert df.filter((pl.col("source") == "nepalstock") & (pl.col("year") == 2025))[
        "description"].to_list() == ["a2"]
