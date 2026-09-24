"""Tests: daily_totals parsers, fetch, resume (STEP4L). All HTTP is mocked."""
from __future__ import annotations

import datetime as dt
import json
import pathlib
from decimal import Decimal

import httpx
import polars as pl
import pytest

from nepse import config
from nepse.sources import daily_totals

FIX = pathlib.Path("tests/fixtures")


class FakeResp:
    def __init__(self, text: str = "", payload: dict | None = None,
                 status: int = 200) -> None:
        self.text = text
        self._payload = payload or {}
        self.status_code = status
        self.request = httpx.Request("GET", "https://test.invalid/")

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"{self.status_code}", request=self.request,
                response=httpx.Response(self.status_code, request=self.request))


class FakeMLClient:
    """GET returns the form; POST returns the queued result pages."""

    def __init__(self, posts: list[FakeResp]) -> None:
        self.posts = list(posts)
        self.calls: list[tuple[str, dict | None]] = []
        self.closed = False

    def get(self, url: str, timeout: float = 40) -> FakeResp:
        self.calls.append(("GET", None))
        return FakeResp(text='<form><input name="__VIEWSTATE" value="x"/>'
                             '<input name="ctl00$ContentPlaceHolder1$txtFloorsheetDateFilter"'
                             ' value=""/></form>')

    def post(self, url: str, data: dict | None = None, timeout: float = 60) -> FakeResp:
        self.calls.append(("POST", dict(data or {})))
        return self.posts[0] if len(self.posts) == 1 else self.posts.pop(0)

    def close(self) -> None:
        self.closed = True


class FakeJSONClient:
    def __init__(self, payload: dict) -> None:
        self.payload = payload
        self.calls: list[dict] = []
        self.closed = False

    def get(self, url: str, params: dict | None = None, timeout: float = 30) -> FakeResp:
        self.calls.append(dict(params or {}))
        return FakeResp(payload=self.payload)

    def close(self) -> None:
        self.closed = True


def _load(name: str) -> str:
    return (FIX / name).read_text()


def _load_json(name: str) -> dict:
    return json.loads(_load(name))


# ---------------------------------------------------------------- parsers

def test_parse_merolagani_all_three() -> None:
    n, qty, amt = daily_totals.parse_merolagani_totals(_load("daily_totals_ml.html"))
    assert (n, qty, amt) == (35648, 6417267, Decimal("3062337799.24"))


def test_parse_merolagani_no_markers() -> None:
    assert daily_totals.parse_merolagani_totals("<html><body>short</body></html>") == (
        None, None, None)


def test_parse_sharehub_totals() -> None:
    assert daily_totals.parse_sharehub_totals(_load_json("daily_totals_sharehub.json")) == (
        35648, 6417267, Decimal("3062337799.24"))


def test_parse_nepsetrading_totals() -> None:
    assert daily_totals.parse_nepsetrading_totals(
        _load_json("daily_totals_nepsetrading.json")) == (
        35505, 6300000, Decimal("3000000000.0"))


# ------------------------------------------------------------------- fetch

def test_fetch_merolagani_day_posts_date_filter() -> None:
    client = FakeMLClient([FakeResp(text=_load("daily_totals_ml.html"))])
    vals, error = daily_totals.fetch_merolagani_day(dt.date(2024, 10, 15), client)
    assert error is None
    assert vals == (35648, 6417267, Decimal("3062337799.24"))
    method, form = client.calls[1]
    assert method == "POST" and form["ctl00$ContentPlaceHolder1$txtFloorsheetDateFilter"] == "10/15/2024"


def test_fetch_merolagani_empty_day_is_zero() -> None:
    """A rendered page with the date echoed but no data rows (holiday)."""
    client = FakeMLClient([FakeResp(text=_load("daily_totals_ml_empty.html"))])
    assert daily_totals.is_valid_result_page(
        _load("daily_totals_ml_empty.html"), dt.date(2014, 7, 1)) is True
    vals, error = daily_totals.fetch_merolagani_day(dt.date(2014, 7, 1), client)
    assert (vals, error) == ((0, 0, Decimal("0")), None)


def test_fetch_merolagani_broken_page_is_failure(monkeypatch) -> None:
    """No form echo (or no form at all) counts as a failure for the breaker."""
    monkeypatch.setattr(daily_totals.time, "sleep", lambda s: None)
    assert daily_totals.is_valid_result_page(
        "<html><body>short</body></html>", dt.date(2024, 10, 15)) is False
    client = FakeMLClient([FakeResp(text="<html><body>short</body></html>")])
    vals, error = daily_totals.fetch_merolagani_day(dt.date(2024, 10, 15), client)
    assert vals is None and error is not None


def test_fetch_sharehub_day() -> None:
    client = FakeJSONClient(_load_json("daily_totals_sharehub.json"))
    vals, error = daily_totals.fetch_sharehub_day(dt.date(2024, 10, 15), client)
    assert (vals, error) == ((35648, 6417267, Decimal("3062337799.24")), None)
    assert client.calls[0] == {"Size": 100, "page": 1, "date": "2024-10-15"}


def test_fetch_nepsetrading_day() -> None:
    client = FakeJSONClient(_load_json("daily_totals_nepsetrading.json"))
    vals, error = daily_totals.fetch_nepsetrading_day(dt.date(2024, 10, 15), client)
    assert (vals, error) == ((35505, 6300000, Decimal("3000000000.0")), None)
    assert "page=0" in client.calls[0]["path"]


# ------------------------------------------------------------------- store

def test_flush_and_resume(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path)
    daily_totals.flush_batch("sharehub", [(dt.date(2024, 10, 15), 35648, 6417267,
                                           Decimal("3062337799.24"))])
    assert daily_totals.existing_dates("sharehub") == {dt.date(2024, 10, 15)}
    # Re-flush overwrites (PK), no duplicates.
    daily_totals.flush_batch("sharehub", [(dt.date(2024, 10, 15), 35648, 6417267,
                                           Decimal("3062337799.24"))])
    df = daily_totals.read_existing("sharehub")
    assert df.height == 1 and df.schema["amount"] == pl.Decimal(18, 2)


def test_run_range_skips_existing(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path)
    monkeypatch.setattr(daily_totals.time, "sleep", lambda s: None)
    daily_totals.flush_batch("sharehub", [(dt.date(2024, 10, 15), 1, 2, Decimal("3"))])
    payload = _load_json("daily_totals_sharehub.json")
    clients: list[FakeJSONClient] = []

    def factory() -> FakeJSONClient:
        clients.append(FakeJSONClient(payload))
        return clients[-1]

    monkeypatch.setattr(daily_totals, "_client_for", lambda source: factory())
    out = daily_totals.run_range("sharehub", "2024-10-15", "2024-10-16",
                                 workers=1, rate=1000.0)
    assert out["stats"] == {"ok": 1, "failed": 0}
    df = daily_totals.read_existing("sharehub")
    assert sorted(df.get_column("trade_date").to_list()) == [
        dt.date(2024, 10, 15), dt.date(2024, 10, 16)]


def test_cli_args() -> None:
    args = daily_totals._parse_args(["--source", "merolagani", "--from", "2014-05-05",
                                     "--to", "2014-05-06", "--workers", "4"])
    assert (args.source, args.from_date, args.to_date, args.workers) == (
        "merolagani", "2014-05-05", "2014-05-06", 4)
    with pytest.raises(SystemExit):
        daily_totals.run_range("nope", "2024-01-01", "2024-01-02", workers=1)
