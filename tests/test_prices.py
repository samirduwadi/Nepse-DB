"""Tests: the three raw price downloaders (STEP5B). All HTTP is mocked."""
from __future__ import annotations

import datetime as dt
import json
import pathlib

import httpx
import polars as pl

from nepse import config
from nepse.sources import _prices_common as pc
from nepse.sources import github_prices as ghp
from nepse.sources import nepsetrading_prices as ntp
from nepse.sources import sharehub_prices as shp

FIX = pathlib.Path("tests/fixtures")


def _load(name: str):
    return (FIX / name).read_text()


def _load_json(name: str) -> dict:
    return json.loads(_load(name))


class FakeResp:
    def __init__(self, status_code=200, payload=None, text="") -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.text = text
        self.request = httpx.Request("GET", "https://test.invalid/")

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"{self.status_code}", request=self.request,
                response=httpx.Response(self.status_code, request=self.request))


class FakeClient:
    """Route by (url path) substring; records calls."""

    def __init__(self, routes: dict[str, list[FakeResp]]) -> None:
        self.routes = routes
        self.calls: list[dict] = []
        self.closed = False

    def get(self, url: str, params: dict | None = None, timeout: float = 60) -> FakeResp:
        self.calls.append(dict(params or {}))
        for key, queue in self.routes.items():
            if key in url:
                return queue[0] if len(queue) == 1 else queue.pop(0)
        return FakeResp(404)


def _shp_client():
    return FakeClient({"price-history": [
        FakeResp(payload=json.loads(_load("prices_sharehub_p1.json"))),
        FakeResp(payload=json.loads(_load("prices_sharehub_p2.json")))]})

    def close(self) -> None:
        self.closed = True


# ------------------------------------------------------------ sharehub

def test_sharehub_paging_and_totals() -> None:
    client = _shp_client()
    rows, total, pages = shp.fetch_symbol(client, "NABIL", pc.RateLimiter(1000.0),
                                          pc.BlockTracker())
    assert (len(rows), total, pages) == (2, 2, 2)
    assert client.calls[0] == {"symbol": "NABIL", "Size": 100, "page": 1}
    assert client.calls[1]["page"] == 2
    frame = shp.rows_to_frame("NABIL", rows, pc.utcnow())
    assert frame.height == 2 and frame["date"].to_list() == [dt.date(2026, 9, 23), dt.date(2026, 9, 22)]


def test_sharehub_run_and_manifest_after_file(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    out = shp.run_all(["NABIL"], workers=1, rate=1000.0, client_factory=_shp_client)
    assert out["stats"]["done"] == 1
    f = tmp_path / "sharehub" / "prices" / "NABIL.parquet"
    assert f.exists() and pl.read_parquet(f).height == 2
    m = pc.read_manifest("sharehub", shp.MANIFEST_SCHEMA)
    assert m.height == 1 and m["symbol"].to_list() == ["NABIL"]


def test_sharehub_resume_skips_done(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    pc.append_manifest("sharehub", {"symbol": "NABIL", "rows": 2, "first_date": dt.date(2026, 9, 22),
                                    "last_date": dt.date(2026, 9, 23), "status": "done",
                                    "error": None, "fetched_at": pc.utcnow()},
                       shp.MANIFEST_SCHEMA)
    client = FakeClient({})
    out = shp.run_all(["NABIL", "NICA"], workers=1, rate=1000.0, client_factory=lambda: client)
    # NABIL skipped via manifest; NICA unknown route -> failed, run survives
    assert out["stats"]["done"] == 0
    assert "NABIL" in pc.manifest_done_symbols("sharehub", shp.MANIFEST_SCHEMA)


# -------------------------------------------------------------- github

def test_github_parse_csv_and_sha_url() -> None:
    text = _load("prices_github_NABIL.csv")
    frame = ghp.parse_csv("NABIL", text, pc.utcnow())
    assert frame.height == 4  # header + 4 published rows
    assert frame["published_date"].to_list()[2] == dt.date(2020, 12, 30)
    url = ghp.csv_url("NABIL", "abc123")
    assert "abc123" in url and url.endswith("data/company-wise/NABIL.csv")


def test_github_sha_pinned_in_manifest(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    client = FakeClient({"raw.githubusercontent": [FakeResp(text=_load("prices_github_NABIL.csv"))]})
    sha = "deadbeefcafe1234"
    out = ghp.run_all(["NABIL"], workers=1, rate=1000.0, sha=sha, client_factory=lambda: client)
    assert out["sha"] == sha and out["stats"]["done"] == 1
    m = pc.read_manifest("github_prices", ghp.MANIFEST_SCHEMA)
    assert m["commit_sha"].to_list() == [sha]
    f = tmp_path / "github_prices" / "prices" / "NABIL.parquet"
    assert f.exists()


def test_github_404_is_empty(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    client = FakeClient({"raw.githubusercontent": [FakeResp(404)]})
    out = ghp.run_all(["JBNL"], workers=1, rate=1000.0, sha="abc", client_factory=lambda: client)
    assert out["stats"]["empty"] == 1


# -------------------------------------------------------- nepsetrading

def test_nepsetrading_parse_chart() -> None:
    rows = ntp.parse_chart(_load_json("prices_nepsetrading_adj.json"))
    assert len(rows) == 2 and rows[0]["close"] == 83.84
    frame = ntp.rows_to_frame("NABIL", "adjusted", rows, pc.utcnow())
    assert frame.height == 2 and frame["series"].to_list() == ["adjusted", "adjusted"]
    assert ntp.parse_chart(_load_json("prices_nepsetrading_err.json")) == []


def test_nepsetrading_both_series_manifest_key(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    # adjusted ok, unadjusted backend 404 -> empty; a fresh client per task
    def factory():
        def get(self, url, params=None, timeout=60):
            self.calls.append(dict(params or {}))
            return (FakeResp(payload=_load_json("prices_nepsetrading_adj.json"))
                    if "unadjusted" not in (params or {}).get("path", "")
                    else FakeResp(payload=_load_json("prices_nepsetrading_err.json")))
        c = FakeClient({})
        c.get = get.__get__(c)
        return c
    out = ntp.run_all(["NABIL"], workers=1, rate=1000.0, client_factory=factory)
    assert out["stats"] == {"done": 1, "partial": 0, "empty": 1, "failed": 0}
    m = pc.read_manifest("nepsetrading", ntp.MANIFEST_SCHEMA)
    assert m.height == 2
    assert set(m["series"].to_list()) == {"adjusted", "unadjusted"}
    assert (tmp_path / "nepsetrading" / "prices_adjusted" / "NABIL.parquet").exists()
    assert (tmp_path / "nepsetrading" / "prices_unadjusted" / "NABIL.parquet").exists()


# -------------------------------------------------------------- common

def test_rate_limiter_paces_and_pauses() -> None:
    import time as _t
    lim = pc.RateLimiter(5.0)
    t0 = _t.monotonic()
    for _ in range(6):
        lim.wait()
    assert _t.monotonic() - t0 >= 0.9
    lim.set_rate(4.0)
    assert lim.rate == 4.0
    lim.stop()
    try:
        lim.wait()
        raise AssertionError("expected StopRun")
    except pc.StopRun:
        pass


def test_rss_exit_code_constant() -> None:
    assert pc.EXIT_RSS_GUARD == 75


def test_manifest_done_symbols_since(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    schema_map = pc.manifest_schema()
    utc = dt.timezone.utc

    def row(sym, status, when):
        return {"symbol": sym, "rows": 1, "first_date": None, "last_date": None,
                "status": status, "error": None, "fetched_at": when}

    old = dt.datetime(2026, 9, 24, 12, tzinfo=utc)
    new = dt.datetime(2026, 10, 5, 0, 0, tzinfo=utc)
    for sym, status, when in [("OLD", "done", old), ("NEW", "done", new),
                              ("EMP", "empty", old), ("BAD", "failed", new)]:
        pc.append_manifest("src", row(sym, status, when), schema_map)
    assert pc.manifest_done_symbols("src", schema_map) == {"OLD", "NEW", "EMP"}
    since = dt.date(2026, 10, 5)
    assert pc.manifest_done_symbols("src", schema_map, since=since) == {"NEW"}
    assert pc.manifest_done_symbols("src", schema_map, since=dt.date(2026, 9, 24)) == {
        "OLD", "NEW", "EMP"}
