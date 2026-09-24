"""Tests: nepsetrading parser, validation, resume/skip, rate limiter (STEP4J).

All HTTP is mocked; no live calls.
"""
from __future__ import annotations

import json
import pathlib
import time

import httpx
import polars as pl
import pytest

from nepse import config
from nepse.sources import nepsetrading

FIX = pathlib.Path("tests/fixtures")


def _load(name: str) -> dict:
    return json.loads((FIX / name).read_text())


# ------------------------------------------------------------------ fakes

class FakeResponse:
    def __init__(self, status_code: int, payload: dict | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.request = httpx.Request("GET", "https://nepsetrading.test/")

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"{self.status_code}", request=self.request,
                response=httpx.Response(self.status_code, request=self.request),
            )


class FakeClient:
    """Map (date, page) -> outcome or list of outcomes (popped per call)."""

    def __init__(self, pages: dict | None = None) -> None:
        pages = pages or {}
        self.pages = {k: (v if isinstance(v, list) else [v]) for k, v in pages.items()}
        self.calls: list[dict] = []
        self.closed = False

    def get(self, url: str, params: dict | None = None, timeout: float = 60) -> FakeResponse:
        assert url == nepsetrading.BASE_URL
        self.calls.append(dict(params or {}))
        inner = (params or {}).get("path", "")
        page = int(inner.split("page=")[1].split("&")[0])
        date = inner.split("date=")[1]
        outcomes = self.pages.get((date, page), _empty())
        out = outcomes[0] if len(outcomes) == 1 else outcomes.pop(0)
        if isinstance(out, dict):
            return FakeResponse(200, out)
        if isinstance(out, tuple) and out[0] == "status":
            return FakeResponse(out[1])
        raise out

    def close(self) -> None:
        self.closed = True


def _row(cid: int | str, date: str = "2024-09-02", **kw) -> dict:
    prefix = date.replace("-", "")
    contract = str(cid) if len(str(cid)) >= 8 else f"{prefix}{int(cid):08d}"
    base = {"symbol": "NABIL", "contract": contract, "dir": None,
            "ts": f"{date}T15:00:00+00:00", "rate": 100.0, "qty": 10,
            "amt": 1000.0, "buyer": 58, "seller": 26}
    base.update(kw)
    return base


def _page(rows: list[dict], total: int | None = None, page: int = 0,
          amount: float | None = None) -> dict:
    total = len(rows) if total is None else total
    amount = sum(r["amt"] for r in rows) if amount is None else amount
    return {"date": "2026-09-24", "page": page, "pageSize": 2000, "total": total,
            "totalQty": sum(r["qty"] for r in rows),
            "totalAmount": amount, "trades": rows}


def _empty() -> dict:
    return {"date": "2026-09-24", "page": 0, "pageSize": 2000, "total": 0,
            "totalQty": 0, "totalAmount": 0.0, "trades": []}


def _limiter(rate: float = 1000.0) -> nepsetrading.RateLimiter:
    return nepsetrading.RateLimiter(rate)


# ------------------------------------------------------------------ parse

def test_parse_page0_fixture() -> None:
    rows, total, amount = nepsetrading.parse_page(_load("nepsetrading_page0.json"))
    assert (total, amount) == (3, 243020.0)
    assert [r["contract"] for r in rows] == [
        "2024090205035097", "2024090201011234", "2024090204005555"]


def test_parse_empty_fixture() -> None:
    rows, total, amount = nepsetrading.parse_page(_load("nepsetrading_empty.json"))
    assert (rows, total, amount) == ([], 0, 0.0)


def test_parse_bad_shape_raises() -> None:
    with pytest.raises(ValueError):
        nepsetrading.parse_page({"trades": []})
    with pytest.raises(ValueError):
        nepsetrading.parse_page({"trades": [{"symbol": "X"}], "total": 1})


def test_num_pages_math() -> None:
    assert nepsetrading.num_pages(0) == 0
    assert nepsetrading.num_pages(1) == 1
    assert nepsetrading.num_pages(2000) == 1
    assert nepsetrading.num_pages(2001) == 2
    assert nepsetrading.num_pages(160579) == 81


def test_validate_day_ok() -> None:
    rows = [_row(2024090200000001 + i) for i in range(5)]
    ok, unique, reason = nepsetrading.validate_day(rows, 5, 5000.0, "2024-09-02")
    assert (ok, unique, reason) == (True, 5, None)


def test_validate_day_count_mismatch() -> None:
    rows = [_row(2024090200000001 + i) for i in range(4)]
    ok, unique, reason = nepsetrading.validate_day(rows, 5, 4000.0, "2024-09-02")
    assert ok is False and unique == 4 and "total" in reason


def test_validate_day_wrong_contract_prefix() -> None:
    rows = [_row(2024090200000001), _row(2024090300000002)]
    ok, _, reason = nepsetrading.validate_day(rows, 2, 2000.0, "2024-09-02")
    assert ok is False and "20240903" in reason


def test_validate_day_amount_mismatch() -> None:
    rows = [_row(2024090200000001), _row(2024090200000002)]
    ok, _, reason = nepsetrading.validate_day(rows, 2, 99999.0, "2024-09-02")
    assert ok is False and "amount mismatch" in reason


def test_top_level_date_is_ignored() -> None:
    """The top-level `date` echoes today; only the contract prefix counts."""
    payload = _page([_row(2024090200000001)])
    payload["date"] = "2099-01-01"
    rows, total, _ = nepsetrading.parse_page(payload)
    ok, _, _ = nepsetrading.validate_day(rows, total, 1000.0, "2024-09-02")
    assert ok is True


# -------------------------------------------------------------- fetch_day

def test_fetch_page_zero_based() -> None:
    client = FakeClient({("2024-09-02", 0): _page([_row(1)])})
    nepsetrading.fetch_page(client, "2024-09-02", 0, _limiter())
    path = client.calls[0]["path"]
    assert "page=0" in path and "page_size=2000" in path and "date=2024-09-02" in path


def test_fetch_day_empty() -> None:
    client = FakeClient({("2024-09-02", 0): _load("nepsetrading_empty.json")})
    res = nepsetrading.fetch_day(client, "2024-09-02", _limiter(),
                                 nepsetrading.BlockTracker())
    assert res.status == "empty" and res.rows == []
    assert len(client.calls) == 1


def test_fetch_day_done_multipage_zero_based(monkeypatch) -> None:
    monkeypatch.setattr(nepsetrading, "PAGE_SIZE", 2)
    pages = {("2024-09-02", 0): _page([_row(1), _row(2)], total=3, page=0,
                                      amount=3000.0),
             ("2024-09-02", 1): _page([_row(3)], total=3, page=1, amount=3000.0)}
    client = FakeClient(pages)
    res = nepsetrading.fetch_day(client, "2024-09-02", _limiter(),
                                 nepsetrading.BlockTracker(), page_workers=2)
    assert res.status == "done" and len(res.rows) == 3
    assert sorted(c["path"].split("page=")[1][0] for c in client.calls) == ["0", "1"]


def test_fetch_day_partial_on_wrong_prefix() -> None:
    client = FakeClient({("2024-09-02", 0): _load("nepsetrading_wrongdate.json")})
    res = nepsetrading.fetch_day(client, "2024-09-02", _limiter(),
                                 nepsetrading.BlockTracker())
    assert res.status == "partial" and "contract-date" in res.error


def test_fetch_day_retries_5xx(monkeypatch) -> None:
    monkeypatch.setattr(nepsetrading.time, "sleep", lambda s: None)
    day = _page([_row(1), _row(2)])
    client = FakeClient({("2024-09-02", 0): [("status", 500), day]})
    res = nepsetrading.fetch_day(client, "2024-09-02", _limiter(),
                                 nepsetrading.BlockTracker())
    assert res.status == "done" and len(res.rows) == 2
    assert len(client.calls) == 2


def test_fetch_day_block_halves_rate(monkeypatch) -> None:
    monkeypatch.setattr(nepsetrading, "BLOCK_PAUSE", 0.0)
    client = FakeClient({("2024-09-02", 0): [("status", 429),
                                             _load("nepsetrading_empty.json")]})
    limiter = nepsetrading.RateLimiter(4.0)
    res = nepsetrading.fetch_day(client, "2024-09-02", limiter,
                                 nepsetrading.BlockTracker())
    assert res.status == "empty"
    assert limiter.rate == 2.0


# ------------------------------------------------------- frame + manifest

def test_rows_to_frame_preserves_values() -> None:
    rows = _load("nepsetrading_page0.json")["trades"]
    frame = nepsetrading.rows_to_frame(rows, nepsetrading.utcnow())
    assert frame.columns == nepsetrading.RAW_COLUMNS
    assert frame.schema["contract"] == pl.String
    assert frame["qty"].to_list() == [260, 10, 20]
    assert frame["buyer"].to_list() == ["6", "58", "13"]
    assert frame["ts"].dt.date().to_list() == [
        nepsetrading.dt.date(2024, 9, 2)] * 3


def test_write_day_and_manifest_roundtrip(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    now = nepsetrading.utcnow()
    rows = _load("nepsetrading_page0.json")["trades"]
    path = nepsetrading.write_day("2024-09-02", nepsetrading.rows_to_frame(rows, now))
    assert path.endswith("nepsetrading/floorsheet/2024-09-02.parquet")
    assert pl.read_parquet(path).height == 3
    nepsetrading.append_manifest("2024-09-02", 3, 1, "done", None, now)
    nepsetrading.append_manifest("2024-09-07", 0, 0, "empty", None, now)
    m = nepsetrading.read_manifest()
    assert m.height == 2
    assert nepsetrading.manifest_done_dates() == {"2024-09-02", "2024-09-07"}


def test_manifest_written_only_after_file(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(nepsetrading.time, "sleep", lambda s: None)
    order: list[str] = []
    real_write, real_append = nepsetrading.write_day, nepsetrading.append_manifest

    def spy_write(date_key: str, frame) -> str:
        order.append(f"file:{date_key}")
        return real_write(date_key, frame)

    def spy_append(date_key: str, *a) -> None:
        order.append(f"manifest:{date_key}")
        return real_append(date_key, *a)

    monkeypatch.setattr(nepsetrading, "write_day", spy_write)
    monkeypatch.setattr(nepsetrading, "append_manifest", spy_append)
    day = _page([_row(2024090200000001, "2024-09-02")])
    client = FakeClient({("2024-09-02", 0): day})
    nepsetrading.run_range("2024-09-02", "2024-09-02", workers=1, rate=1000.0,
                           page_workers=1, client_factory=lambda: client)
    assert order == ["file:2024-09-02", "manifest:2024-09-02"]


def test_resume_skips_done_and_empty(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(nepsetrading.time, "sleep", lambda s: None)
    now = nepsetrading.utcnow()
    nepsetrading.append_manifest("2024-09-02", 3, 1, "done", None, now)
    nepsetrading.append_manifest("2024-09-03", 0, 0, "empty", None, now)
    day = _page([_row(2024090400000001, "2024-09-04")])
    client = FakeClient({("2024-09-04", 0): day})
    out = nepsetrading.run_range("2024-09-02", "2024-09-04", workers=1, rate=1000.0,
                                 page_workers=1, client_factory=lambda: client)
    assert [c["path"].split("date=")[1] for c in client.calls] == ["2024-09-04"]
    assert out["stats"] == {"done": 1, "partial": 0, "empty": 0, "failed": 0}
    assert (tmp_path / "nepsetrading" / "floorsheet" / "2024-09-04.parquet").exists()


def test_include_complete_disables_clean_skip(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(nepsetrading.time, "sleep", lambda s: None)
    clean_dir = tmp_path / "clean" / "floorsheet" / "year=2024"
    clean_dir.mkdir(parents=True)
    pl.DataFrame({"a": range(10)}).write_parquet(clean_dir / "2024-09-02.parquet")
    monkeypatch.setattr(nepsetrading, "read_counts_n", lambda: {"2024-09-02": 10})
    monkeypatch.setattr(nepsetrading, "read_viking_gaps", lambda: {})
    day = _page([_row(2024090200000001, "2024-09-02")])
    client = FakeClient({("2024-09-02", 0): day})
    out = nepsetrading.run_range("2024-09-02", "2024-09-02", workers=1, rate=1000.0,
                                 page_workers=1, client_factory=lambda: client,
                                 include_complete=True)
    assert len(client.calls) == 1 and out["clean_skipped"] == []
    assert out["stats"]["done"] == 1


# ------------------------------------------------------------ limiter etc

def test_rate_limiter_paces() -> None:
    limiter = nepsetrading.RateLimiter(5.0)
    t0 = time.monotonic()
    for _ in range(6):
        limiter.wait()
    assert time.monotonic() - t0 >= 0.9


def test_rate_limiter_pause_and_stop() -> None:
    limiter = nepsetrading.RateLimiter(1000.0)
    limiter.pause(0.2)
    t0 = time.monotonic()
    limiter.wait()
    assert time.monotonic() - t0 >= 0.15
    limiter.set_rate(4.0)
    assert limiter.rate == 4.0
    limiter.stop()
    with pytest.raises(nepsetrading.StopRun):
        limiter.wait()


def test_block_tracker_stops_at_three() -> None:
    tracker = nepsetrading.BlockTracker()
    assert not tracker.should_stop()
    tracker.record()
    tracker.record()
    assert not tracker.should_stop()
    tracker.record()
    assert tracker.should_stop()


def test_cli_args() -> None:
    args = nepsetrading._parse_args(["--from", "2024-09-02", "--to", "2024-12-31",
                                     "--workers", "4"])
    assert (args.from_date, args.to_date, args.workers) == ("2024-09-02", "2024-12-31", 4)
    assert args.rate == 8.0
    assert args.include_complete is False
    assert nepsetrading._parse_args(["--from", "2024-09-02", "--to", "2024-12-31",
                                     "--include-complete"]).include_complete is True


def test_rss_guard_trips_cleanly(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(nepsetrading.time, "sleep", lambda s: None)
    client = FakeClient({(f"2024-09-0{d}", 0):
                         _page([_row(int(f"2024090{d}00000001"), f"2024-09-0{d}")])
                         for d in (2, 3, 4)})
    out = nepsetrading.run_range("2024-09-02", "2024-09-04", workers=1, rate=1000.0,
                                 page_workers=1, client_factory=lambda: client,
                                 rss_every=1, rss_limit_mb=0.0001)
    assert out["exit_code"] == 75
    m = nepsetrading.read_manifest()
    assert m.filter(pl.col("status") == "done").height >= 1
    assert set(m["status"].to_list()) <= {"done", "empty"}
