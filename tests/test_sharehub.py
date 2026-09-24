"""Tests: sharehub parser, validation, resume/skip, rate limiter (STEP4F).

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
from nepse.sources import sharehub

FIX = pathlib.Path("tests/fixtures")


def _load(name: str) -> dict:
    return json.loads((FIX / name).read_text())


# ------------------------------------------------------------------ fakes

class FakeResponse:
    def __init__(self, status_code: int, payload: dict | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.request = httpx.Request("GET", "https://sharehub.test/")

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"{self.status_code}", request=self.request,
                response=httpx.Response(self.status_code, request=self.request),
            )


class FakeClient:
    """Map (date, page) -> outcome or list of outcomes (popped per call).

    Outcome: dict (200 + json), ("status", N) (HTTP N), or an Exception.
    The last outcome repeats, so retries can succeed after failures.
    """

    def __init__(self, pages: dict | None = None) -> None:
        pages = pages or {}
        self.pages = {k: (v if isinstance(v, list) else [v]) for k, v in pages.items()}
        self.calls: list[dict] = []
        self.closed = False

    def get(self, url: str, params: dict | None = None, timeout: float = 30) -> FakeResponse:
        self.calls.append(dict(params or {}))
        key = (params["date"], params["page"])
        outcomes = self.pages.get(key, _empty())
        out = outcomes[0] if len(outcomes) == 1 else outcomes.pop(0)
        if isinstance(out, dict):
            return FakeResponse(200, out)
        if isinstance(out, tuple) and out[0] == "status":
            return FakeResponse(out[1])
        raise out

    def close(self) -> None:
        self.closed = True


def _row(cid: int, date: str = "2023-08-02", **kw) -> dict:
    base = {"symbol": "NABIL", "name": "Nabil Bank", "buyerMemberId": "58",
            "sellerMemberId": "26", "contractId": cid, "iconUrl": "i.png",
            "contractQuantity": 10, "contractRate": 100.0, "contractAmount": 1000.0,
            "businessDate": f"{date}T00:00:00Z",
            "buyerBrokerName": "B Broker", "sellerBrokerName": "S Broker",
            "tradeTime": f"{date}T14:59:59Z"}
    base.update(kw)
    return base


def _page(rows: list[dict], total_pages: int = 1, total_items: int | None = None,
          page_index: int = 1) -> dict:
    total_items = len(rows) if total_items is None else total_items
    return {"success": True, "code": None, "message": None,
            "data": {"totalAmount": 0.0, "totalQty": 0, "totalTrades": total_items,
                     "pageIndex": page_index, "totalPages": total_pages,
                     "totalItems": total_items, "pageSize": 100, "content": rows,
                     "hasPrevious": page_index > 1,
                     "hasNext": page_index < total_pages}}


def _empty() -> dict:
    return _page([], total_pages=0, total_items=0)


def _limiter(rate: float = 1000.0) -> sharehub.RateLimiter:
    return sharehub.RateLimiter(rate)


# ------------------------------------------------------------------ parse

def test_parse_page1_fixture() -> None:
    rows, total_pages, total_items = sharehub.parse_page(_load("sharehub_page1_20230802.json"))
    assert (total_pages, total_items) == (1, 3)
    assert [r["contractId"] for r in rows] == [
        2023080201017191, 2023080204008278, 2023080201017190]
    assert rows[0]["contractQuantity"] == 10  # kept exactly as received


def test_parse_empty_fixture() -> None:
    rows, total_pages, total_items = sharehub.parse_page(_load("sharehub_empty.json"))
    assert (rows, total_pages, total_items) == ([], 0, 0)


def test_parse_bad_shape_raises() -> None:
    with pytest.raises(ValueError):
        sharehub.parse_page({"data": {}})
    with pytest.raises(ValueError):
        sharehub.parse_page({"data": {"content": [{"symbol": "X"}],
                                       "totalPages": 1, "totalItems": 1}})


def test_validate_day_ok_counts_and_dates() -> None:
    rows = [_row(i) for i in range(1, 6)]
    ok, unique, reason = sharehub.validate_day(rows, 5, "2023-08-02")
    assert (ok, unique, reason) == (True, 5, None)


def test_validate_day_totalitems_mismatch() -> None:
    rows = [_row(i) for i in range(1, 5)]
    ok, unique, reason = sharehub.validate_day(rows, 5, "2023-08-02")
    assert ok is False and unique == 4 and "totalItems" in reason


def test_validate_day_duplicates_collapse() -> None:
    rows = [_row(1), _row(2), _row(2)]
    ok, unique, reason = sharehub.validate_day(rows, 3, "2023-08-02")
    assert ok is False and unique == 2


def test_validate_day_wrong_date() -> None:
    rows = [_row(1), _row(2, businessDate="2023-08-03T00:00:00Z")]
    ok, _, reason = sharehub.validate_day(rows, 2, "2023-08-02")
    assert ok is False and "2023-08-03" in reason


# -------------------------------------------------------------- fetch_day

def test_fetch_page_uses_page_not_currentpage() -> None:
    client = FakeClient({("2023-08-02", 2): _page([_row(9)])})
    sharehub.fetch_page(client, "2023-08-02", 2, _limiter())
    assert client.calls == [{"Size": 100, "page": 2, "date": "2023-08-02"}]
    assert "currentPage" not in client.calls[0]


def test_fetch_day_empty() -> None:
    client = FakeClient({("2023-08-02", 1): _load("sharehub_empty.json")})
    res = sharehub.fetch_day(client, "2023-08-02", _limiter(), sharehub.BlockTracker())
    assert res.status == "empty" and res.rows == []
    assert client.calls == [{"Size": 100, "page": 1, "date": "2023-08-02"}]


def test_fetch_day_done_multipage_uses_page_param() -> None:
    pages = {("2023-08-02", p): _page([_row((p - 1) * 2 + i) for i in (1, 2)],
                                      total_pages=3, total_items=5, page_index=p)
             for p in (1, 2)}
    pages[("2023-08-02", 3)] = _page([_row(5)], total_pages=3, total_items=5,
                                     page_index=3)
    client = FakeClient(pages)
    res = sharehub.fetch_day(client, "2023-08-02", _limiter(),
                             sharehub.BlockTracker(), page_workers=2)
    assert res.status == "done" and len(res.rows) == 5 and res.last_page == 3
    assert sorted(c["page"] for c in client.calls) == [1, 2, 3]


def test_fetch_day_partial_on_totalitems_mismatch() -> None:
    pages = {("2023-08-02", p): _page([_row(p)], total_pages=2, total_items=5,
                                      page_index=p) for p in (1, 2)}
    client = FakeClient(pages)
    res = sharehub.fetch_day(client, "2023-08-02", _limiter(),
                             sharehub.BlockTracker(), page_workers=1)
    assert res.status == "partial" and "totalItems" in res.error


def test_fetch_day_partial_on_wrong_date() -> None:
    client = FakeClient({("2023-08-02", 1): _load("sharehub_wrongdate.json")})
    res = sharehub.fetch_day(client, "2023-08-02", _limiter(), sharehub.BlockTracker())
    assert res.status == "partial" and "businessDate" in res.error


def test_fetch_day_retries_5xx(monkeypatch) -> None:
    monkeypatch.setattr(sharehub.time, "sleep", lambda s: None)
    day = _page([_row(1), _row(2)])
    client = FakeClient({("2023-08-02", 1): [("status", 500), day]})
    res = sharehub.fetch_day(client, "2023-08-02", _limiter(), sharehub.BlockTracker())
    assert res.status == "done" and len(res.rows) == 2
    assert len(client.calls) == 2


def test_fetch_day_block_halves_rate(monkeypatch) -> None:
    monkeypatch.setattr(sharehub, "BLOCK_PAUSE", 0.0)
    client = FakeClient({("2023-08-02", 1): [("status", 403), _load("sharehub_empty.json")]})
    limiter = sharehub.RateLimiter(4.0)
    res = sharehub.fetch_day(client, "2023-08-02", limiter, sharehub.BlockTracker())
    assert res.status == "empty"  # retried after the block, recovered
    assert limiter.rate == 2.0


# ------------------------------------------------------- frame + manifest

def test_rows_to_frame_preserves_values() -> None:
    rows = _load("sharehub_page1_20230802.json")["data"]["content"]
    frame = sharehub.rows_to_frame(rows, sharehub.utcnow())
    assert frame.columns == sharehub.RAW_COLUMNS
    assert frame.schema["contractId"] == pl.Int64
    assert frame["contractQuantity"].to_list() == [10, 400, 10]
    assert frame["buyerMemberId"].to_list() == ["35", "17", "46"]
    assert frame["businessDate"].dt.date().to_list() == [
        sharehub.dt.date(2023, 8, 2)] * 3


def test_write_day_and_manifest_roundtrip(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    now = sharehub.utcnow()
    rows = _load("sharehub_page1_20230802.json")["data"]["content"]
    path = sharehub.write_day("2023-08-02", sharehub.rows_to_frame(rows, now))
    assert path.endswith("sharehub/floorsheet/2023-08-02.parquet")
    assert pl.read_parquet(path).height == 3
    sharehub.append_manifest("2023-08-02", 3, 1, "done", None, now)
    sharehub.append_manifest("2023-08-05", 0, 0, "empty", None, now)
    m = sharehub.read_manifest()
    assert m.height == 2
    assert sharehub.manifest_done_dates() == {"2023-08-02", "2023-08-05"}


def test_manifest_written_only_after_file(tmp_path, monkeypatch) -> None:
    """Crash-safety: the manifest row for a day is appended only after its
    parquet file is written."""
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(sharehub.time, "sleep", lambda s: None)
    order: list[str] = []
    real_write, real_append = sharehub.write_day, sharehub.append_manifest

    def spy_write(date_key: str, frame) -> str:
        order.append(f"file:{date_key}")
        return real_write(date_key, frame)

    def spy_append(date_key: str, *a) -> None:
        order.append(f"manifest:{date_key}")
        return real_append(date_key, *a)

    monkeypatch.setattr(sharehub, "write_day", spy_write)
    monkeypatch.setattr(sharehub, "append_manifest", spy_append)
    day = _page([_row(1), _row(2)])
    client = FakeClient({("2023-08-02", 1): day})
    sharehub.run_range("2023-08-02", "2023-08-02", workers=1, rate=1000.0,
                       page_workers=1, client_factory=lambda: client)
    assert order == ["file:2023-08-02", "manifest:2023-08-02"]


def test_resume_skips_done_and_empty(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(sharehub.time, "sleep", lambda s: None)
    now = sharehub.utcnow()
    sharehub.append_manifest("2023-08-01", 4, 1, "done", None, now)
    sharehub.append_manifest("2023-08-02", 0, 0, "empty", None, now)
    day = _page([_row(1, "2023-08-03"), _row(2, "2023-08-03")])
    client = FakeClient({("2023-08-03", 1): day})
    out = sharehub.run_range("2023-08-01", "2023-08-03", workers=1, rate=1000.0,
                             page_workers=1, client_factory=lambda: client)
    assert [c["date"] for c in client.calls] == ["2023-08-03"]
    assert out["stats"] == {"done": 1, "partial": 0, "empty": 0, "failed": 0}
    assert out["per_year"] == {"2023": 2}
    assert (tmp_path / "sharehub" / "floorsheet" / "2023-08-03.parquet").exists()


def test_skip_clean_complete_days(tmp_path, monkeypatch) -> None:
    """Days whose clean file already has rows >= expected are not fetched."""
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(sharehub.time, "sleep", lambda s: None)
    clean_dir = tmp_path / "clean" / "floorsheet" / "year=2023"
    clean_dir.mkdir(parents=True)
    pl.DataFrame({"a": range(10)}).write_parquet(clean_dir / "2023-08-01.parquet")
    monkeypatch.setattr(sharehub, "read_counts_n", lambda: {"2023-08-01": 10})
    monkeypatch.setattr(sharehub, "read_viking_gaps", lambda: {})
    day = _page([_row(1)])
    client = FakeClient({("2023-08-01", 1): day})
    out = sharehub.run_range("2023-08-01", "2023-08-01", workers=1, rate=1000.0,
                             page_workers=1, client_factory=lambda: client)
    assert client.calls == []  # clean-complete: nothing to gain
    assert out["clean_skipped"] == ["2023-08-01"]
    assert out["stats"] == {"done": 0, "partial": 0, "empty": 0, "failed": 0}


# ------------------------------------------------------------ limiter etc

def test_rate_limiter_paces() -> None:
    limiter = sharehub.RateLimiter(5.0)
    t0 = time.monotonic()
    for _ in range(6):
        limiter.wait()
    assert time.monotonic() - t0 >= 0.9  # 1 free token, then 5 @ 0.2 s


def test_rate_limiter_pause_and_stop() -> None:
    limiter = sharehub.RateLimiter(1000.0)
    limiter.pause(0.2)
    t0 = time.monotonic()
    limiter.wait()
    assert time.monotonic() - t0 >= 0.15
    limiter.set_rate(4.0)
    assert limiter.rate == 4.0
    limiter.stop()
    with pytest.raises(sharehub.StopRun):
        limiter.wait()


def test_block_tracker_stops_at_three() -> None:
    tracker = sharehub.BlockTracker()
    assert not tracker.should_stop()
    tracker.record()
    tracker.record()
    assert not tracker.should_stop()
    tracker.record()
    assert tracker.should_stop()


def test_cli_args() -> None:
    args = sharehub._parse_args(["--from", "2023-06-27", "--to", "2023-12-31",
                                 "--workers", "4"])
    assert (args.from_date, args.to_date, args.workers) == ("2023-06-27", "2023-12-31", 4)
    assert args.rate == 5.0  # default: margin under the tested safe 6
    assert args.include_complete is False
    assert sharehub._parse_args(["--from", "2023-06-27", "--to", "2023-12-31",
                                 "--order", "date"]).order == "date"
    assert sharehub._parse_args(["--from", "2024-01-01", "--to", "2024-12-31",
                                 "--include-complete"]).include_complete is True


def test_include_complete_disables_clean_skip(tmp_path, monkeypatch) -> None:
    """--include-complete fetches even clean-complete days (2024 HF case)."""
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(sharehub.time, "sleep", lambda s: None)
    clean_dir = tmp_path / "clean" / "floorsheet" / "year=2024"
    clean_dir.mkdir(parents=True)
    pl.DataFrame({"a": range(10)}).write_parquet(clean_dir / "2024-01-01.parquet")
    monkeypatch.setattr(sharehub, "read_counts_n", lambda: {"2024-01-01": 10})
    monkeypatch.setattr(sharehub, "read_viking_gaps", lambda: {})
    day = _page([_row(1, "2024-01-01")])
    client = FakeClient({("2024-01-01", 1): day})
    out = sharehub.run_range("2024-01-01", "2024-01-01", workers=1, rate=1000.0,
                             page_workers=1, client_factory=lambda: client,
                             include_complete=True)
    assert [c["date"] for c in client.calls] == ["2024-01-01"]
    assert out["clean_skipped"] == []
    assert out["stats"]["done"] == 1


def test_order_days_groups() -> None:
    counts = {"d1": 1000, "d2": 1000, "d3": 1000, "d4": 1000}
    vlog = {"d2": (900, 1000),   # gap 10%
            "d3": (500, 1000),   # gap 50% -> first among gapped
            "d4": (0, 1000)}     # fetched 0 = no loaded day -> group 1
    ordered = sharehub.order_days(["d1", "d2", "d3", "d4", "d5"], counts, vlog)
    assert [d for d, _ in ordered] == ["d1", "d4", "d3", "d2", "d5"]
    assert ordered[2] == ("d3", pytest.approx(0.5))


def test_rss_mb_positive() -> None:
    assert sharehub.rss_mb() > 0


def test_rss_guard_trips_cleanly(tmp_path, monkeypatch) -> None:
    """Tiny limit forces a trip: exit 75, manifest holds only finished days."""
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(sharehub.time, "sleep", lambda s: None)
    client = FakeClient({(f"2023-08-0{d}", 1):
                         _page([_row(1, f"2023-08-0{d}"), _row(2, f"2023-08-0{d}")])
                         for d in (1, 2, 3)})
    out = sharehub.run_range("2023-08-01", "2023-08-03", workers=1, rate=1000.0,
                             page_workers=1, client_factory=lambda: client,
                             rss_every=1, rss_limit_mb=0.0001)
    assert out["exit_code"] == 75  # supervisor restarts; resume is safe
    m = sharehub.read_manifest()
    assert m.filter(pl.col("status") == "done").height >= 1
    assert set(m["status"].to_list()) <= {"done", "empty"}  # no failed rows from the stop
