"""Tests: chukul parser, validation math, resume/skip, rate limiter (STEP4B).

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
from nepse.sources import chukul

FIX = pathlib.Path("tests/fixtures")


def _load(name: str) -> dict:
    return json.loads((FIX / name).read_text())


# ------------------------------------------------------------------ fakes

class FakeResponse:
    def __init__(self, status_code: int, payload: dict | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.request = httpx.Request("GET", "https://chukul.test/")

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

    Outcome: dict (200 + json), ("status", N) (HTTP N), or an Exception to raise.
    The last outcome repeats, so retries can succeed after failures.
    With ``builder``, each call builds a FRESH payload via builder(date, page)
    (like a real HTTP client parsing fresh JSON per response).
    """

    def __init__(self, pages: dict | None = None, builder=None) -> None:
        pages = pages or {}
        self.pages = {k: (v if isinstance(v, list) else [v]) for k, v in pages.items()}
        self.builder = builder
        self.calls: list[tuple[str, int]] = []
        self.closed = False

    def get(self, url: str, params: dict | None = None, timeout: float = 30) -> FakeResponse:
        date, page = params["date"], params["page"]
        self.calls.append((date, page))
        if self.builder is not None:
            return FakeResponse(200, self.builder(date, page))
        outcomes = self.pages.get((date, page), [{"data": [], "last_page": 1}])
        out = outcomes[0] if len(outcomes) == 1 else outcomes.pop(0)
        if isinstance(out, dict):
            return FakeResponse(200, out)
        if isinstance(out, tuple) and out[0] == "status":
            return FakeResponse(out[1])
        raise out

    def close(self) -> None:
        self.closed = True


def _row(txn: str, **kw) -> dict:
    base = {"transaction": txn, "symbol": "NABIL", "buyer": "58", "seller": "26",
            "quantity": 10.0, "rate": 100.0, "amount": 1000.0}
    base.update(kw)
    return base


def _limiter(rate: float = 1000.0) -> chukul.RateLimiter:
    return chukul.RateLimiter(rate)


# ------------------------------------------------------------------ parse

def test_parse_page1_fixture() -> None:
    rows, last_page = chukul.parse_page(_load("chukul_page1_20230615.json"))
    assert last_page == 106
    assert [r["transaction"] for r in rows] == [
        "2023061504015328", "2023061505003432", "2023061503002207"]
    assert rows[0]["quantity"] == 10.0  # kept exactly as received


def test_parse_empty_fixture() -> None:
    rows, last_page = chukul.parse_page(_load("chukul_empty_20230617.json"))
    assert rows == [] and last_page == 1


def test_parse_bad_shape_raises() -> None:
    with pytest.raises(ValueError):
        chukul.parse_page({"data": []})
    with pytest.raises(ValueError):
        chukul.parse_page({"data": [{"symbol": "X"}], "last_page": 1})


def test_expected_total_math() -> None:
    assert chukul.expected_total(106, 314) == 105 * 500 + 314 == 52814
    assert chukul.expected_total(1, 7) == 7
    assert chukul.expected_total(1, 0) == 0


def test_validate_day_ok_and_duplicates() -> None:
    rows = [_row(f"t{i}") for i in range(5)]
    ok, unique, expected = chukul.validate_day(rows, 3, 1, page_size=2)
    assert (ok, unique, expected) == (True, 5, 5)
    dup = rows[:4] + [rows[0]]  # 5 entries, 4 unique vs 5 expected
    ok, unique, _ = chukul.validate_day(dup, 3, 1, page_size=2)
    assert ok is False and unique == 4


# -------------------------------------------------------------- fetch_day

def test_fetch_day_empty(monkeypatch) -> None:
    monkeypatch.setattr(chukul, "PAGE_SIZE", 500)
    client = FakeClient({("2023-06-17", 1): _load("chukul_empty_20230617.json")})
    res = chukul.fetch_day(client, "2023-06-17", _limiter(), chukul.BlockTracker())
    assert res.status == "empty" and res.rows == []
    assert client.calls == [("2023-06-17", 1)]


def test_fetch_day_done_multipage(monkeypatch) -> None:
    monkeypatch.setattr(chukul, "PAGE_SIZE", 2)
    pages = {( "2023-06-15", p): {"data": [_row(f"t{(p - 1) * 2 + i}")
                                          for i in range(2 if p < 3 else 1)],
                                  "last_page": 3}
             for p in (1, 2, 3)}
    client = FakeClient(pages)
    res = chukul.fetch_day(client, "2023-06-15", _limiter(), chukul.BlockTracker(),
                           page_workers=2)
    assert res.status == "done" and len(res.rows) == 5 and res.last_page == 3


def test_fetch_day_retries_5xx(monkeypatch) -> None:
    monkeypatch.setattr(chukul, "PAGE_SIZE", 2)
    monkeypatch.setattr(chukul.time, "sleep", lambda s: None)
    pages = {("2023-06-15", 1): {"data": [_row("t0"), _row("t1")], "last_page": 1}}
    client = FakeClient({("2023-06-15", 1): [("status", 500), pages[("2023-06-15", 1)]]})
    res = chukul.fetch_day(client, "2023-06-15", _limiter(), chukul.BlockTracker())
    assert res.status == "done" and len(res.rows) == 2
    assert client.calls.count(("2023-06-15", 1)) == 2


def test_fetch_day_partial_on_mismatch(monkeypatch) -> None:
    monkeypatch.setattr(chukul, "PAGE_SIZE", 2)
    # last page claims lp=3 but only 1 row on last page while dup collapses unique
    client = FakeClient({
        ("2023-06-15", 1): {"data": [_row("t0"), _row("t1")], "last_page": 3},
        ("2023-06-15", 2): {"data": [_row("t2"), _row("t2")], "last_page": 3},
        ("2023-06-15", 3): {"data": [_row("t3")], "last_page": 3},
    })
    res = chukul.fetch_day(client, "2023-06-15", _limiter(), chukul.BlockTracker(),
                           page_workers=2)
    assert res.status == "partial" and "mismatch" in res.error


def test_fetch_day_block_halves_rate(monkeypatch) -> None:
    monkeypatch.setattr(chukul, "PAGE_SIZE", 500)
    monkeypatch.setattr(chukul, "BLOCK_PAUSE", 0.0)
    client = FakeClient({("2023-06-15", 1): [("status", 403),
                                             {"data": [], "last_page": 1}]})
    limiter = chukul.RateLimiter(4.0)
    res = chukul.fetch_day(client, "2023-06-15", limiter, chukul.BlockTracker())
    assert res.status == "empty"  # retried after the block, recovered
    assert limiter.rate == 2.0


# ------------------------------------------------------- frame + manifest

def test_rows_to_frame_preserves_values() -> None:
    rows = _load("chukul_page1_20230615.json")["data"]
    frame = chukul.rows_to_frame(rows, chukul.utcnow())
    assert frame.columns == chukul.RAW_COLUMNS
    assert frame.schema["transaction"] == pl.String
    assert frame["quantity"].to_list() == [10.0, 10.0, 11.0]
    assert frame["buyer"].to_list() == ["13", "18", "43"]


def test_write_day_and_manifest_roundtrip(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    now = chukul.utcnow()
    path = chukul.write_day("2023-06-15", chukul.rows_to_frame(
        _load("chukul_page1_20230615.json")["data"], now))
    assert path.endswith("chukul/floorsheet/2023-06-15.parquet")
    assert pl.read_parquet(path).height == 3
    chukul.append_manifest("2023-06-15", 3, 106, "done", None, now)
    chukul.append_manifest("2023-06-17", 0, 1, "empty", None, now)
    m = chukul.read_manifest()
    assert m.height == 2
    assert chukul.manifest_done_dates() == {"2023-06-15", "2023-06-17"}


def test_resume_skips_done_and_empty(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(chukul, "PAGE_SIZE", 2)
    monkeypatch.setattr(chukul.time, "sleep", lambda s: None)
    now = chukul.utcnow()
    chukul.append_manifest("2023-06-13", 4, 2, "done", None, now)
    chukul.append_manifest("2023-06-14", 0, 1, "empty", None, now)
    day = {"data": [_row("a"), _row("b")], "last_page": 1}
    client = FakeClient({("2023-06-15", 1): day})
    out = chukul.run_range("2023-06-13", "2023-06-15", workers=1, rate=1000.0,
                           page_workers=1, client_factory=lambda: client)
    assert [c[0] for c in client.calls] == ["2023-06-15"]  # done/empty skipped
    assert out["stats"] == {"done": 1, "partial": 0, "empty": 0, "failed": 0}
    assert out["per_year"] == {"2023": 2}
    assert (tmp_path / "chukul" / "floorsheet" / "2023-06-15.parquet").exists()


# ------------------------------------------------------------ limiter etc

def test_rate_limiter_paces() -> None:
    limiter = chukul.RateLimiter(5.0)
    t0 = time.monotonic()
    for _ in range(6):
        limiter.wait()
    assert time.monotonic() - t0 >= 0.9  # 1 free token, then 5 @ 0.2 s


def test_rate_limiter_pause_and_stop() -> None:
    limiter = chukul.RateLimiter(1000.0)
    limiter.pause(0.2)
    t0 = time.monotonic()
    limiter.wait()
    assert time.monotonic() - t0 >= 0.15
    limiter.set_rate(4.0)
    assert limiter.rate == 4.0
    limiter.stop()
    with pytest.raises(chukul.StopRun):
        limiter.wait()


def test_block_tracker_stops_at_three() -> None:
    tracker = chukul.BlockTracker()
    assert not tracker.should_stop()
    tracker.record()
    tracker.record()
    assert not tracker.should_stop()
    tracker.record()
    assert tracker.should_stop()


def test_block_tracker_prunes_old() -> None:
    tracker = chukul.BlockTracker(window=0.001)
    tracker.record()
    time.sleep(0.01)
    assert tracker.count() == 0 and not tracker.should_stop()


def test_cli_args() -> None:
    args = chukul._parse_args(["--from", "2022-01-25", "--to", "2023-12-31", "--workers", "4"])
    assert (args.from_date, args.to_date, args.workers) == ("2022-01-25", "2023-12-31", 4)
    assert chukul._parse_args(["--from", "2022-01-25", "--to", "2023-12-31",
                               "--order", "date"]).order == "date"
    assert chukul._parse_args(["--from", "2022-01-25", "--to",
                               "2023-12-31"]).order == "gap"


def test_order_days_groups() -> None:
    counts = {"d1": 1000, "d2": 1000, "d3": 1000, "d4": 1000}
    vlog = {"d2": (900, 1000),   # gap 10%
            "d3": (500, 1000),   # gap 50% -> first among gapped
            "d4": (0, 1000)}     # fetched 0 = no loaded day -> group 1
    ordered = chukul.order_days(["d1", "d2", "d3", "d4", "d5"], counts, vlog)
    assert [d for d, _ in ordered] == ["d1", "d4", "d3", "d2", "d5"]
    assert ordered[2] == ("d3", pytest.approx(0.5))


def test_order_days_unknown_gap_sorts_last() -> None:
    vlog = {"d1": (100, None), "d2": (900, 1000)}
    ordered = chukul.order_days(["d1", "d2"], {}, vlog)
    assert [d for d, _ in ordered] == ["d2", "d1"]
    assert ordered[1][1] is None and chukul._gap_str(None) == " gap=n/a"
    assert chukul._gap_str(0.023) == " gap=2.3%"


def test_run_range_gap_order_and_log(tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(chukul, "PAGE_SIZE", 2)
    monkeypatch.setattr(chukul.time, "sleep", lambda s: None)
    monkeypatch.setattr(chukul, "read_counts_n",
                        lambda: {"2023-06-13": 100, "2023-06-14": 100})
    monkeypatch.setattr(chukul, "read_viking_gaps",
                        lambda: {"2023-06-14": (90, 100)})  # gap 10%, fetched 2nd
    day = {"data": [_row("a"), _row("b")], "last_page": 1}
    client = FakeClient({("2023-06-13", 1): day, ("2023-06-14", 1): day})
    out = chukul.run_range("2023-06-13", "2023-06-14", workers=1, rate=1000.0,
                           page_workers=1, client_factory=lambda: client)
    assert [c[0] for c in client.calls] == ["2023-06-13", "2023-06-14"]
    assert out["stats"]["done"] == 2
    log = capsys.readouterr().out
    assert "order=gap" in log and "gap=10.0%" in log and "gap=n/a" in log


def test_rss_mb_positive() -> None:
    assert chukul.rss_mb() > 0


def test_rss_guard_trips_cleanly(tmp_path, monkeypatch) -> None:
    """Tiny limit forces a trip: exit 75, manifest holds only finished days."""
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(chukul, "PAGE_SIZE", 2)
    monkeypatch.setattr(chukul.time, "sleep", lambda s: None)
    day = {"data": [_row("a"), _row("b")], "last_page": 1}
    client = FakeClient({(f"2023-06-{d:02d}", 1): day for d in (13, 14, 15)})
    out = chukul.run_range("2023-06-13", "2023-06-15", workers=1, rate=1000.0,
                           page_workers=1, client_factory=lambda: client,
                           rss_every=1, rss_limit_mb=0.0001)
    assert out["exit_code"] == 75  # supervisor restarts; resume is safe
    m = chukul.read_manifest()
    assert m.filter(pl.col("status") == "done").height >= 1
    assert set(m["status"].to_list()) <= {"done", "empty"}  # no failed rows from the stop


def test_no_per_day_retention(tmp_path, monkeypatch) -> None:
    """Leak regression: finished days' rows must not accumulate (2026-09-23).

    The builder serves FRESH dicts per call (like real HTTP JSON parsing), so
    any per-day retention shows up in the tracemalloc peak mid-run.
    """
    import tracemalloc

    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(chukul, "PAGE_SIZE", 500)
    monkeypatch.setattr(chukul.time, "sleep", lambda s: None)

    def builder(date: str, page: int) -> dict:
        return {"data": [_row(f"{date}-{page}-{i}") for i in range(500)],
                "last_page": 6}

    client = FakeClient(builder=builder)
    tracemalloc.start()
    chukul.run_range("2023-06-10", "2023-06-19", workers=2, rate=10000.0,
                     page_workers=2, client_factory=lambda: client, rss_every=100)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    # 10 days x 3000 fresh dicts (~15 MB) stay referenced without the del fix;
    # fixed, the peak is ~2 in-flight days. 10 MB splits the two ~2x either way.
    assert peak < 10_000_000, f"peak {peak / 1e6:.1f} MB suggests per-day retention"
