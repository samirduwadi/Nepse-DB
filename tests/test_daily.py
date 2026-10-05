"""Tests: ``nepse daily`` (step 6.2). Synthetic data, no network."""
from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from nepse import calendar, config, daily, ingest_log, schema, storage
from nepse import ohlcv as ohl
from nepse.sources import adjust
from nepse.sources import daily_totals as dtot


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    yield


def d(s: str) -> dt.date:
    return dt.date.fromisoformat(s)


# ------------------------------------------------------------ pending days

def _done_to(last: str, holidays: dict | None = None) -> set[dt.date]:
    """Every expected day from March 2026 to ``last`` already done."""
    return set(calendar.expected_trading_days(d("2026-03-01"), d(last), holidays or {}))


def test_pending_days_after_last_done() -> None:
    done = _done_to("2026-10-02")
    # Mon-Fri week since 2026-04-10; 10-03/10-04 are a weekend.
    got = daily.pending_days(d("2026-10-06"), done, {}, include_today=False)
    assert got == [d("2026-10-05")]
    got = daily.pending_days(d("2026-10-06"), done, {}, include_today=True)
    assert got == [d("2026-10-05"), d("2026-10-06")]


def test_pending_days_skips_holidays_and_nothing_pending() -> None:
    done = _done_to("2026-10-02")
    hol = {d("2026-10-05"): "holiday"}
    assert daily.pending_days(d("2026-10-05"), done, hol, include_today=True) == []
    assert daily.pending_days(d("2026-10-05"), done | {d("2026-10-05")}, {}, True) == []
    # today not final: the same day is not pending
    assert daily.pending_days(d("2026-10-05"), done, {}, include_today=False) == []


def test_pending_days_retries_a_rolled_back_day_before_the_last_done() -> None:
    done = _done_to("2026-10-05") - {d("2026-10-02")}  # 10-02 failed verification earlier
    got = daily.pending_days(d("2026-10-06"), done, {}, include_today=False)
    assert got == [d("2026-10-02")]


def test_pending_days_old_sunday_week_and_valid_from() -> None:
    # Sun-Thu before 2026-04-10: 2026-04-05 (Sunday) is a trading day.
    done = _done_to("2026-04-02")
    got = daily.pending_days(d("2026-04-07"), done, {}, include_today=False)
    assert got == [d("2026-04-05"), d("2026-04-06")]
    with pytest.raises(ValueError):
        calendar.expected_trading_days(d("2024-12-31"), d("2025-01-05"), {})


def test_done_days_reads_floorsheet_done_rows_only() -> None:
    log = pl.DataFrame(
        {"source": ["a", "a", "a", "a"], "table_name": ["floorsheet"] * 3 + ["ohlcv"],
         "partition_key": ["2026-10-01", "2026-10-02", "junk", "2026-10-03"],
         "status": ["done", "partial", "done", "done"], "rows_fetched": [1] * 4,
         "rows_expected": [1] * 4, "fetched_at": [schema.utcnow()] * 4, "error": [None] * 4},
        schema=schema.INGEST_LOG_SCHEMA)
    assert daily.done_days(log) == {d("2026-10-01")}
    assert daily.done_days(pl.DataFrame(schema=schema.INGEST_LOG_SCHEMA)) == set()


def test_today_npt_uses_nepal_time() -> None:
    late = dt.datetime(2026, 10, 5, 19, 0, tzinfo=dt.UTC)  # 00:45 NPT next day
    assert daily.today_npt(late) == d("2026-10-06")
    assert daily.today_npt(dt.datetime(2026, 10, 5, 10, 0, tzinfo=dt.UTC)) == d("2026-10-05")


# ------------------------------------------------------------- acceptance

FP = (100, 5000, Decimal("123456.70"))


def test_accept_needs_two_matching_sources() -> None:
    ok, matched = daily.accept_day(FP, {"sharehub": (100, 5000, Decimal("123456.70")),
                                        "nepsetrading": (100, 5000, Decimal("123456.71"))})
    assert ok and matched == ["nepsetrading", "sharehub"]  # amount within 0.01
    ok, matched = daily.accept_day(FP, {"sharehub": (100, 5000, Decimal("123456.70")),
                                        "nepsetrading": (99, 5000, Decimal("123456.70"))})
    assert not ok and matched == ["sharehub"]  # count differs
    ok, _ = daily.accept_day(FP, {"sharehub": (100, 5001, Decimal("123456.70")),
                                  "nepalstock": (100, 5000, Decimal("123456.80"))})
    assert not ok  # quantity differs / amount off by more than 0.01
    assert daily.accept_day(FP, {}) == (False, [])


# ------------------------------------------------------------------- ntfy

def test_ntfy_message_ok_and_failed() -> None:
    title, msg, high = daily.ntfy_message([d("2026-10-05")], [], None)
    assert (title, high) == ("NEPSE daily OK", False) and "2026-10-05" in msg
    title, msg, high = daily.ntfy_message([], [d("2026-10-05")], None)
    assert title == "NEPSE daily FAILED" and high and "failed verification" in msg
    title, msg, high = daily.ntfy_message([], [], "RuntimeError: boom")
    assert title == "NEPSE daily FAILED" and "boom" in msg


def test_notify_posts_only_with_topic(monkeypatch) -> None:
    calls: list[tuple] = []

    def post(url, content=None, headers=None, timeout=None):  # noqa: ANN001, ANN202
        calls.append((url, content, headers))

    monkeypatch.delenv("NTFY_TOPIC", raising=False)
    assert daily.notify("t", "m", False, post=post) is False and not calls
    monkeypatch.setenv("NTFY_TOPIC", "my-topic")
    assert daily.notify("NEPSE daily FAILED", "oops", True, post=post)
    url, content, headers = calls[0]
    assert url == "https://ntfy.sh/my-topic" and content == b"oops"
    assert headers == {"Title": "NEPSE daily FAILED", "Priority": "high"}
    assert daily.notify("NEPSE daily OK", "fine", False, post=post)
    assert "Priority" not in calls[1][2]

    def boom(*a, **k):  # noqa: ANN002, ANN003, ANN202
        raise OSError("down")

    assert daily.notify("t", "m", False, post=boom) is False  # never raises


def test_write_summary_to_github_step_summary(tmp_path, monkeypatch) -> None:
    out = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(out))
    rep = daily.Report()
    rep.day_ok(d("2026-10-05"), (3, 30, Decimal("9.50")), ["nepalstock", "sharehub"])
    daily.write_summary(rep)
    text = out.read_text()
    assert "2026-10-05 OK rows=3 amount=9.50 sources=nepalstock+sharehub" in text
    assert "total: 1 accepted, 0 failed" in text


# ------------------------------------------------ market summary / totals

def test_parse_market_summary_sample() -> None:
    sample = Path(__file__).parents[1] / "docs" / "samples" / "calendar" / "nepalstock_market_summary.json"
    got = calendar.parse_market_summary(json.loads(sample.read_text()))
    assert got == (44777, 9003388, Decimal("3279509836.32"))
    with pytest.raises(ValueError):
        calendar.parse_market_summary([{"detail": "Total Transactions", "value": 1}])


def test_remove_dates_replaces_old_rows() -> None:
    dtot.flush_batch("sharehub", [(d("2026-10-01"), 1, 2, Decimal("3")),
                                  (d("2026-10-02"), 4, 5, Decimal("6"))])
    assert dtot.remove_dates("sharehub", [d("2026-10-02"), d("2026-10-09")]) == 1
    assert dtot.existing_dates("sharehub") == {d("2026-10-01")}
    assert dtot.remove_dates("nepsetrading", [d("2026-10-02")]) == 0  # no table yet


# ------------------------------------------------- incremental OHLCV build

def _day_rows(day: dt.date, n: int, rate0: float) -> pl.DataFrame:
    rows = []
    for i in range(n):
        sym = ["NABIL", "NICA"][i % 2]
        rate = rate0 + i
        rows.append({
            "contract_id": f"{day:%Y%m%d}{i:04d}", "trade_date": day,
            "trade_time": dt.time(10, i), "symbol": sym, "buyer_broker": "58",
            "seller_broker": "26", "quantity": 10 + i, "rate": f"{rate:.2f}",
            "amount": f"{rate * (10 + i):.2f}", "source": "sharehub",
            "ingested_at": schema.utcnow()})
    return pl.DataFrame(rows).select(schema.FLOORSHEET_COLUMNS).cast(
        schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]


def _write_day(day: dt.date, n: int = 6, rate0: float = 100.0) -> None:
    storage.write_clean_day(_day_rows(day, n, rate0), "floorsheet", day.year,
                            day.isoformat(), pk=["contract_id"])


def _ofl(year: int) -> pl.DataFrame:
    return pl.read_parquet(config.CLEAN_DIR / "ohlcv_floorsheet" / f"year={year}" / "data.parquet")


def test_incremental_ohlcv_floorsheet_equals_full_build_and_keeps_other_days() -> None:
    days = [d("2026-09-28"), d("2026-09-29"), d("2026-09-30"), d("2026-10-01")]
    for i, day in enumerate(days):
        _write_day(day, 6, 100.0 + i)
    ohl.build_floorsheet_year(2026, schema.utcnow())
    full_before = _ofl(2026)
    # New data lands for the last day; only that day's file is rebuilt, and the
    # other day files are GONE from disk (the runner restores only some months).
    _write_day(days[-1], 8, 200.0)
    for day in days[:-1]:
        storage.clean_day_path("floorsheet", 2026, day.isoformat()).unlink()
    stats = ohl.update_floorsheet_days([days[-1]], schema.utcnow())
    got = _ofl(2026)
    assert stats["days"] == 1 and got.columns == full_before.columns
    assert got.schema == full_before.schema
    keep = full_before.filter(pl.col("trade_date") != days[-1])
    assert got.filter(pl.col("trade_date") != days[-1]).equals(keep)  # untouched, incl. ingested_at
    # the replaced day equals what a full build gives for the new day file
    _write_day(days[0]); _write_day(days[1], 6, 101.0); _write_day(days[2], 6, 102.0)
    ohl.build_floorsheet_year(2026, schema.utcnow())
    cols = [c for c in got.columns if c != "ingested_at"]
    assert got.select(cols).equals(_ofl(2026).select(cols))


def test_incremental_ohlcv_floorsheet_creates_missing_year_and_empty_day() -> None:
    _write_day(d("2026-10-01"))
    ohl.update_floorsheet_days([d("2026-10-01"), d("2026-10-02")], schema.utcnow())
    assert _ofl(2026)["trade_date"].unique().to_list() == [d("2026-10-01")]
    storage.clean_day_path("floorsheet", 2026, "2026-10-01").unlink()
    ohl.update_floorsheet_days([d("2026-10-01")], schema.utcnow())  # day vanished
    assert _ofl(2026).is_empty()


def _adj_raw(symbol: str, close: float) -> None:
    p = config.RAW_DIR / "nepsetrading" / "prices_adjusted" / f"{symbol}.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"symbol": [symbol] * 2, "date": [d("2026-10-01"), d("2026-10-02")],
                  "open": [close] * 2, "high": [close] * 2, "low": [close] * 2,
                  "close": [close] * 2, "volume": [1.0, 2.0]}).write_parquet(p)


def test_adjusted_ref_partial_keeps_other_symbols() -> None:
    now = schema.utcnow()
    _adj_raw("AAA", 1.0)
    _adj_raw("BBB", 2.0)
    assert ohl.build_adjusted_ref(["AAA", "BBB"], now) == 4
    _adj_raw("AAA", 9.0)
    assert ohl.build_adjusted_ref(["AAA"], now, partial=True) == 4  # rows in the file
    got = pl.read_parquet(config.CLEAN_DIR / "ohlcv_adjusted_ref" / "data.parquet")
    assert got.height == 4
    assert got.filter(pl.col("symbol") == "AAA")["adj_close"].to_list() == [9.0, 9.0]
    assert got.filter(pl.col("symbol") == "BBB")["adj_close"].to_list() == [2.0, 2.0]


def test_history_partners_added_for_renamed_symbols() -> None:
    from nepse import symbols as sym

    sym.write(pl.DataFrame({"old_symbol": ["NIB"], "new_symbol": ["NIMB"],
                            "effective_date": [d("2022-01-01")], "event_type": ["rename"],
                            "ratio": [None], "source": ["floorsheet"],
                            "ingested_at": [schema.utcnow()]}).cast(
        schema.SYMBOL_HISTORY_SCHEMA))  # type: ignore[arg-type]
    assert ohl.with_history_partners(["NIMB", "NABIL"]) == ["NABIL", "NIB", "NIMB"]
    assert ohl.with_history_partners(["NABIL"]) == ["NABIL"]


def test_adjust_trading_dates_with_partial_floorsheet() -> None:
    for day in ("2026-09-30", "2026-10-01"):
        _write_day(d(day))
    ohl.build_floorsheet_year(2026, schema.utcnow())
    storage.clean_day_path("floorsheet", 2026, "2026-09-30").unlink()  # only 10-01 on disk
    assert adjust.trading_dates() == [d("2026-09-30"), d("2026-10-01")]


# ------------------------------------------------- process_day (mocked IO)

def _set_totals(day: dt.date, **by_source: tuple[int, int, Decimal]) -> None:
    for source, (n, q, a) in by_source.items():
        dtot.flush_batch(source, [(day, n, q, a)])


def _install_fakes(monkeypatch, day: dt.date, written: dict[str, pl.DataFrame]):
    """_fetch_raw/_merge fakes: each source 'merges' its frame into the clean day."""
    calls: list[str] = []

    def fetch(source: str, _day: dt.date) -> bool:
        calls.append(f"fetch:{source}")
        return source in written

    def merge(sources: str, _day: dt.date) -> None:
        calls.append(f"merge:{sources}")
        storage.write_clean_day(written[sources], "floorsheet", _day.year, _day.isoformat(),
                                pk=["contract_id"])
        ingest_log.append(sources, "floorsheet", _day.isoformat(), "done",
                          rows_fetched=written[sources].height)

    monkeypatch.setattr(daily, "_fetch_raw", fetch)
    monkeypatch.setattr(daily, "_merge", merge)
    return calls


def _fp_of(df: pl.DataFrame) -> tuple[int, int, Decimal]:
    return df.height, int(df["quantity"].sum()), Decimal(str(df["amount"].sum()))


def test_process_day_accepts_with_sharehub_only_when_two_totals_match(monkeypatch) -> None:
    day = d("2026-10-05")
    frame = _day_rows(day, 6, 100.0)
    n, q, a = _fp_of(frame)
    _set_totals(day, sharehub=(n, q, a), nepalstock=(n, q, a), nepsetrading=(n - 1, q, a))
    calls = _install_fakes(monkeypatch, day, {"sharehub": frame})
    rep = daily.Report()
    assert daily.process_day(day, rep)
    assert calls == ["fetch:sharehub", "merge:sharehub"]  # no fallback needed
    assert rep.accepted == [day] and "sources=nepalstock+sharehub" in rep.lines[0]
    assert rep.code == daily.EXIT_OK


def test_process_day_falls_back_to_nepsetrading(monkeypatch) -> None:
    day = d("2026-10-05")
    frame = _day_rows(day, 6, 100.0)
    n, q, a = _fp_of(frame)
    _set_totals(day, sharehub=(n, q, a), nepsetrading=(n, q, a))
    calls = _install_fakes(monkeypatch, day, {"nepsetrading": frame})  # sharehub raw not done
    rep = daily.Report()
    assert daily.process_day(day, rep)
    assert calls == ["fetch:sharehub", "fetch:nepsetrading", "merge:nepsetrading"]


def test_process_day_rolls_back_a_failed_day_and_stays_pending(monkeypatch) -> None:
    day = d("2026-10-05")
    frame = _day_rows(day, 6, 100.0)
    n, q, a = _fp_of(frame)
    _set_totals(day, sharehub=(n + 5, q, a), nepsetrading=(n + 6, q, a))  # nobody matches
    calls = _install_fakes(monkeypatch, day, {"sharehub": frame, "nepsetrading": frame})
    rep = daily.Report()
    assert not daily.process_day(day, rep)
    assert calls == ["fetch:sharehub", "merge:sharehub", "fetch:nepsetrading", "merge:nepsetrading"]
    assert not daily.clean_path(day).exists()          # no clean file left
    assert day not in daily.done_days(ingest_log.read_all())  # still pending next run
    assert rep.failed == [day] and rep.code == daily.EXIT_VERIFY and "FAILED" in rep.lines[0]


def test_process_day_failure_restores_the_previous_file(monkeypatch) -> None:
    day = d("2026-10-05")
    old = _day_rows(day, 3, 50.0)
    storage.write_clean_day(old, "floorsheet", day.year, day.isoformat(), pk=["contract_id"])
    frame = _day_rows(day, 6, 100.0)
    _set_totals(day, sharehub=(1, 1, Decimal("1")))
    _install_fakes(monkeypatch, day, {"sharehub": frame})
    assert not daily.process_day(day, daily.Report())
    assert daily.fingerprint(day) == _fp_of(old)  # a forced re-run never loses good data


def test_fingerprint_none_when_absent() -> None:
    assert daily.fingerprint(d("2026-10-05")) is None
