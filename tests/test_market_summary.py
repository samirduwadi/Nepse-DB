"""Tests for market_summary_daily + the daily snapshot hook (STEP7D). No network."""
from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from nepse import config, daily
from nepse.sources import market_summary as ms

CURRENT = [{"detail": "Total Turnover Rs:", "value": 3279509836.32},
           {"detail": "Total Traded Shares", "value": 9003388.0},
           {"detail": "Total Transactions", "value": 44777.0},
           {"detail": "Total Scrips Traded", "value": 359.0},
           {"detail": "Total Market Capitalization Rs:", "value": 4415138034376.5},
           {"detail": "Total Float Market Capitalization Rs:", "value": 1496084453662.9}]

HISTORY = [{"businessDate": "2026-10-05", "totalTurnover": 3279509836.32,
            "totalTradedShares": 9003388, "totalTransactions": 44777,
            "tradedScrips": 359},
           {"businessDate": "2026-10-02", "totalTurnover": 4293774181.11,
            "totalTradedShares": 11912550, "totalTransactions": 43685,
            "tradedScrips": 356}]


SAMPLE = Path("docs/samples/gaps/nepalstock_market_summary_history.json")


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    d = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_DIR", d)
    monkeypatch.setattr(config, "CLEAN_DIR", d / "clean")
    monkeypatch.setattr(config, "RAW_DIR", d / "raw")
    yield


def test_parse_current_all_fields() -> None:
    fields = ms.parse_current(CURRENT)
    assert fields["transactions"] == 44777
    assert fields["scrips_traded"] == 359
    assert fields["turnover"] == Decimal("3279509836.32")
    assert fields["market_cap"] == Decimal("4415138034376.50")
    assert fields["float_market_cap"] == Decimal("1496084453662.90")


def test_parse_history_two_rows() -> None:
    df = ms.parse_history(HISTORY)
    assert df.height == 2
    r = df.sort("trade_date").to_dicts()[-1]
    assert r["trade_date"] == dt.date(2026, 10, 5)
    assert r["transactions"] == 44777
    assert r["market_cap"] is None


def test_backfill_then_snapshot_preserves_caps() -> None:
    ms.backfill(HISTORY)
    assert ms.read_table().height == 2
    ms.write_snapshot(dt.date(2026, 10, 5), CURRENT)
    df = ms.read_table()
    assert df.height == 2  # upsert, not duplicate
    row = df.filter(pl.col("trade_date") == dt.date(2026, 10, 5)).to_dicts()[0]
    assert row["market_cap"] == Decimal("4415138034376.50")
    assert row["scrips_traded"] == 359


def test_backfill_does_not_clobber_existing_cap() -> None:
    ms.write_snapshot(dt.date(2026, 10, 5), CURRENT)
    ms.backfill(HISTORY)  # same date, no cap in history row
    row = ms.read_table().filter(pl.col("trade_date") == dt.date(2026, 10, 5)).to_dicts()[0]
    assert row["market_cap"] == Decimal("4415138034376.50")


def test_store_today_summary_hook(tmp_path, monkeypatch) -> None:
    rep = daily.Report()
    # not accepted -> no write
    daily.store_today_summary(dt.date(2026, 10, 5), CURRENT, [dt.date(2026, 10, 2)], rep)
    assert ms.read_table().is_empty()
    # accepted -> one row
    daily.store_today_summary(dt.date(2026, 10, 5), CURRENT, [dt.date(2026, 10, 5)], rep)
    assert ms.read_table().height == 1
    # bad payload -> warning, no exception
    rep2 = daily.Report()
    daily.store_today_summary(dt.date(2026, 10, 6), [{"detail": "x"}], [dt.date(2026, 10, 6)], rep2)
    assert rep2.warnings and ms.read_table().height == 1  # unchanged


def test_history_file_shape_matches_parser() -> None:
    if not SAMPLE.exists():
        pytest.skip("sample not present")
    payload = json.loads(SAMPLE.read_text())
    df = ms.parse_history(payload)
    assert df.height == len(payload) == 5


def _write_totals(source: str, rows: list[tuple]) -> None:
    path = Path(config.CLEAN_DIR) / "floorsheet_daily_totals" / f"{source}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame([{"source": source, "trade_date": d, "trades": t, "quantity": q,
                   "amount": a, "fetched_at": dt.datetime(2026, 10, 6, tzinfo=dt.UTC)}
                  for d, t, q, a in rows]).write_parquet(path)


def test_verify_counts_a_match_and_lists_the_mismatch() -> None:
    ms.backfill(HISTORY)  # 2026-10-05 (44777, 9003388, 3279509836.32), 2026-10-02
    _write_totals("sharehub", [
        (dt.date(2026, 10, 5), 44777, 9003388, Decimal("3279509836.32")),
        (dt.date(2026, 10, 2), 43684, 11912551, Decimal("4293774181.11")),
    ])
    out = ms.verify_against_totals()
    assert out["overlap_rows"] == 2
    assert out["match"] == 1
    assert out["match_by_field"]["transactions"] == 1
    assert [m["trade_date"] for m in out["mismatches"]] == [dt.date(2026, 10, 2)]


def test_verify_prefers_nepalstock_totals_over_sharehub() -> None:
    ms.backfill(HISTORY)
    day, trades, qty, amount = (dt.date(2026, 10, 5), 44777, 9003388,
                                Decimal("3279509836.32"))
    _write_totals("sharehub", [(day, 1, 1, Decimal("1.00"))])
    _write_totals("nepalstock", [(day, trades, qty, amount)])
    out = ms.verify_against_totals()
    assert out["overlap_rows"] == 1 and out["match"] == 1
