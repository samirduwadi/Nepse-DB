"""Tests: floorsheet OHLCV derivation and priority merge (STEP5C, synthetic)."""
from __future__ import annotations

import datetime as dt

import polars as pl

from nepse import config, schema
from nepse import ohlcv as ohl


def _trade(cid: str, rate: float, qty: int, t: dt.time | None,
           day: dt.date = dt.date(2023, 8, 2)) -> dict:
    return {
        "contract_id": cid, "trade_date": day, "trade_time": t, "symbol": "NABIL",
        "buyer_broker": "58", "seller_broker": "26", "quantity": qty,
        "rate": str(rate), "amount": str(rate * qty), "source": "x",
        "ingested_at": schema.utcnow(),
    }


def _canon(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]


def _src_row(day: dt.date, src_vals: dict) -> dict:
    base = {"symbol": "NABIL", "trade_date": day, "open": None, "high": None,
            "low": None, "close": None, "volume": None, "turnover": None, "trades": None}
    base.update(src_vals)
    return base


def test_odd_lots_excluded_from_ohlc() -> None:
    day = _canon([
        _trade("c1", 600.0, 5, dt.time(10, 0)),    # odd lot: volume only
        _trade("c2", 609.0, 10, dt.time(10, 5)),   # open (first lot)
        _trade("c3", 620.0, 20, dt.time(11, 0)),   # high
        _trade("c4", 615.0, 15, dt.time(14, 0)),   # close (last lot)
    ])
    got = ohl.floorsheet_day_to_ohlcv(day, schema.utcnow())
    assert got.height == 1
    r = got.to_dicts()[0]
    assert (r["open"], r["high"], r["low"], r["close"]) == (609.0, 620.0, 609.0, 615.0)
    assert (r["volume"], r["turnover"], r["trades"]) == (50, 600 * 5 + 609 * 10 + 620 * 20 + 615 * 15, 4)


def test_open_close_fallback_contract_id() -> None:
    day = _canon([
        _trade("c9", 100.0, 10, None),
        _trade("c3", 110.0, 10, None),
    ])
    got = ohl.floorsheet_day_to_ohlcv(day, schema.utcnow())
    r = got.to_dicts()[0]
    assert (r["open"], r["close"]) == (110.0, 100.0)


def test_priority_merge_and_disagreement() -> None:
    day = dt.date(2023, 8, 2)
    per_source = {
        # sharehub wins OHLC; floorsheet wins volume.
        "sharehub": pl.DataFrame([_src_row(day, {"open": 609.0, "high": 620.0, "low": 609.0,
                                                 "close": 615.0, "volume": 50.0})]),
        "floorsheet": pl.DataFrame([_src_row(day, {"open": 600.0, "high": 620.0, "low": 600.0,
                                                   "close": 615.0, "volume": 55.0, "turnover": 1.0,
                                                   "trades": 4.0})]),
        "nepsetrading": pl.DataFrame([_src_row(day, {"open": 609.0, "high": 620.0, "low": 609.0,
                                                     "close": 615.0})]),
        "github": pl.DataFrame([_src_row(day, {"open": 600.0, "high": 620.0, "low": 600.0,
                                               "close": 700.0, "volume": 55.0})]),
    }
    rows, dd = ohl.merge_symbol("NABIL", per_source, schema.utcnow())
    r = rows.to_dicts()[0]
    assert (r["open"], r["low"]) == (609.0, 609.0)  # sharehub OHLC
    assert r["volume"] == 55 and r["source"] == "sharehub"
    fields = dd.get_column("field").to_list()
    assert "close" in fields  # github 700 vs 615 (>0.5%)
    assert "volume" in fields  # 50 vs 55 (>0.5%)
    assert r["prev_close"] is None  # single day


def test_mixed_int_float_volumes() -> None:
    """Int volumes (floorsheet) + float volumes must not break the frame build."""
    day = dt.date(2023, 8, 2)
    per_source = {
        "sharehub": pl.DataFrame([_src_row(day, {"close": 615.0})]),
        "floorsheet": pl.DataFrame([{"symbol": "NABIL", "trade_date": day, "open": 609.0,
                                     "high": 620.0, "low": 609.0, "close": 615.0,
                                     "volume": 50, "turnover": 30750.0, "trades": 4}]),
        "nepsetrading": pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                             "open": pl.Float64, "high": pl.Float64,
                                             "low": pl.Float64, "close": pl.Float64,
                                             "volume": pl.Float64, "turnover": pl.Float64,
                                             "trades": pl.Float64}),
        "github": pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                       "open": pl.Float64, "high": pl.Float64,
                                       "low": pl.Float64, "close": pl.Float64,
                                       "volume": pl.Float64, "turnover": pl.Float64,
                                       "trades": pl.Float64}),
    }
    rows, _ = ohl.merge_symbol("NABIL", per_source, schema.utcnow())
    assert rows.height == 1 and rows["volume"][0] == 50


def test_losing_source_bad_row_flagged() -> None:
    day = dt.date(2016, 8, 15)
    per_source = {
        "sharehub": pl.DataFrame([_src_row(day, {"open": 2295.0, "high": 2300.0,
                                                 "low": 2205.0, "close": 2265.0})]),
        "github": pl.DataFrame([_src_row(day, {"open": 2340.0, "high": 2300.0,
                                               "low": 2205.0, "close": 2260.0})]),
        "floorsheet": pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                           "open": pl.Float64, "high": pl.Float64,
                                           "low": pl.Float64, "close": pl.Float64,
                                           "volume": pl.Float64, "turnover": pl.Float64,
                                           "trades": pl.Float64}),
        "nepsetrading": pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                             "open": pl.Float64, "high": pl.Float64,
                                             "low": pl.Float64, "close": pl.Float64,
                                             "volume": pl.Float64, "turnover": pl.Float64,
                                             "trades": pl.Float64}),
    }
    rows, dd = ohl.merge_symbol("NABIL", per_source, schema.utcnow())
    r = rows.to_dicts()[0]
    assert r["open"] == 2295.0 and r["source"] == "sharehub"  # winner kept
    assert "ohlcv_range:github" in dd.get_column("field").to_list()


def test_prev_close_and_range_flag() -> None:
    d1, d2 = dt.date(2023, 8, 2), dt.date(2023, 8, 3)
    per_source = {
        "sharehub": pl.DataFrame([
            _src_row(d1, {"open": 609.0, "high": 620.0, "low": 609.0, "close": 615.0}),
            _src_row(d2, {"open": 700.0, "high": 620.0, "low": 600.0, "close": 610.0}),
        ]),
        "floorsheet": pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                           "open": pl.Float64, "high": pl.Float64,
                                           "low": pl.Float64, "close": pl.Float64,
                                           "volume": pl.Float64, "turnover": pl.Float64,
                                           "trades": pl.Float64}),
        "nepsetrading": pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                             "open": pl.Float64, "high": pl.Float64,
                                             "low": pl.Float64, "close": pl.Float64,
                                             "volume": pl.Float64, "turnover": pl.Float64,
                                             "trades": pl.Float64}),
        "github": pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date,
                                       "open": pl.Float64, "high": pl.Float64,
                                       "low": pl.Float64, "close": pl.Float64,
                                       "volume": pl.Float64, "turnover": pl.Float64,
                                       "trades": pl.Float64}),
    }
    rows, dd = ohl.merge_symbol("NABIL", per_source, schema.utcnow())
    assert rows.sort("trade_date")["prev_close"].to_list() == [None, 615.0]
    assert "ohlcv_range" in dd.get_column("field").to_list()  # d2 open 700 > high
    assert rows.height == 2  # flagged, not dropped
