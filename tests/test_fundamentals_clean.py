"""Tests: fundamentals clean builders (STEP6B). Mocked/synthetic inputs only."""
from __future__ import annotations

import datetime as dt
import json

import polars as pl
import pytest

from nepse import config
from nepse.sources import fundamentals_clean as fc
from nepse.sources import merolagani_company as mlc
from nepse.sources import yonepse as yn


# ----------------------------------------------------------------- helpers

def test_norm_fy_and_dates() -> None:
    assert fc.norm_fy("2082/2083") == "082-083"
    assert fc.norm_fy("081/082") == "081-082"
    assert fc.fy_from_nepali("2082-2083") == "082-083"
    assert fc.fy_start_date("082-083") == dt.date(2025, 7, 16)
    assert fc.fy_start_date("078-079") == dt.date(2021, 7, 16)
    assert fc.fy_start_date(None) is None


def test_num_and_date_helpers() -> None:
    assert fc._num("270,569,970.00") == 270569970.0
    assert fc._num("10.80%") == 10.8
    assert fc._num("") is None and fc._num("N/A") is None
    assert fc._date("2026-09-17") == dt.date(2026, 9, 17)
    assert fc._date("2026-09-17T10:00:00Z") == dt.date(2026, 9, 17)
    assert fc._date(None) is None
    assert str(fc._dec("3,062,337,799.24")) == "3062337799.24"


def test_scale100() -> None:
    assert fc._scale100(0.1136) == pytest.approx(11.36)
    assert fc._scale100(11.36) == pytest.approx(11.36)
    assert fc._scale100(None) is None


# ------------------------------------------------------------- yonepse IO

def test_dividend_rows_index_keyed() -> None:
    payload = {"symbols": ["AAA", "NABIL"], "columns": ["symbol", "bonus", "cash",
                "total", "announce", "bookclose", "fiscalYear"],
               "records": [[1, "33.5", "1.76", "35.26", "2020-12-22",
                            "2020-12-30", "2076/2077"]]}
    rows = yn.dividend_rows(payload)
    assert rows[0]["symbol"] == "NABIL"  # index 1, NOT a profiles.id
    assert rows[0]["bookclose"] == "2020-12-30"


def test_bonus_events_filters_zero() -> None:
    rows = [{"bonus": "0.00", "bookclose": "2024-01-01"},
            {"bonus": "12.0", "bookclose": "2019-12-24"},
            {"bonus": None, "bookclose": "2020-01-01"}]
    assert [r["bonus"] for r in yn.bonus_events(rows)] == ["12.0"]


# ------------------------------------------------------------- ML parsing

def test_ml_panels_ignore_nested_tables() -> None:
    html = ("<table id='accordion'><tbody><tr><th>EPS</th><td>28.36 (FY:082-083, Q:4)"
            "</td></tr></tbody>"
            "<tbody><tr><th>Book Value</th><td>247.28</td></tr></tbody></table>")
    snap = mlc.parse_snapshot(html)
    assert snap == {"EPS": "28.36 (FY:082-083, Q:4)", "Book Value": "247.28"}


def test_ml_company_info() -> None:
    html = ("<table><tr><th>Symbol</th><td>NABIL</td></tr>"
            "<tr><th>Company Name</th><td>Nabil Bank Limited</td></tr>"
            "<tr><th>Sector</th><td>Commercial Banks</td></tr>"
            "<tr><th>Listed Shares</th><td>270,569,970.00</td></tr>"
            "<tr><th>Paidup Value</th><td>100.00</td></tr>"
            "<tr><th>Total Paidup Value</th><td>27,056,997,000.00</td></tr></table>")
    info = mlc.parse_company_info(html)
    assert info["Sector"] == "Commercial Banks"
    assert fc._num(info["Listed Shares"]) == 270569970.0


# ----------------------------------------------------- profit sanity flag

def test_flag_implausible_profit() -> None:
    rows = []
    for q, p in [(1, 14690000.0), (2, 7000000000.0), (3, 7500000000.0), (4, 7905796000.0)]:
        rows.append({"symbol": "NABIL", "fiscal_year": "080-081", "quarter": q,
                     "net_profit": p})
    df = pl.DataFrame(rows).with_columns(
        pl.col("net_profit").cast(pl.Decimal(18, 2)),
        pl.lit(None, dtype=pl.Boolean).alias("profit_suspect"))
    out = fc.flag_implausible_profit(df)
    flags = out.filter(pl.col("profit_suspect")).get_column("quarter").to_list()
    assert flags == [1]  # only the 14.69M outlier


# ------------------------------------------------------ ratio step finding

def test_ratio_steps_ignores_blips() -> None:
    dates = [dt.date(2024, 1, i) for i in range(1, 21)]
    # a rounding blip on one day, then a real 1.333 step
    r = [1.0] * 8 + [1.02] + [1.0] * 5 + [1.333] + [1.333] * 5
    j = pl.DataFrame({"date": dates, "r": r})
    steps = fc._ratio_steps(j, threshold=0.01, window=3)
    assert len(steps) == 1
    assert steps[0][1] == pytest.approx(1.0)
    assert steps[0][2] == pytest.approx(1.333)


# ------------------------------------------------------------- builders

def _fake_raw(tmp_path, monkeypatch, *, profiles, financials=None, dividends=None,
              securities=None, ml_symbols=(), na_symbols=()):
    raw = tmp_path / "raw"
    (raw / "yonepse" / "2026-09-24").mkdir(parents=True)
    (raw / "yonepse" / "2026-09-24" / "company__profiles.json").write_text(json.dumps(profiles))
    if financials is not None:
        (raw / "yonepse" / "2026-09-24" / "company__financials.json").write_text(
            json.dumps(financials))
    if dividends is not None:
        (raw / "yonepse" / "2026-09-24" / "dividend__history.json").write_text(
            json.dumps(dividends))
    if securities is not None:
        (raw / "yonepse" / "2026-09-24" / "other__securities.json").write_text(
            json.dumps(securities))
    for sym in ml_symbols:
        d = raw / "merolagani_company" / "company" / sym
        d.mkdir(parents=True)
        (d / "page.html").write_text(
            f"<table id='accordion'><tbody><tr><th>EPS</th>"
            f"<td>28.36 (FY:082-083, Q:4)</td></tr></tbody></table>")
    for sym in na_symbols:
        d = raw / "nepsealpha" / "company"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{sym}.json").write_text("{}")
    monkeypatch.setattr(config, "RAW_DIR", raw)
    monkeypatch.setattr(fc, "floorsheet_symbols", lambda: {"NABIL"})
    return raw


def test_build_dividends_and_actions(tmp_path, monkeypatch) -> None:
    profiles = [{"id": 1, "symbol": "NABIL", "status": "A"}]
    dividends = {"scraped_at": "x", "symbols": ["NABIL"],
                 "columns": ["symbol", "bonus", "cash", "total", "announce",
                             "bookclose", "fiscalYear"],
                 "records": [
                     [0, "33.5", "1.76", "35.26", "2020-12-22", "2020-12-30", "2076/2077"],
                     [0, "0.00", "12.5", "12.5", "2025-12-07", "2025-12-31", "2081/2082"],
                 ]}
    _fake_raw(tmp_path, monkeypatch, profiles=profiles, dividends=dividends,
              securities=profiles)
    div = fc.build_dividends()
    assert div.height == 2
    row = div.filter(pl.col("fiscal_year") == "076-077").to_dicts()[0]
    assert row["bonus_pct"] == 33.5 and row["cash_pct"] == 1.76
    assert row["total_pct"] == 35.26
    assert row["book_close_date"] == dt.date(2020, 12, 30)
    assert row["seq"] == 1
    acts = fc.build_corporate_actions()
    assert acts.height == 1  # only the bonus, keyed on the book close
    assert acts["ratio"].to_list() == ["1:0.3350"]


def test_build_companies_includes_floorsheet(tmp_path, monkeypatch) -> None:
    profiles = [{"id": 7, "symbol": "NABIL", "status": "A"},
                {"id": 8, "symbol": "OLDSYM", "status": "D"}]
    _fake_raw(tmp_path, monkeypatch, profiles=profiles, securities=profiles,
              ml_symbols=["NABIL"])
    df = fc.build_companies()
    syms = set(df["symbol"].to_list())
    assert {"NABIL", "OLDSYM"} <= syms
    nabil = df.filter(pl.col("symbol") == "NABIL").to_dicts()[0]
    assert nabil["status"] == "active" and nabil["nepse_security_id"] == 7
    assert nabil["source"] == "merolagani"
    old = df.filter(pl.col("symbol") == "OLDSYM").to_dicts()[0]
    assert old["status"] == "delisted"
    assert "instrument_type" in fc.COMPANIES_SCHEMA


def test_build_fundamentals_priority(tmp_path, monkeypatch) -> None:
    profiles = [{"id": 1, "symbol": "NABIL", "status": "A"}]
    financials = [{"id": 1, "symbol": "NABIL", "reports": [
        {"type": "Quarterly Report", "quarter": "Fourth Quarter",
         "fy_nepali": "2082-2083", "pe": 18.86, "eps": 28.36,
         "paid_up_capital": 27056996729.0, "profit": 7905796000.0,
         "net_worth_per_share": 247.28,
         "documents": [{"submitted_date": "2026-08-06"}]},
        {"type": "Annual Report", "fy_nepali": "2082-2083", "eps": 100.0},
    ]}]
    _fake_raw(tmp_path, monkeypatch, profiles=profiles, financials=financials,
              securities=profiles)
    df = fc.build_fundamentals()
    assert df.height == 1  # the annual report (no quarter) is skipped
    r = df.to_dicts()[0]
    assert r["quarter"] == 4 and r["fiscal_year"] == "082-083"
    assert r["eps"] == 28.36 and r["eps_annualized"] == 28.36
    assert r["source"] == "yonepse"
    assert r["report_published_date"] == dt.date(2026, 8, 6)
    assert r["fy_start_date"] == dt.date(2025, 7, 16)
    assert r["npl"] is None  # bank-only fields stay null


def test_write_partitions_by_year(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    rows = [{"symbol": "NABIL", "fiscal_year": fy, "quarter": 4,
             "fy_start_date": dt.date(y, 7, 16)}
            for fy, y in (("082-083", 2025), ("081-082", 2024))]
    df = pl.DataFrame(rows).with_columns(
        pl.col("quarter").cast(pl.Int16), pl.lit("x").alias("source"))
    df = df.with_columns([pl.lit(None, dtype=t).alias(c) for c, t in
                          fc.FQ_SCHEMA.items() if c not in df.columns])
    fc._write(df, "fundamentals_quarterly")
    assert (tmp_path / "clean" / "fundamentals_quarterly" / "year=2025" / "data.parquet").exists()
    assert (tmp_path / "clean" / "fundamentals_quarterly" / "year=2024" / "data.parquet").exists()
