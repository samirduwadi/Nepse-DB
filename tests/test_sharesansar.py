"""Unit tests for the sharesansar tables (STEP7E). No network."""
from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from nepse import config, weekly
from nepse.sources import sharesansar as ss

TODAY = dt.date(2026, 10, 6)


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    d = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_DIR", d)
    monkeypatch.setattr(config, "CLEAN_DIR", d / "clean")
    monkeypatch.setattr(config, "RAW_DIR", d / "raw")
    yield


def _issue(symbol: str = "HPPL", **over) -> dict:
    row = {"companyid": 1, "ratio_value": None, "total_units": "1000000.00",
           "issue_price": "100.00", "opening_date": "2026-04-30",
           "closing_date": "2026-05-04", "final_date": "2026-05-11",
           "listing_date": "2026-05-20", "right_eligibility_link": None,
           "announcement_link": None, "issue_manager": "NMB Capital Limited",
           "issue_prrng_low": None, "issue_prrng_high": None, "cutoff_price": None,
           "displayable_share_type": "Others",
           "company": {"id": 1,
                       "symbol": f"<a href='/company/{symbol.lower()}'>{symbol}</a>",
                       "companyname": f"<a href='/company/{symbol.lower()}'>{symbol} Limited</a>"},
           "price_range": " to ", "status": 1, "bkstatus": 1, "view": ""}
    row.update(over)
    return row


def _merge(**over) -> dict:
    row = {"companyid": 47,
           "companies": "<p>Pokhara Finance Limited &amp; Samriddhi Finance "
                        "Company Limited</p>",
           "sectorid": 4, "action": "1", "swap_ratio": "1:1", "statusid": "1",
           "tradingid": "0", "final_date": "2026-06-17", "transaction_date": None,
           "mou_date": "2025-07-20",
           "company": {"id": 47, "symbol": "PFL",
                       "companyname": "Pokhara Finance Limited"},
           "sector": {"id": 4, "sectorname": "Finance"},
           "discmpname": "<a href='/company/pfl'>Pokhara Finance Limited</a>",
           "dissector": "Finance"}
    row.update(over)
    return row


def _dividend(**over) -> dict:
    row = {"id": 1, "symbol": "<a href='/company/mkcl'>MKCL</a>",
           "companyname": "<a href='/company/mkcl'>MKCL Limited</a>",
           "bonus_share": "8.00", "cash_dividend": "0.42", "total_dividend": "8.42",
           "announcement_date": "2025-10-12", "distribution_date": None,
           "bookclose_date": "2025-10-31 [Closed]", "bonus_listing_date": "2025-12-29",
           "year": "2081/2082", "close": "780.00", "published_date": "2026-10-05",
           "status": 1}
    row.update(over)
    return row


# ------------------------------------------------------------------ parsing

def test_parse_issues_strips_html_and_dates() -> None:
    df = ss.parse_issues([_issue()], "right", today=TODAY)
    row = df.to_dicts()[0]
    assert row["symbol"] == "HPPL"
    assert row["company_name"] == "HPPL Limited"
    assert row["open_date"] == dt.date(2026, 4, 30)
    assert row["units"] == 1_000_000.0
    assert row["book_close_date"] is None
    assert row["status"] == "listed"


def test_issue_status_read_off_the_dates() -> None:
    announced = ss.issue_status(-2, None, None, None, None, TODAY)
    upcoming = ss.issue_status(1, dt.date(2026, 11, 1), None, None, None, TODAY)
    allocated = ss.issue_status(1, dt.date(2026, 1, 5), dt.date(2026, 1, 9),
                                dt.date(2026, 1, 15), None, TODAY)
    closed = ss.issue_status(1, dt.date(2026, 1, 5), dt.date(2026, 1, 9), None,
                             None, TODAY)
    assert [announced, upcoming, allocated, closed] == ["announced", "upcoming",
                                                        "allocated", "closed"]


def test_announcement_date_from_the_url_slug() -> None:
    row = _issue(announcement_link="https://www.sharesansar.com/announcementdetail/"
                                   "beni-ipo-shares-2083-2026-08-25")
    assert ss.parse_issues([row], "ipo", today=TODAY).to_dicts()[0][
        "announcement_date"] == dt.date(2026, 8, 25)


def test_parse_mergers_splits_participants() -> None:
    df = ss.parse_mergers([_merge()], "completed")
    row = df.to_dicts()[0]
    assert row["new_symbol"] == "PFL"
    assert row["merged_names"] == "Pokhara Finance Limited | Samriddhi Finance Company Limited"
    assert row["participant_count"] == 2
    assert row["agreement_date"] == dt.date(2025, 7, 20)
    assert row["final_date"] == dt.date(2026, 6, 17)
    assert row["status"] == "completed"


def test_parse_mergers_keeps_in_process_rows_without_a_company() -> None:
    row = _merge(companyid=None, company=None, discompname=None, statusid="0",
                 final_date=None, tradingid=None, action="1",
                 companies="<p>Mahila Laghubitta Limited and&nbsp;First Microfinance "
                           "Limited</p>")
    out = ss.parse_mergers([row], "in_process").to_dicts()[0]
    assert out["new_symbol"] is None
    assert out["merged_names"].split(" | ") == ["Mahila Laghubitta Limited",
                                                "First Microfinance Limited"]


def test_parse_dividends_book_close_state() -> None:
    row = ss.parse_dividends([_dividend()]).to_dicts()[0]
    assert row["symbol"] == "MKCL"
    assert row["book_close_date"] == dt.date(2025, 10, 31)
    assert row["book_close_state"] == "Closed"
    assert row["bonus_pct"] == 8.0 and row["cash_pct"] == 0.42
    assert ss.parse_dividends([_dividend(bookclose_date="")]).to_dicts()[0][
        "book_close_date"] is None


def test_participants_handle_amp_and_and() -> None:
    assert ss._participants("<p>A &amp; B and C &amp;nbsp;D</p>") == ["A", "B", "C", "D"]


# ------------------------------------------------------------- book close

def test_book_close_text_reads_gregorian_and_bikram_sambat() -> None:
    ad = ss.parse_book_close_text("Book Close of HPPL Book Close Date : 3/24/2026")
    raw, bs = ss._book_close_raw("Book Close of CITY Book Close Date : 4/27/2082")
    assert ad == dt.date(2026, 3, 24)
    assert (raw, bs) == ("4/27/2082 BS", dt.date(2025, 8, 12))


def test_pick_book_close_only_accepts_the_60_days_before_the_open() -> None:
    open_date = dt.date(2018, 1, 20)
    good = (dt.date(2017, 12, 20), "12/20/2017", "Right share book closure [PRVU]")
    # a Bikram Sambat 2082 closure is 2025 AD: years away from this issue
    stale = (dt.date(2025, 12, 31), "9/18/2082 BS", "Book Close of PRVU [PRVU]")
    assert ss.pick_book_close([good], open_date)[0] == dt.date(2017, 12, 20)
    assert ss.pick_book_close([stale], open_date)[0] is None
    assert ss.pick_book_close([good, stale], open_date)[0] == dt.date(2017, 12, 20)


def test_pick_book_close_prefers_a_rights_titled_announcement() -> None:
    open_date = dt.date(2026, 4, 30)
    candidates = [(dt.date(2026, 4, 2), "4/2/2026", "AGM and Book Close [HPPL]"),
                  (dt.date(2026, 3, 24), "3/24/2026", "Right share book closure [HPPL]")]
    when, _raw, ambiguous, from_right = ss.pick_book_close(candidates, open_date)
    assert when == dt.date(2026, 3, 24)
    assert from_right and not ambiguous


def test_book_close_candidates_needs_a_book_close_title() -> None:
    items = [{"title": "Listing 10% Right Shares of HPPL",
              "details": "listed"},
             {"title": "Book Close of HPPL [HPPL]",
              "details": "Book Close of HPPL Book Close Date : 3/24/2026"}]
    out = ss.book_close_candidates(items)
    assert [c[0] for c in out] == [dt.date(2026, 3, 24)]


def test_fill_rights_book_close_writes_only_matching_rows(tmp_path) -> None:
    raw = Path(config.CLEAN_DIR) / "share_issues"
    raw.mkdir(parents=True)
    ss.storage._atomic_write(
        pl.DataFrame([{"symbol": "HPPL", "company_name": "HPPL", "issue_type": "right",
                       "share_type": "Others", "company_id": 1, "units": 1.0,
                       "price": 100.0, "price_low": None, "price_high": None,
                       "ratio": "1:1", "open_date": dt.date(2026, 4, 30),
                       "close_date": dt.date(2026, 5, 4), "extended_close_date": None,
                       "book_close_date": None, "book_close_raw": None,
                       "final_date": None, "listing_date": None,
                       "announcement_date": None, "issue_manager": None,
                       "status": "closed", "status_code": 1,
                       "right_eligibility_url": None, "announcement_url": None,
                       "source": "sharesansar",
                       "ingested_at": dt.datetime(2026, 10, 6, tzinfo=dt.UTC)}],
                      schema=ss.ISSUES_SCHEMA), raw / "data.parquet")
    cache = Path(config.RAW_DIR) / "sharehub"
    cache.mkdir(parents=True)
    (cache / "announcement_HPPL.json").write_text(json.dumps({"data": {
        "content": [{"id": 1, "title": "Book Close of HPPL [HPPL]",
                     "details": "Book Close of HPPL Book Close Date : 3/24/2026"}],
        "totalItems": 1}}))
    out = ss.fill_rights_book_close()
    assert out["matched"] == 1 and out["unmatched"] == 0
    row = ss.read_table(ss.ISSUES_TABLE).to_dicts()[0]
    assert row["book_close_date"] == dt.date(2026, 3, 24)
    assert row["book_close_raw"] == "3/24/2026"


def test_keep_book_close_survives_a_rebuild() -> None:
    # sharesansar itself serves no book close date, so a rebuild would drop
    # what the ShareHub probe found.
    stored = pl.DataFrame([{"symbol": "HPPL", "company_name": "HPPL",
                            "issue_type": "right", "share_type": "Others",
                            "company_id": 1, "units": 1.0, "price": 100.0,
                            "price_low": None, "price_high": None, "ratio": "1:1",
                            "open_date": dt.date(2026, 4, 30),
                            "close_date": dt.date(2026, 5, 4),
                            "extended_close_date": None,
                            "book_close_date": dt.date(2026, 3, 24),
                            "book_close_raw": "3/24/2026", "final_date": None,
                            "listing_date": None, "announcement_date": None,
                            "issue_manager": None, "status": "closed",
                            "status_code": 1, "right_eligibility_url": None,
                            "announcement_url": None, "source": "sharesansar",
                            "ingested_at": dt.datetime(2026, 10, 6,
                                                       tzinfo=dt.UTC)}],
                      schema=ss.ISSUES_SCHEMA)
    ss.storage._atomic_write(stored, ss.table_path(ss.ISSUES_TABLE))
    fresh = ss.parse_issues([_issue()], "right", today=TODAY)
    out = ss.keep_book_close(fresh).to_dicts()[0]
    assert out["book_close_date"] == dt.date(2026, 3, 24)
    assert out["book_close_raw"] == "3/24/2026"


# ------------------------------------------------------------------ tables

def test_fold_extended_collapses_a_repeated_issue() -> None:
    base = {"symbol": "UFIL", "company_name": "UFIL", "issue_type": "right",
            "share_type": "Others", "company_id": 1, "units": 1e6, "price": 100.0,
            "price_low": None, "price_high": None, "ratio": "1:1",
            "open_date": dt.date(2011, 9, 25), "close_date": dt.date(2011, 10, 29),
            "extended_close_date": None, "book_close_date": None,
            "book_close_raw": None, "final_date": dt.date(2011, 9, 15),
            "listing_date": dt.date(2012, 2, 16), "announcement_date": None,
            "issue_manager": None, "status": "listed", "status_code": 1,
            "right_eligibility_url": None, "announcement_url": None,
            "source": "sharesansar", "ingested_at": dt.datetime(2026, 10, 6,
                                                                tzinfo=dt.UTC)}
    extended = dict(base, close_date=dt.date(2011, 11, 19), listing_date=None,
                    final_date=dt.date(2011, 9, 15))
    out = ss.fold_extended(pl.DataFrame([base, extended], schema=ss.ISSUES_SCHEMA))
    assert out.height == 1
    row = out.to_dicts()[0]
    assert row["close_date"] == dt.date(2011, 10, 29)
    assert row["extended_close_date"] == dt.date(2011, 11, 19)
    assert row["listing_date"] == dt.date(2012, 2, 16)


def test_build_tables_from_cache_and_keep_keys_unique(tmp_path) -> None:
    raw = Path(config.RAW_DIR) / "sharesansar"
    raw.mkdir(parents=True)
    (raw / "existing-issues_type3.json").write_text(json.dumps(
        {"data": [_issue(), _issue(symbol="UAIL")]}))
    (raw / "existing-issues_type1.json").write_text(json.dumps({"data": [_issue()]}))
    (raw / "merger-acquisition_type1.json").write_text(json.dumps({"data": [_merge()]}))
    (raw / "merger-acquisition_type0.json").write_text(json.dumps({"data": []}))
    (raw / "proposed-dividend_typeLATEST.json").write_text(json.dumps(
        {"data": [_dividend(), _dividend(symbol="<a href='/company/cel'>CEL</a>")]}))
    counts = ss.run(fetch=False)
    assert counts == {"share_issues": 3, "mergers": 1, "proposed_dividends": 2}
    issues = ss.read_table(ss.ISSUES_TABLE)
    assert issues.height == issues.unique(subset=["symbol", "issue_type",
                                                  "open_date"]).height
    assert ss.read_table(ss.MERGERS_TABLE).unique(
        subset=["new_symbol", "merged_names", "status"]).height == 1
    assert ss.read_table(ss.DIVIDENDS_TABLE).unique(
        subset=["symbol", "fiscal_year"]).height == 2


def test_norm_ratio_and_fiscal_year_mapping() -> None:
    assert ss.norm_ratio("1: 1") == "1:1"
    assert ss.norm_ratio("3:2.10") == "3:2.1"
    assert ss.norm_ratio("1:0.0630") == "1:0.063"
    assert ss._our_fy("2081/2082") == "081-082"
    assert ss._our_fy("2080/81") == "080-081"


def test_crosscheck_dividends_against_our_dividends(tmp_path) -> None:
    div = Path(config.CLEAN_DIR) / "dividends"
    div.mkdir(parents=True)
    pl.DataFrame([{"symbol": "MKCL", "fiscal_year": "081-082", "seq": 1,
                   "cash_pct": 0.42, "bonus_pct": 8.0, "total_pct": 8.42,
                   "announcement_date": dt.date(2025, 10, 12), "agm_date": None,
                   "book_close_date": dt.date(2025, 10, 31), "status": "proposed",
                   "source": "yonepse",
                   "ingested_at": dt.datetime(2026, 10, 6, tzinfo=dt.UTC)}]).write_parquet(
        div / "data.parquet")
    ours = Path(config.CLEAN_DIR) / "proposed_dividends"
    ours.mkdir(parents=True)
    ss.storage._atomic_write(ss.parse_dividends([_dividend()]), ours / "data.parquet")
    out = ss.crosscheck_dividends()
    assert out["fiscal_year"] == "2081/2082"
    assert out["our_fiscal_year"] == "081-082"
    assert out["checked"] == 1 and out["matched"] == 1


def test_crosscheck_rights_reports_the_overlap(tmp_path) -> None:
    ca = Path(config.CLEAN_DIR) / "corporate_actions"
    ca.mkdir(parents=True)
    pl.DataFrame([{"symbol": "HPPL", "action_type": "right",
                   "open_date": None, "ratio": "1: 1", "price": None,
                   "units": None, "close_date": None, "book_close_date": None,
                   "source": "merolagani",
                   "ingested_at": dt.datetime(2026, 10, 6, tzinfo=dt.UTC)},
                  {"symbol": "OLDSYM", "action_type": "right", "open_date": None,
                   "ratio": "1:1", "price": None, "units": None, "close_date": None,
                   "book_close_date": None, "source": "merolagani",
                   "ingested_at": dt.datetime(2026, 10, 6, tzinfo=dt.UTC)}]).write_parquet(
        ca / "data.parquet")
    issues = Path(config.CLEAN_DIR) / "share_issues"
    issues.mkdir(parents=True)
    raw_row = _issue(ratio_value="1:1")
    raw_row["ratio_value"] = "1:1"
    ss.storage._atomic_write(ss.parse_issues([raw_row], "right", today=TODAY),
                             issues / "data.parquet")
    out = ss.crosscheck_rights()
    assert out["our_rights"] == 2 and out["sharesansar_rights"] == 1
    assert out["symbol_and_ratio_overlap"] == 1  # "1: 1" == "1:1" after norm
    assert out["symbol_only_ours"] == ["OLDSYM"]
    assert out["our_rights_without_book_close"] == 2


def test_weekly_publish_list_and_refresh_step() -> None:
    for table in ("share_issues", "mergers", "proposed_dividends"):
        assert table in weekly.PUBLISH_TABLES


def test_weekly_refresh_is_non_fatal(monkeypatch) -> None:
    rep = weekly.Report()

    def boom(*_a, **_k):
        raise RuntimeError("sharesansar is down")

    monkeypatch.setattr(ss, "run", boom)
    weekly.refresh_sharesansar(rep)
    assert any("sharesansar: refresh FAILED" in line for line in rep.lines)
    assert rep.error is None