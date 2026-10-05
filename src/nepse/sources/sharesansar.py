"""share_issues, mergers, proposed_dividends from sharesansar (STEP7E).

Three small tables, one file each, all DataTables JSON (no login, the
``X-Requested-With: XMLHttpRequest`` header is enough), 1 request per table
because ``length`` is large:

- ``share_issues``            ``/existing-issues?type=1..6`` (one request each)
- ``mergers``                 ``/merger-acquisition?type=1|0``
- ``proposed_dividends``      ``/proposed-dividend?type=LATEST``

What the ``type`` values mean (confirmed from the row contents, 2026-10-06):
``1`` IPO to the general public (268 rows), ``2`` FPO (23), ``3`` rights
(323, the only type with ``ratio_value``), ``4`` mutual fund (77, price 10),
``5`` auction for affected locals (124), ``6`` one 2015 row of another kind.
Rights and IPO rows carry the issue manager, open/close/final dates and the
listing date; rights rows announced but not yet open have no dates at all.

Rights book-close dates are not served here. ``/events/<date>`` (small HTML,
one request per date) lists that day's events and ``/eventdetail/<slug>``
carries the Gregorian date in its body ("Book Close Date : 8/21/2026"), so
``--book-close N`` scans the days before a rights opening date and fills what
it finds within a request budget; there is no JSON event list to page through.

Raw cache under ``data/raw/sharesansar/``; ``--no-fetch`` rebuilds the tables
from it.

    uv run python -m nepse.sources.sharesansar --refresh
    uv run python -m nepse.sources.sharesansar --no-fetch
    uv run python -m nepse.sources.sharesansar --verify
"""
from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import re
import time
from pathlib import Path

import httpx
import nepali_datetime as nd
import polars as pl

from nepse import config, storage

BASE = "https://www.sharesansar.com"
SH_ANN_URL = "https://sharehubnepal.com/data/api/v1/announcement"
DELAY = 1.0
# ShareHub is clean to 20 req/s (docs/OPERATIONS.md), sharesansar is 1/s.
SH_DELAY = 0.1
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")
HEADERS = {"User-Agent": UA, "X-Requested-With": "XMLHttpRequest",
           "Referer": f"{BASE}/existing-issues",
           "Accept": "application/json, text/javascript, */*; q=0.01"}

ISSUES_TABLE = "share_issues"
MERGERS_TABLE = "mergers"
DIVIDENDS_TABLE = "proposed_dividends"

# existing-issues?type= -> our issue_type (see the module docstring).
ISSUE_TYPE_BY_PARAM = {"1": "ipo", "2": "fpo", "3": "right", "4": "mutual_fund",
                       "5": "auction", "6": "other"}
ISSUE_PARAMS = tuple(ISSUE_TYPE_BY_PARAM)

ISSUES_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "company_name": pl.String,
    "issue_type": pl.String,
    "share_type": pl.String,
    "company_id": pl.Int64,
    "units": pl.Float64,
    "price": pl.Float64,
    "price_low": pl.Float64,
    "price_high": pl.Float64,
    "ratio": pl.String,
    "open_date": pl.Date,
    "close_date": pl.Date,
    "extended_close_date": pl.Date,
    "book_close_date": pl.Date,
    "book_close_raw": pl.String,
    "final_date": pl.Date,
    "listing_date": pl.Date,
    "announcement_date": pl.Date,
    "issue_manager": pl.String,
    "status": pl.String,
    "status_code": pl.Int32,
    "right_eligibility_url": pl.String,
    "announcement_url": pl.String,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

MERGERS_SCHEMA: dict[str, pl.DataType] = {
    "merger_id": pl.Int64,
    "new_symbol": pl.String,
    "new_name": pl.String,
    "merged_names": pl.String,
    "participant_count": pl.Int32,
    "swap_ratio": pl.String,
    "status": pl.String,
    "status_code": pl.Int32,
    "action": pl.String,
    "sector": pl.String,
    "agreement_date": pl.Date,
    "approval_date": pl.Date,
    "final_date": pl.Date,
    "joint_trading_date": pl.Date,
    "joint_trading_flag": pl.Int32,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

DIVIDENDS_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "company_name": pl.String,
    "fiscal_year": pl.String,
    "cash_pct": pl.Float64,
    "bonus_pct": pl.Float64,
    "total_pct": pl.Float64,
    "announcement_date": pl.Date,
    "book_close_date": pl.Date,
    "book_close_state": pl.String,
    "bonus_listing_date": pl.Date,
    "distribution_date": pl.Date,
    "published_date": pl.Date,
    "close_price": pl.Float64,
    "status_code": pl.Int32,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

_ACTION = {"1": "merger", "0": "acquisition"}
_SLUG_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})$")
_BOOK_CLOSE_TITLE = re.compile(r"book\s?clos", re.I)
_BOOK_CLOSE_ANY = re.compile(r"[Bb]ook\s*[Cc]los\w*[^0-9]{0,60}?"
                              r"(\d{1,2})\s*/\s*(\d{1,2})\s*/\s*(\d{2,4})")


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def table_path(table: str) -> Path:
    return Path(config.CLEAN_DIR) / table / "data.parquet"


def raw_dir() -> Path:
    return Path(config.RAW_DIR) / "sharesansar"


# ----------------------------------------------------------------- client

def _client() -> httpx.Client:
    return httpx.Client(timeout=40.0, headers=HEADERS, follow_redirects=True)


def _get(client: httpx.Client, path: str, params: dict | None = None) -> httpx.Response:
    """One GET with a 1 s gap before it (sharesansar is not polled harder)."""
    time.sleep(DELAY)
    resp = client.get(BASE + path, params=params)
    resp.raise_for_status()
    return resp


# -------------------------------------------------------------- fetching

# DataTables page size. sharesansar answers 202 Accepted with an empty shell
# for length >= 60 (probed 2026-10-06), so pages are 50 rows.
PAGE = 50


def fetch_table(client: httpx.Client, path: str, params: dict) -> list[dict]:
    """All DataTables rows of one endpoint+params, cached as one raw file."""
    rows: list[dict] = []
    total = 0
    while len(rows) < total or not rows:
        payload = _get(client, path, {**params, "draw": 1, "start": len(rows),
                                      "length": PAGE}).json()
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError(f"{path} {params}: no DataTables data "
                             f"({type(payload)})")
        total = int(payload.get("recordsTotal") or 0)
        page_rows = payload["data"]
        if not page_rows:
            if total and not rows:
                raise ValueError(f"{path} {params}: empty first page of {total}")
            break
        rows.extend(r for r in page_rows if isinstance(r, dict))
        if len(rows) >= total:
            break
    cache = raw_dir() / _cache_name(path, params)
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps({"recordsTotal": len(rows), "data": rows}))
    return rows


def fetch_all(client: httpx.Client | None = None) -> dict[str, int]:
    """Refresh every raw cache. Returns the row counts per source table."""
    own = client is None
    client = client or _client()
    stats: dict[str, int] = {}
    try:
        for param in ISSUE_PARAMS:
            rows = fetch_table(client, "/existing-issues", {"type": param})
            stats[f"issues_type{param}"] = len(rows)
        for param in ("1", "0"):
            rows = fetch_table(client, "/merger-acquisition", {"type": param})
            stats[f"merger_type{param}"] = len(rows)
        rows = fetch_table(client, "/proposed-dividend", {"type": "LATEST"})
        stats["proposed_dividend"] = len(rows)
    finally:
        if own:
            client.close()
    return stats


# --------------------------------------------------------------- parsing

def _text(value: object) -> str | None:
    """HTML-free, whitespace-free text ('' and '&nbsp;' become None)."""
    if value is None:
        return None
    out = re.sub(r"\s+", " ", html.unescape(str(value).replace("\xa0", " ")))
    out = out.strip()
    return out or None


def _link_text(value: object) -> str | None:
    """``<a href='/company/cel'>CEL</a>`` -> ``CEL``."""
    return _text(re.sub(r"<[^>]+>", "", str(value or "")))


def _date(value: object) -> dt.date | None:
    """``2026-09-07`` -> date; anything else (incl. '' and Bikram Sambat) -> None."""
    text = _text(value)
    if not text:
        return None
    try:
        return dt.date.fromisoformat(text[:10])
    except ValueError:
        return None


def _slug_date(url: str | None) -> dt.date | None:
    """announcement urls end in the publication date: ``...-2083-08-25``."""
    if not url:
        return None
    m = _SLUG_DATE.search(url)
    return _date(m.group(1)) if m else None


def _float(value: object) -> float | None:
    text = _text(value)
    if text is None:
        return None
    try:
        return float(re.sub(r"[^0-9.\-]", "", text))
    except ValueError:
        return None


def _int(value: object) -> int | None:
    num = _float(value)
    return int(num) if num is not None else None


def parse_issues(rows: list[dict], issue_type: str,
                 ingested_at: dt.datetime | None = None,
                 today: dt.date | None = None) -> pl.DataFrame:
    """existing-issues rows -> share_issues rows for one ``type``."""
    ingested_at = ingested_at or utcnow()
    today = today or dt.datetime.now(dt.timezone.utc).date()
    out = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        company = r.get("company") or {}
        symbol = _link_text(company.get("symbol"))
        if not symbol:
            continue
        status_code = _int(r.get("status"))
        announcement = _text(r.get("announcement_link"))
        open_date = _date(r.get("opening_date"))
        close_date = _date(r.get("closing_date"))
        final_date = _date(r.get("final_date"))
        listing_date = _date(r.get("listing_date"))
        out.append({
            "symbol": symbol,
            "company_name": _link_text(company.get("companyname")),
            "issue_type": issue_type,
            "share_type": _text(r.get("displayable_share_type")),
            "company_id": _int(r.get("companyid")),
            "units": _float(r.get("total_units")),
            "price": _float(r.get("issue_price")),
            "price_low": _float(r.get("issue_prrng_low")),
            "price_high": _float(r.get("issue_prrng_high")),
            "ratio": _text(r.get("ratio_value")),
            "open_date": open_date,
            "close_date": close_date,
            # sharesansar does not serve an extended closing date; the events
            # probe only fills book_close_date.
            "extended_close_date": None,
            "book_close_date": None,
            "book_close_raw": None,
            "final_date": final_date,
            "listing_date": listing_date,
            "announcement_date": _slug_date(announcement),
            "issue_manager": _text(r.get("issue_manager")),
            "status": issue_status(status_code, open_date, close_date,
                                   final_date, listing_date, today),
            "status_code": status_code,
            "right_eligibility_url": _text(r.get("right_eligibility_link")),
            "announcement_url": announcement,
            "source": "sharesansar",
            "ingested_at": ingested_at,
        })
    return pl.DataFrame(out, schema=ISSUES_SCHEMA)


def issue_status(status_code: int | None, open_date: dt.date | None,
                 close_date: dt.date | None, final_date: dt.date | None,
                 listing_date: dt.date | None, today: dt.date) -> str:
    """sharesansar only sends -2 (announced) and 1 (running/finished), so the
    rest is read off the dates."""
    if status_code == -2:
        return "announced"
    if listing_date is not None:
        return "listed"
    if open_date is not None and open_date > today:
        return "upcoming"
    if final_date is not None and final_date <= today:
        return "allocated"
    if close_date is not None and close_date <= today:
        return "closed"
    return "open" if status_code is not None else "unknown"


def _participants(text: str | None) -> list[str]:
    """``<p>A &amp; B and C</p>`` -> ``['A', 'B', 'C']`` (sharesansar writes both)."""
    if not text:
        return []
    body = re.sub(r"<[^>]+>", " ", text)
    body = html.unescape(body).replace("\xa0", " ")
    # a double-escaped "&amp;nbsp;" is sharesansar's way of writing " & "
    body = re.sub(r"\s*&(?:nbsp|#160);?\s*", " & ", body)
    body = re.sub(r"\s+", " ", body)
    parts = re.split(r"\s+&\s*|\s*&\s+|\s+and\s+", body, flags=re.I)
    return [p.strip(" .,") for p in parts if p.strip(" .,")]


def parse_mergers(rows: list[dict], status: str,
                  ingested_at: dt.datetime | None = None) -> pl.DataFrame:
    """merger-acquisition rows -> mergers rows; ``status`` is completed/in_process.

    The in-process rows (``type=0``) carry no company row at all, only the
    participant names, so their new symbol/name stay null.
    """
    ingested_at = ingested_at or utcnow()
    out = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        company = r.get("company") or {}
        sector = r.get("sector") or {}
        names = _participants(_text(r.get("companies")))
        new_name = _link_text(r.get("discmpname")) or _link_text(
            company.get("companyname"))
        new_symbol = _link_text(company.get("symbol"))
        if not (names or new_symbol or new_name):
            continue
        status_code = _int(r.get("statusid"))
        action_code = _int(r.get("action"))
        out.append({
            "merger_id": _int(r.get("companyid")),
            "new_symbol": new_symbol,
            "new_name": new_name,
            "merged_names": " | ".join(names) if names else None,
            "participant_count": len(names) or None,
            "swap_ratio": _text(r.get("swap_ratio")),
            "status": status,
            "status_code": status_code,
            "action": _ACTION.get(str(action_code), "unknown"),
            "sector": _text(sector.get("sectorname")),
            "agreement_date": _date(r.get("mou_date")),
            "approval_date": _date(r.get("transaction_date")),
            "final_date": _date(r.get("final_date")),
            # tradingid is a yes/no flag, not a date.
            "joint_trading_date": None,
            "joint_trading_flag": _int(r.get("tradingid")),
            "source": "sharesansar",
            "ingested_at": ingested_at,
        })
    return pl.DataFrame(out, schema=MERGERS_SCHEMA)


def parse_dividends(rows: list[dict],
                    ingested_at: dt.datetime | None = None) -> pl.DataFrame:
    """proposed-dividend rows -> proposed_dividends rows."""
    ingested_at = ingested_at or utcnow()
    out = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        symbol = _link_text(r.get("symbol"))
        if not symbol:
            continue
        raw_book = _text(r.get("bookclose_date"))
        state = None
        m = re.match(r"^(\d{4}-\d{2}-\d{2})\s*\[(.+)\]$", raw_book or "")
        if m:
            raw_book, state = m.group(1), m.group(2).strip()
        out.append({
            "symbol": symbol,
            "company_name": _link_text(r.get("companyname")),
            "fiscal_year": _text(r.get("year")),
            "cash_pct": _float(r.get("cash_dividend")),
            "bonus_pct": _float(r.get("bonus_share")),
            "total_pct": _float(r.get("total_dividend")),
            "announcement_date": _date(r.get("announcement_date")),
            "book_close_date": _date(raw_book),
            "book_close_state": state,
            "bonus_listing_date": _date(r.get("bonus_listing_date")),
            "distribution_date": _date(r.get("distribution_date")),
            "published_date": _date(r.get("published_date")),
            "close_price": _float(r.get("close")),
            "status_code": _int(r.get("status")),
            "source": "sharesansar",
            "ingested_at": ingested_at,
        })
    df = pl.DataFrame(out, schema=DIVIDENDS_SCHEMA)
    return df.sort(["symbol", "fiscal_year"]) if df.height else df


# ------------------------------------------------------- rights book close
#
# sharesansar does not serve rights book-close dates, and its event pages only
# carry dividend/AGM closures (probed 2026-10-06: no book-close event exists for
# the two latest rights, see .tasks/STEP7E_REPORT.md). ShareHub's announcement
# API does: /data/api/v1/announcement?symbol=X returns that company's
# announcements and the body carries "Book Close Date : M/D/YYYY" in Gregorian.

def parse_events_page(body: str) -> list[tuple[str, str]]:
    """``/events/<date>`` HTML -> ``[(title, eventdetail url)]``."""
    out = []
    for m in re.finditer(r'href="(https://www\.sharesansar\.com/eventdetail/[^"]+)"'
                         r'\s+title="([^"]*)"', body):
        out.append((html.unescape(m.group(2)), m.group(1)))
    return out


def _plain(body: str) -> str:
    text = re.sub(r"(?is)<(script|style).*?</\1>", " ", body or "")
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", text)))


def _book_close_raw(text: str) -> tuple[str | None, dt.date | None]:
    """The first book-close date in ``text`` -> ``(raw, AD date)``.

    ShareHub writes some of these in Bikram Sambat (``4/27/2082``), which is
    converted with ``nepali_datetime``; anything that does not land in
    2000-2035 is kept as raw text only.
    """
    m = _BOOK_CLOSE_ANY.search(_plain(text))
    if not m:
        return None, None
    month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
    raw = f"{month}/{day}/{year}"
    if 2000 <= year <= 2035:
        try:
            return raw, dt.date(year, month, day)
        except ValueError:
            return None, None
    try:
        converted = nd.date(year, month, day).to_datetime_date()
    except (ValueError, AttributeError):
        return None, None
    if not 2000 <= converted.year <= 2035:
        return None, None
    return f"{raw} BS", converted


def parse_book_close_text(text: str) -> dt.date | None:
    """``Book Close of HPPL Book Close Date : 3/24/2026`` -> 2026-03-24."""
    return _book_close_raw(text)[1]


def parse_book_close_body(body: str) -> dt.date | None:
    """sharesansar eventdetail HTML -> the book close date in its text."""
    return parse_book_close_text(body)


def _sh_ann_path(symbol: str) -> Path:
    return Path(config.RAW_DIR) / "sharehub" / f"announcement_{symbol}.json"


def sh_announcements(client: httpx.Client, symbol: str,
                     max_pages: int = 12) -> list[dict]:
    """Every ShareHub announcement of one symbol, cached under data/raw/sharehub.

    The API answers 10 items per page whatever ``pageSize`` says and repeats
    items across pages, so pages are walked until ``totalItems`` unique ids are
    in (``max_pages`` keeps a chatty symbol from looping).
    """
    path = _sh_ann_path(symbol)
    items: list[dict] = []
    total = 0
    if path.exists():
        data = (json.loads(path.read_text()).get("data") or {})
        items = _dedupe(data.get("content") or [])
        total = int(data.get("totalItems") or 0)
        if total and len(items) >= total:
            return items
    page = 1
    while page <= max_pages and (not total or len(items) < total):
        time.sleep(SH_DELAY)
        resp = client.get(SH_ANN_URL,
                          params={"pageIndex": page, "pageSize": 10,
                                  "symbol": symbol})
        resp.raise_for_status()
        data = resp.json().get("data") or {}
        chunk = [i for i in (data.get("content") or []) if isinstance(i, dict)]
        total = int(data.get("totalItems") or 0)
        if not chunk:
            break
        items = _dedupe(items + chunk)
        page += 1
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"data": {"content": items,
                                         "totalItems": total or len(items)}}))
    return items


def _dedupe(items: list[dict]) -> list[dict]:
    out, seen = [], set()
    for item in items:
        key = item.get("id") or json.dumps(item, sort_keys=True)[:200]
        if key in seen:
            continue
        seen.add(key)
        out.append(item)
    return out


def book_close_candidates(items: list[dict]) -> list[tuple[dt.date | None, str, str]]:
    """Book-close announcements of one symbol -> ``[(date, raw, title)]``.

    ``date`` is None when the announcement writes the date in Bikram Sambat
    (ShareHub mixes both: ``25/08/2025`` and ``4/27/2082``); ``raw`` keeps the
    text either way.
    """
    out = []
    for item in items:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or "")
        if not _BOOK_CLOSE_TITLE.search(title):
            continue
        raw, when = _book_close_raw(f"{title} {item.get('details') or ''}")
        if raw:
            out.append((when, raw, title.strip()))
    return sorted(out, key=lambda c: (c[0] or dt.date.max, c[1]))


def pick_book_close(candidates: list[tuple[dt.date | None, str, str]],
                    open_date: dt.date, max_gap_days: int = 60
                    ) -> tuple[dt.date | None, str | None, bool, bool]:
    """Which candidate is this right's book closure.

    Only a closure ``0..max_gap_days`` days **before** the opening date counts:
    a Bikram Sambat date from another year otherwise lands in the window by
    accident (a 2082 BS closure is 2025 AD, not the 2018 issue's). Returns
    ``(date, raw, ambiguous, from_right_title)``; the rights-titled
    announcements win over dividend/AGM ones.
    """
    window = [c for c in candidates
              if c[0] is not None
              and dt.timedelta(0) <= open_date - c[0] <= dt.timedelta(days=max_gap_days)]
    if not window:
        return None, None, False, False
    right_only = [c for c in window if re.search(r"\bright\b", c[2], re.I)]
    chosen = (right_only or window)[-1]
    return chosen[0], chosen[1], len(right_only or window) > 1, bool(right_only)


def fill_rights_book_close(budget: int = 0, max_gap_days: int = 60,
                           since: dt.date | None = None,
                           client: httpx.Client | None = None) -> dict:
    """Fill the rights book close dates in share_issues from ShareHub.

    One request per 10 announcements of a symbol (``sh_announcements`` paces
    itself), newest rights first, at most ``budget`` symbols when it is not 0.
    ``pick_book_close`` only accepts a closure 0..``max_gap_days`` days before
    the opening date, so a stale Bikram Sambat date is left null and counted as
    unmatched instead of being stored.
    """
    issues = read_table(ISSUES_TABLE)
    if issues.is_empty():
        return {"error": "no share_issues rows"}
    rights = (issues.filter((pl.col("issue_type") == "right")
                            & pl.col("open_date").is_not_null())
              .select(["symbol", "open_date", "book_close_date"])
              .sort("open_date", descending=True))
    if since is not None:
        rights = rights.filter(pl.col("open_date") >= since)
    own = client is None
    client = client or httpx.Client(
        timeout=40.0,
        headers={"User-Agent": UA,
                 "Referer": "https://sharehubnepal.com/nepse/announcement",
                 "accept": "application/json"})
    used = found = unmatched = ambiguous = skipped = 0
    filled: list[tuple[str, dt.date, dt.date | None, str | None]] = []
    try:
        for row in rights.iter_rows(named=True):
            symbol, open_date = row["symbol"], row["open_date"]
            if row["book_close_date"] is not None:
                skipped += 1
                continue
            if budget and used >= budget:
                break
            used += 1
            try:
                items = sh_announcements(client, symbol)
            except Exception as exc:  # one symbol must not stop the fill
                print(f"announcement {symbol}: {type(exc).__name__}: {exc}",
                      flush=True)
                continue
            when, raw, is_ambiguous, _is_right = pick_book_close(
                book_close_candidates(items), open_date, max_gap_days)
            if when is None:
                unmatched += 1
                continue
            filled.append((symbol, open_date, when, raw))
            found += 1
            ambiguous += is_ambiguous
            print(f"rights book close {symbol}: opens {open_date} -> "
                  f"{when or raw}" + (" (ambiguous)" if is_ambiguous else ""),
                  flush=True)
    finally:
        if own:
            client.close()
    if filled:
        _apply_book_close(filled)
    stored = read_table(ISSUES_TABLE)
    rights_all = stored.filter(pl.col("issue_type") == "right")
    return {"symbols_fetched": used, "matched": found, "unmatched": unmatched,
            "ambiguous": ambiguous,
            "already_filled": skipped, "rights_total": rights_all.height,
            "rights_without_open_date": rights_all.filter(
                pl.col("open_date").is_null()).height,
            "rights_with_book_close_date": rights_all.filter(
                pl.col("book_close_date").is_not_null()).height,
            "rights_with_book_close_raw": rights_all.filter(
                pl.col("book_close_raw").is_not_null()).height}


def _apply_book_close(filled: list[tuple[str, dt.date, dt.date | None,
                                       str | None]]) -> None:
    """Write the found dates into share_issues (symbol + opening date match).

    The dates survive a rebuild: ``build_issues`` keeps the book close columns
    of the rows already stored.
    """
    updates = {(symbol, open_date): (when, raw)
               for symbol, open_date, when, raw in filled}
    df = read_table(ISSUES_TABLE)
    new = []
    for row in df.iter_rows(named=True):
        key = (row["symbol"], row["open_date"])
        if key in updates and row["book_close_date"] is None \
                and row["book_close_raw"] is None:
            row["book_close_date"], row["book_close_raw"] = updates[key]
        new.append(row)
    storage._atomic_write(pl.DataFrame(new, schema=ISSUES_SCHEMA),
                          table_path(ISSUES_TABLE))


# --------------------------------------------------------------- building

def _cached(name: str) -> list[dict]:
    path = raw_dir() / name
    payload = json.loads(path.read_text())
    return payload["data"] if isinstance(payload, dict) else payload


def _cache_name(path: str, params: dict) -> str:
    suffix = "_".join(f"{k}{v}" for k, v in sorted(params.items()) if k != "draw")
    return f"{path.strip('/').replace('/', '_')}_{suffix}.json"


def fold_extended(df: pl.DataFrame) -> pl.DataFrame:
    """Collapse the rows sharesansar repeats for one extended issue.

    UFIL's 2011-09-25 right is listed twice (close 2011-10-29 with a listing
    date, then 2011-11-19 after the extension). The complete row stays and the
    later closing date lands in ``extended_close_date``, so
    ``(symbol, issue_type, open_date)`` is unique.
    """
    if df.is_empty():
        return df
    keys = ["symbol", "issue_type", "open_date"]
    counts = df.group_by(keys).agg(pl.len().alias("_n"))
    if counts.height == df.height:
        return df.sort(["issue_type", "open_date", "symbol"], nulls_last=True)
    dupes = counts.filter(pl.col("_n") > 1).select(keys)
    keep = df.join(dupes, on=keys, how="anti")
    folded = []
    for key in dupes.iter_rows(named=True):
        mask = pl.all_horizontal(
            [pl.col(k) == v if v is not None else pl.col(k).is_null()
             for k, v in key.items()])
        group = df.filter(mask).with_columns(
            pl.col("listing_date").is_not_null().cast(pl.Int8).alias("_has_listing"),
            pl.col("close_date").fill_null(dt.date.min).alias("_close"))
        ordered = group.sort(["_has_listing", "_close"], descending=[True, True])
        base = ordered.head(1).drop(["_has_listing", "_close"]).to_dicts()[0]
        later = [r["close_date"] for r in ordered.tail(ordered.height - 1)
                 .iter_rows(named=True) if r["close_date"] is not None]
        if later:
            base["extended_close_date"] = max(later)
        folded.append(base)
    out = pl.concat([keep, pl.DataFrame(folded, schema=ISSUES_SCHEMA)],
                    how="vertical")
    return out.sort(["issue_type", "open_date", "symbol"], nulls_last=True)


def keep_book_close(df: pl.DataFrame) -> pl.DataFrame:
    """Re-attach the book close dates the ShareHub probe stored.

    ``parse_issues`` only knows sharesansar (which serves no book close date),
    so a rebuild would drop what ``fill_rights_book_close`` found.
    """
    old = read_table(ISSUES_TABLE)
    if old.is_empty() or df.is_empty():
        return df
    known = old.filter(pl.col("book_close_date").is_not_null()
                       | pl.col("book_close_raw").is_not_null())
    if known.is_empty():
        return df
    keys = ["symbol", "issue_type", "open_date"]
    known = (known.select(keys + ["book_close_date", "book_close_raw"])
             .rename({"book_close_date": "_bc_date", "book_close_raw": "_bc_raw"}))
    return (df.join(known, on=keys, how="left")
            .with_columns(pl.coalesce([pl.col("book_close_date"),
                                       pl.col("_bc_date")]).alias("book_close_date"),
                          pl.coalesce([pl.col("book_close_raw"),
                                       pl.col("_bc_raw")]).alias("book_close_raw"))
            .drop(["_bc_date", "_bc_raw"])
            .select(list(ISSUES_SCHEMA)))


def build_issues(ingested_at: dt.datetime | None = None) -> pl.DataFrame:
    frames = []
    for param, issue_type in ISSUE_TYPE_BY_PARAM.items():
        name = _cache_name("/existing-issues", {"type": param})
        if not (raw_dir() / name).exists():
            continue
        frames.append(parse_issues(_cached(name), issue_type, ingested_at))
    if not frames:
        return pl.DataFrame(schema=ISSUES_SCHEMA)
    return keep_book_close(fold_extended(pl.concat(frames, how="vertical")))


def build_mergers(ingested_at: dt.datetime | None = None) -> pl.DataFrame:
    frames = []
    for param, status in (("1", "completed"), ("0", "in_process")):
        name = _cache_name("/merger-acquisition", {"type": param})
        if not (raw_dir() / name).exists():
            continue
        frames.append(parse_mergers(_cached(name), status, ingested_at))
    if not frames:
        return pl.DataFrame(schema=MERGERS_SCHEMA)
    df = pl.concat(frames, how="vertical")
    return df.sort(["status", "final_date", "new_symbol"], nulls_last=True)


def build_dividends(ingested_at: dt.datetime | None = None) -> pl.DataFrame:
    name = _cache_name("/proposed-dividend", {"type": "LATEST"})
    if not (raw_dir() / name).exists():
        return pl.DataFrame(schema=DIVIDENDS_SCHEMA)
    return parse_dividends(_cached(name), ingested_at)


def read_table(table: str) -> pl.DataFrame:
    path = table_path(table)
    if not path.exists():
        return pl.DataFrame()
    return pl.read_parquet(path)


def build_all(ingested_at: dt.datetime | None = None) -> dict[str, pl.DataFrame]:
    return {ISSUES_TABLE: build_issues(ingested_at),
            MERGERS_TABLE: build_mergers(ingested_at),
            DIVIDENDS_TABLE: build_dividends(ingested_at)}


def write_all(tables: dict[str, pl.DataFrame]) -> dict[str, int]:
    out = {}
    for name, df in tables.items():
        storage._atomic_write(df, table_path(name))
        out[name] = df.height
    return out


def run(fetch: bool = True) -> dict:
    stats = fetch_all() if fetch else {}
    counts = write_all(build_all())
    return {**stats, **counts}


# ------------------------------------------------------------ cross-checks

def _ca_path() -> Path:
    return Path(config.CLEAN_DIR) / "corporate_actions" / "data.parquet"


def _div_path() -> Path:
    return Path(config.CLEAN_DIR) / "dividends" / "data.parquet"


def _sym_path() -> Path:
    return Path(config.CLEAN_DIR) / "symbol_history" / "data.parquet"


def norm_ratio(value: object) -> str | None:
    """``1: 1`` -> ``1:1``, ``3:2.10`` -> ``3:2.1`` (sharesansar vs merolagani)."""
    text = _text(value)
    if not text:
        return None
    parts = [p.strip() for p in text.split(":")]
    if len(parts) != 2:
        return text.replace(" ", "")
    out = []
    for part in parts:
        if re.fullmatch(r"\d+\.\d+", part):
            part = part.rstrip("0").rstrip(".")
        out.append(part)
    return ":".join(out)


def crosscheck_rights() -> dict:
    """share_issues rights vs our corporate_actions rights (symbol and ratio)."""
    issues = read_table(ISSUES_TABLE)
    if issues.is_empty() or not _ca_path().exists():
        return {"error": "no share_issues or corporate_actions"}
    ours = pl.read_parquet(_ca_path()).filter(pl.col("action_type") == "right")
    theirs = issues.filter(pl.col("issue_type") == "right")
    ours_keys = {(r["symbol"], norm_ratio(r["ratio"])) for r in
                 ours.select(["symbol", "ratio"]).iter_rows(named=True)}
    their_keys = {(r["symbol"], norm_ratio(r["ratio"])) for r in
                  theirs.select(["symbol", "ratio"]).iter_rows(named=True)
                  if r["ratio"]}
    by_symbol_ours = {r["symbol"] for r in ours.select(["symbol"]).iter_rows(named=True)}
    by_symbol_theirs = {r["symbol"] for r in
                        theirs.select(["symbol"]).iter_rows(named=True)}
    only_ss = sorted(their_keys - ours_keys)
    return {
        "our_rights": ours.height, "sharesansar_rights": theirs.height,
        "right_symbols_ours": len(by_symbol_ours),
        "right_symbols_sharesansar": len(by_symbol_theirs),
        "symbol_overlap": len(by_symbol_ours & by_symbol_theirs),
        "symbol_and_ratio_overlap": len(ours_keys & their_keys),
        "symbol_only_sharesansar": sorted(by_symbol_theirs - by_symbol_ours),
        "symbol_only_ours": sorted(by_symbol_ours - by_symbol_theirs),
        "symbol_and_ratio_only_sharesansar": len(only_ss),
        "symbol_and_ratio_only_sharesansar_sample": only_ss[:25],
        "our_rights_without_book_close": ours.filter(
            pl.col("book_close_date").is_null()).height,
    }


def _our_fy(fiscal_year: str) -> str:
    """sharesansar ``2081/2082`` (or ``2080/81``) -> our ``081-082``."""
    m = re.match(r"^(\d{3,4})\s*/\s*(\d{2,4})$", fiscal_year.strip())
    if not m:
        return fiscal_year
    return f"{m.group(1)[-3:]}-{m.group(2)[-3:].zfill(3)}"


def crosscheck_dividends(sample: int = 5) -> dict:
    """proposed bonus/cash % vs our dividends for the same fiscal year.

    The sharesansar list only covers the newest years, so the fiscal year
    used is the newest one that our own ``dividends`` table also has.
    """
    theirs = read_table(DIVIDENDS_TABLE)
    if theirs.is_empty() or not _div_path().exists():
        return {"error": "no proposed_dividends or dividends"}
    ours = pl.read_parquet(_div_path())
    years = sorted({y for y in theirs["fiscal_year"].drop_nulls().to_list()},
                   reverse=True)
    matches: dict[str, int] = {}
    for fy in years:
        matches[fy] = ours.filter(pl.col("fiscal_year") == _our_fy(fy)).height
    usable = [fy for fy in years if matches[fy]]
    if not usable:
        return {"fiscal_year": None, "fiscal_years": matches,
                "error": "no overlapping fiscal year"}
    latest = usable[0]
    rows = theirs.filter(pl.col("fiscal_year") == latest)
    picked = []
    for r in rows.sort("symbol").iter_rows(named=True):
        if len(picked) >= sample:
            break
        match = ours.filter((pl.col("symbol") == r["symbol"])
                            & (pl.col("fiscal_year") == _our_fy(latest)))
        if match.is_empty():
            continue
        mine = match.sort("seq").to_dicts()[0]
        picked.append({
            "symbol": r["symbol"], "fiscal_year": latest,
            "ss_bonus_pct": r["bonus_pct"], "our_bonus_pct": mine["bonus_pct"],
            "ss_cash_pct": r["cash_pct"], "our_cash_pct": mine["cash_pct"],
            "ss_total_pct": r["total_pct"], "our_total_pct": mine["total_pct"],
            "ss_status_code": r["status_code"], "our_status": mine["status"],
            "match": (r["bonus_pct"] == mine["bonus_pct"]
                      and r["cash_pct"] == mine["cash_pct"]),
        })
    return {"fiscal_year": latest, "our_fiscal_year": _our_fy(latest),
            "fiscal_years": matches, "proposed_rows": rows.height,
            "ours_same_fy": matches[latest], "checked": len(picked),
            "matched": sum(1 for c in picked if c["match"]),
            "spot_checks": picked}


def crosscheck_mergers() -> dict:
    """completed mergers vs symbol_history (which we must not change)."""
    mergers = read_table(MERGERS_TABLE)
    if mergers.is_empty():
        return {"error": "no mergers"}
    done = mergers.filter(pl.col("status") == "completed")
    history = (pl.read_parquet(_sym_path()) if _sym_path().exists()
               else pl.DataFrame(schema={"old_symbol": pl.String,
                                         "new_symbol": pl.String,
                                         "effective_date": pl.Date,
                                         "event_type": pl.String,
                                         "ratio": pl.String,
                                         "source": pl.String,
                                         "ingested_at": pl.Datetime("us", "UTC")}))
    hist_new = {r["new_symbol"] for r in history.iter_rows(named=True)}
    new_symbols = {r["new_symbol"] for r in done.iter_rows(named=True)
                   if r["new_symbol"]}
    missing = [{"new_symbol": r["new_symbol"], "new_name": r["new_name"],
                "merged_names": r["merged_names"],
                "swap_ratio": r["swap_ratio"], "final_date": r["final_date"]}
               for r in sorted(done.iter_rows(named=True),
                               key=lambda r: (r["final_date"] is None,
                                              r["final_date"] or dt.date.min))
               if r["new_symbol"] and r["new_symbol"] not in hist_new]
    return {
        "mergers_total": mergers.height,
        "mergers_completed": done.height,
        "mergers_in_process": mergers.height - done.height,
        "symbol_history_rows": history.height,
        "completed_new_symbols": len(new_symbols),
        "completed_new_symbols_in_history": sorted(new_symbols & hist_new),
        "completed_mergers_missing_from_symbol_history": missing,
    }


# ------------------------------------------------------------------- CLI

def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.sharesansar")
    p.add_argument("--refresh", action="store_true",
                   help="fetch every raw cache, then rebuild the tables")
    p.add_argument("--no-fetch", action="store_true",
                   help="rebuild the tables from the raw caches only")
    p.add_argument("--book-close", type=int, metavar="N", default=None,
                   help="fill rights book_close_date from ShareHub announcements "
                        "for at most N symbols (default: all)")
    p.add_argument("--verify", action="store_true",
                   help="cross-check rights, dividends and mergers")
    args = p.parse_args(argv)

    if args.book_close is not None:
        print(json.dumps(fill_rights_book_close(args.book_close or 0),
                         indent=1, default=str), flush=True)
    if args.refresh:
        print(json.dumps(run(fetch=True), indent=1, default=str))
    elif args.no_fetch:
        print(json.dumps(run(fetch=False), indent=1, default=str))
    if args.verify:
        print(json.dumps({"rights": crosscheck_rights(),
                          "dividends": crosscheck_dividends(),
                          "mergers": crosscheck_mergers()},
                         indent=1, default=str))


if __name__ == "__main__":
    main()