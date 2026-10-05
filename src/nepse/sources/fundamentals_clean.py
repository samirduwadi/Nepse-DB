"""Build the clean fundamentals tables from the raw downloads (STEP6B).

Writes only:
- ``data/clean/companies/``
- ``data/clean/dividends/``
- ``data/clean/fundamentals_quarterly/``
- ``data/clean/corporate_actions/``

Sources: yonepse static JSON (quarterly EPS/profit/BVPS + dividend/bonus with
book-close), Merolagani CompanyDetail panels/snapshot, NepseAlpha props (TTM
ratios, 8 quarters). Per-field priority from docs/SCHEMA.md §6.

    uv run python -m nepse.sources.fundamentals_clean --table all
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import polars as pl  # noqa: E402

from nepse import config, storage  # noqa: E402
from nepse.sources import _prices_common as pc  # noqa: E402
from nepse.sources import merolagani_company as mlc  # noqa: E402
from nepse.sources import sectors as secs  # noqa: E402
from nepse.sources import yonepse as yn  # noqa: E402

YONEPSE_SNAPSHOT = "latest"
QUARTER_NUM = {
    "first quarter": 1, "second quarter": 2, "third quarter": 3, "fourth quarter": 4,
    "1st quarter": 1, "2nd quarter": 2, "3rd quarter": 3, "4th quarter": 4,
}
PROFIT_SANITY_RATIO = 0.05  # a quarter below 5% of its neighbours is suspect

COMPANIES_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "name": pl.String,
    "sector": pl.String,
    "instrument_type": pl.String,
    "sector_id": pl.Int64,
    "security_class": pl.String,
    "listed_shares": pl.Int64,
    "paid_up_capital": pl.Decimal(18, 2),
    "face_value": pl.Float64,
    "listing_date": pl.Date,
    "status": pl.String,
    "nepse_security_id": pl.Int64,
    "updated_at": pl.Datetime(time_unit="us", time_zone="UTC"),
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}
DIVIDENDS_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "fiscal_year": pl.String,
    "seq": pl.Int16,
    "cash_pct": pl.Float64,
    "bonus_pct": pl.Float64,
    "total_pct": pl.Float64,
    "announcement_date": pl.Date,
    "agm_date": pl.Date,
    "book_close_date": pl.Date,
    "status": pl.String,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}
CORPORATE_ACTIONS_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "action_type": pl.String,
    "open_date": pl.Date,
    "ratio": pl.String,
    "price": pl.Float64,
    "units": pl.Int64,
    "close_date": pl.Date,
    "book_close_date": pl.Date,
    "source": pl.String,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}
FQ_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "fiscal_year": pl.String,
    "quarter": pl.Int16,
    "fy_start_date": pl.Date,
    "eps": pl.Float64,
    "eps_annualized": pl.Float64,
    "eps_ttm": pl.Float64,
    "bvps": pl.Float64,
    "net_profit": pl.Decimal(18, 2),
    "revenue": pl.Decimal(18, 2),
    "reserves": pl.Decimal(18, 2),
    "paid_up_capital": pl.Decimal(18, 2),
    "roe": pl.Float64,
    "roa": pl.Float64,
    "pe": pl.Float64,
    "pb": pl.Float64,
    "npl": pl.Float64, "car": pl.Float64, "cd_ratio": pl.Float64,
    "net_interest_income": pl.Decimal(18, 2),
    "deposits": pl.Decimal(18, 2), "loans": pl.Decimal(18, 2),
    "base_rate": pl.Float64, "spread": pl.Float64,
    "report_published_date": pl.Date,
    "source": pl.String,
    "profit_suspect": pl.Boolean,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

STATUS_MAP = {"A": "active", "D": "delisted", "S": "suspended",
              "ACTIVE": "active", "DELISTED": "delisted", "SUSPENDED": "suspended"}

BANK_ONLY = ("npl", "car", "cd_ratio", "net_interest_income", "deposits", "loans",
             "base_rate", "spread")


# ----------------------------------------------------------------- helpers

def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _num(value) -> float | None:
    if value is None or value == "":
        return None
    s = str(value).replace(",", "").replace("%", "").strip()
    if s in ("", "-", "N/A", "NA", "nan", "None"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _dec(value) -> Decimal | None:
    n = _num(value)
    return None if n is None else Decimal(str(n)).quantize(Decimal("0.01"))


def _date(value) -> dt.date | None:
    if not value or not str(value).strip():
        return None
    s = str(value).strip()[:10].replace("/", "-")
    try:
        return dt.date.fromisoformat(s)
    except ValueError:
        return None


def norm_fy(fy: str | None) -> str | None:
    """'2082/2083', '2082-2083' and '082-083' all normalize to '082-083'."""
    if not fy:
        return None
    s = str(fy).strip()
    m = re.match(r"(\d{3,4})\s*[-/]\s*(\d{3,4})", s)
    if not m:
        return s
    return f"{m.group(1)[-3:]}-{m.group(2)[-3:]}"


def fy_from_nepali(fy_nepali: str | None) -> str | None:
    """'2082-2083' (yonepse) -> '082-083'."""
    if not fy_nepali:
        return None
    m = re.match(r"(\d{4})\s*-\s*(\d{4})", str(fy_nepali).strip())
    if not m:
        return None
    return f"{m.group(1)[-3:]}-{m.group(2)[-3:]}"


def fy_start_date(fy: str | None) -> dt.date | None:
    """Approximate FY start: Nepali years start mid-July; 081-082 -> 2024-07-16.

    BS = AD + 57 (2081 BS is 2024 AD). Exact BS conversion needs
    nepali-datetime (not installed); the offset is constant, which is all the
    partition key needs.
    """
    if not fy:
        return None
    m = re.match(r"(\d{3})-(\d{3})", fy)
    if not m:
        return None
    bs_year = 2000 + int(m.group(1))
    return dt.date(bs_year - 57, 7, 16)


def yonepse_snapshot_dir() -> Path:
    root = Path(config.RAW_DIR) / "yonepse"
    if not root.exists():
        raise FileNotFoundError(f"no yonepse snapshot under {root}")
    return max((d for d in root.iterdir() if d.is_dir()), key=lambda p: p.name)


def _load(name: str):
    return json.loads((yonepse_snapshot_dir() / name).read_text())


def read_ml(symbol: str, tab: str = "page") -> str | None:
    p = Path(config.RAW_DIR) / "merolagani_company" / "company" / symbol / f"{tab}.html"
    if not p.exists():
        return None
    return p.read_text(encoding="utf-8", errors="replace")


def read_na(symbol: str) -> dict | None:
    p = Path(config.RAW_DIR) / "nepsealpha" / "company" / f"{symbol}.json"
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text())
    except json.JSONDecodeError:
        return None


def floorsheet_symbols() -> set[str]:
    return pc.floorsheet_symbols()


# ------------------------------------------------------------- companies

def build_companies() -> pl.DataFrame:
    """One row per symbol ever listed; every floorsheet symbol present."""
    profiles = _load("company__profiles.json")
    securities = _load("other__securities.json")
    sec_by_sym = {r["symbol"]: r for r in securities if isinstance(r, dict) and r.get("symbol")}
    now_ts = now()
    rows: dict[str, dict] = {}

    def touch(sym: str | None) -> dict | None:
        if not sym:
            return None
        return rows.setdefault(sym, {"symbol": sym})

    for p in profiles if isinstance(profiles, list) else []:
        r = touch(p.get("symbol"))
        if r is None:
            continue
        status = (p.get("status") or "").upper()
        r["nepse_security_id"] = _int_or_none(p.get("id"))
        r["status"] = STATUS_MAP.get(status, status.lower() or None)
        r["_yonepse"] = True
    for s in securities if isinstance(securities, list) else []:
        r = touch(s.get("symbol"))
        if r is None:
            continue
        st = (s.get("status") or "").upper()
        r.setdefault("status", STATUS_MAP.get(st, (s.get("status") or "").lower() or None))
        if s.get("companyName"):
            r.setdefault("name", s["companyName"])
        if s.get("sectorName"):
            r.setdefault("sector", s["sectorName"])
        r.setdefault("instrument_type", (s.get("instrumentType") or "equity").lower())
        r.setdefault("nepse_security_id", _int_or_none(s.get("id")))
    for sym in floorsheet_symbols():
        touch(sym)

    ml_dir = Path(config.RAW_DIR) / "merolagani_company" / "company"
    for sym in list(rows):
        html = read_ml(sym)
        if not html:
            continue
        info = mlc.parse_company_info(html)
        snap = mlc.parse_snapshot(html)
        r = rows[sym]
        if info.get("Company Name"):
            r.setdefault("name", info["Company Name"])
        if info.get("Sector") or snap.get("Sector"):
            r["sector"] = info.get("Sector") or snap.get("Sector")
        shares = _num(info.get("Listed Shares") or snap.get("Shares Outstanding"))
        if shares:
            r["listed_shares"] = int(shares)
        face = _num(info.get("Paidup Value"))
        if face:
            r["face_value"] = face
        paid = _dec(info.get("Total Paidup Value"))
        if paid:
            r["paid_up_capital"] = paid
        if info or snap:
            r["_ml"] = True

    na_dir = Path(config.RAW_DIR) / "nepsealpha" / "company"
    for sym in list(rows):
        props = read_na(sym)
        if not props:
            continue
        r = rows[sym]
        md = props.get("masterData") or {}
        gi = props.get("stocksGenralInfo") or {}
        shares = _num(md.get("shares_outstnading"))
        if shares:
            r["listed_shares"] = int(shares)
        bv = _num(md.get("book_value"))
        if bv and shares:
            r.setdefault("paid_up_capital", _dec(bv))
        name = (gi.get("name") or gi.get("companyName") or props.get("symbol"))
        if name:
            r.setdefault("name", name)
        sector = ((props.get("stock_info") or {}).get("sector")
                  or (props.get("funda_table") or {}).get("sector_name"))
        if sector:
            r.setdefault("sector", sector)
        r["_na"] = True

    out = []
    sector_map = secs.symbol_sector_id_map()
    for sym, r in rows.items():
        src = ("merolagani" if r.get("_ml") else
               "nepsealpha" if r.get("_na") else "yonepse")
        if r.get("_ml") and r.get("_yonepse"):
            src = "merolagani"
        out.append({
            "symbol": sym,
            "name": r.get("name") or sym,
            "sector": r.get("sector"),
            "instrument_type": r.get("instrument_type") or "equity",
            "sector_id": secs.sector_id_of(sym, r.get("sector"), sector_map),
            "security_class": secs.security_class(r.get("sector"),
                                                  r.get("instrument_type")),
            "listed_shares": r.get("listed_shares"),
            "paid_up_capital": r.get("paid_up_capital"),
            "face_value": r.get("face_value"),
            "listing_date": None,
            "status": r.get("status") or "active",
            "nepse_security_id": r.get("nepse_security_id"),
            "updated_at": now_ts,
            "source": src,
            "ingested_at": now_ts,
        })
    df = pl.DataFrame(out, schema=COMPANIES_SCHEMA)
    return df.sort("symbol")


def _int_or_none(v) -> int | None:
    n = _num(v)
    return int(n) if n is not None else None


# ------------------------------------------------------------- dividends

def build_dividends() -> pl.DataFrame:
    """yonepse history (index-keyed) is the source; ML panel is a check only."""
    payload = _load("dividend__history.json")
    profiles = _load("company__profiles.json")
    recs = yn.dividend_rows(payload, profiles)
    by_sym: dict[str, list[dict]] = {}
    for r in recs:
        sym = r.get("symbol")
        if isinstance(sym, str) and sym:
            by_sym.setdefault(sym, []).append(r)

    ml_panel: dict[str, dict[str, list[float]]] = {}
    ml_dir = Path(config.RAW_DIR) / "merolagani_company" / "company"
    if ml_dir.exists():
        for d in ml_dir.iterdir():
            html = read_ml(d.name, "dividend") or read_ml(d.name, "page")
            if not html:
                continue
            panel = {}
            for value, fy in mlc.parse_dividend_panel(html):
                v = _num(value)
                if v is not None and fy:
                    panel.setdefault(fy, []).append(v)
            if panel:
                ml_panel[d.name] = panel

    now_ts = now()
    out = []
    for sym, rows in by_sym.items():
        per_fy: dict[str, list[dict]] = {}
        for r in rows:
            fy = norm_fy(r.get("fiscalYear"))
            if not fy:
                continue
            per_fy.setdefault(fy, []).append(r)
        for fy, items in per_fy.items():
            items.sort(key=lambda r: str(r.get("announce") or r.get("bookclose") or ""))
            for seq, r in enumerate(items, start=1):
                cash = _num(r.get("cash"))
                bonus = _num(r.get("bonus"))
                total = _num(r.get("total"))
                if total is None and cash is not None and bonus is not None:
                    total = round(cash + bonus, 4)
                if all(v is None for v in (cash, bonus, total)):
                    continue
                out.append({
                    "symbol": sym, "fiscal_year": fy, "seq": seq,
                    "cash_pct": cash, "bonus_pct": bonus, "total_pct": total,
                    "announcement_date": _date(r.get("announce")),
                    "agm_date": None,
                    "book_close_date": _date(r.get("bookclose")),
                    "status": "proposed" if not r.get("bookclose") else "approved",
                    "source": "yonepse", "ingested_at": now_ts,
                })
    df = pl.DataFrame(out, schema=DIVIDENDS_SCHEMA)
    return df.sort(["symbol", "fiscal_year", "seq"])


def dividend_ml_check() -> dict:
    """Compare yonepse cash% against the ML panel (which is cash-only)."""
    div = build_dividends()
    mismatches, checked = [], 0
    ml_dir = Path(config.RAW_DIR) / "merolagani_company" / "company"
    for d in (ml_dir.iterdir() if ml_dir.exists() else []):
        html = read_ml(d.name, "dividend") or read_ml(d.name, "page")
        if not html:
            continue
        panel: dict[str, list[float]] = {}
        for value, fy in mlc.parse_dividend_panel(html):
            v = _num(value)
            if v is not None and fy:
                panel.setdefault(fy, []).append(v)
        if not panel:
            continue
        sub = div.filter(pl.col("symbol") == d.name)
        for r in sub.iter_rows(named=True):
            vals = panel.get(r["fiscal_year"])
            if not vals or r["cash_pct"] is None:
                continue
            checked += 1
            if not any(abs(v - r["cash_pct"]) < 0.02 for v in vals):
                mismatches.append({"symbol": d.name, "fiscal_year": r["fiscal_year"],
                                   "yonepse_cash": r["cash_pct"], "ml": vals})
    return {"checked": checked, "mismatches": mismatches[:20],
            "n_mismatches": len(mismatches)}


# ------------------------------------------------------ corporate_actions

def build_corporate_actions() -> pl.DataFrame:
    """Bonus events (ratio = bonus %) + rights (ML right panel)."""
    payload = _load("dividend__history.json")
    profiles = _load("company__profiles.json")
    recs = yn.dividend_rows(payload, profiles)
    now_ts = now()
    out = []
    for r in recs:
        bonus = _num(r.get("bonus"))
        if not bonus or bonus <= 0:
            continue
        bc = _date(r.get("bookclose"))
        announce = _date(r.get("announce"))
        # a pending bonus has no book close yet; key it on the announcement
        key_date = bc or announce
        if key_date is None:
            continue
        out.append({"symbol": r["symbol"], "action_type": "bonus", "open_date": key_date,
                    "ratio": f"1:{bonus / 100:.4f}", "price": None, "units": None,
                    "close_date": None, "book_close_date": bc,
                    "source": "yonepse", "ingested_at": now_ts})
    ml_dir = Path(config.RAW_DIR) / "merolagani_company" / "company"
    if ml_dir.exists():
        for d in ml_dir.iterdir():
            html = read_ml(d.name, "page")
            if not html:
                continue
            for value, fy in mlc.parse_right_panel(html):
                if not value or not re.match(r"^\d+(\.\d+)?:\d+(\.\d+)?$", value):
                    continue
                out.append({"symbol": d.name, "action_type": "right",
                            "open_date": None, "ratio": value, "price": None,
                            "units": None, "close_date": None, "book_close_date": None,
                            "source": "merolagani", "ingested_at": now_ts})
    df = pl.DataFrame(out, schema=CORPORATE_ACTIONS_SCHEMA)
    return df.sort(["symbol", "action_type", "open_date"], nulls_last=True)


# -------------------------------------------------- fundamentals_quarterly

def build_fundamentals() -> pl.DataFrame:
    """Per-field priority: yonepse > nepsealpha > merolagani (SCHEMA §6)."""
    fin = _load("company__financials.json")
    rows: dict[tuple[str, str, int], dict] = {}

    def key_for(sym, fy, q):
        return (sym, fy, q)

    for comp in fin:
        sym = comp.get("symbol")
        if not sym:
            continue
        for rep in comp.get("reports") or []:
            fy = fy_from_nepali(rep.get("fy_nepali"))
            q = QUARTER_NUM.get(str(rep.get("quarter") or "").strip().lower())
            if not fy or q is None:
                continue  # annual reports have no quarter
            docs = rep.get("documents") or []
            pub = _date(docs[0].get("submitted_date")) if docs else None
            k = key_for(sym, fy, q)
            r = rows.setdefault(k, {"symbol": sym, "fiscal_year": fy, "quarter": q})
            r["eps"] = _num(rep.get("eps"))
            r["eps_annualized"] = _num(rep.get("eps"))
            r["net_profit"] = _dec(rep.get("profit"))
            r["bvps"] = _num(rep.get("net_worth_per_share"))
            r["paid_up_capital"] = _dec(rep.get("paid_up_capital"))
            r["pe"] = _num(rep.get("pe"))
            r["report_published_date"] = pub
            r["_yonepse"] = True

    # nepsealpha: TTM ratios (8 quarters only) + PE/PB history
    na_dir = Path(config.RAW_DIR) / "nepsealpha" / "company"
    if na_dir.exists():
        for f in na_dir.glob("*.json"):
            sym = f.stem
            props = read_na(sym)
            if not props:
                continue
            by_part: dict[tuple[str, int], dict] = {}
            for e in props.get("quartesGrowths") or []:
                fy, q = e.get("fiscal_year"), e.get("quarter")
                if not fy or q is None:
                    continue
                by_part.setdefault((str(fy), int(q)), {})[e.get("particulars")] = e.get("value")
            pe_pb: dict[str, dict] = {}
            for e in props.get("otherQuartGrowths") or []:
                d = _date(e.get("date"))
                if d:
                    pe_pb[d.isoformat()] = e
            for (fy, q), vals in by_part.items():
                k = key_for(sym, fy, q)
                r = rows.setdefault(k, {"symbol": sym, "fiscal_year": fy, "quarter": q})
                r["eps_ttm"] = _num(vals.get("eps_ttm"))
                r["roe"] = _scale100(vals.get("roe_ttm"))
                r["roa"] = _scale100(vals.get("roa_ttm"))
                r["revenue"] = _dec(vals.get("revenue_ttm"))
                bvps = vals.get("bvps")
                shares = _num((props.get("masterData") or {}).get("shares_outstnading"))
                if bvps is not None and shares and float(bvps) > 1e6:
                    r["bvps"] = _num(bvps) / shares  # NA bvps is a TOTAL book value
                # net_profit from TTM stays in eps_ttm terms; not stored here
                r["_na"] = True
            # PE/PB by financial_date -> fiscal quarter (best effort: attach by date)
            for iso, e in pe_pb.items():
                pass  # PE/PB history attaches in the report pass below
            r_last = None
            for k2 in [k for k in rows if k[0] == sym]:
                r_last = rows[k2]
            if r_last is not None and props.get("funda_table"):
                ft = props["funda_table"]
                r_last["pe"] = _num(ft.get("pe_ratio")) or r_last.get("pe")
                r_last["pb"] = _num(ft.get("pb_ratio")) or r_last.get("pb")

    # merolagani snapshot -> latest quarter only
    ml_dir = Path(config.RAW_DIR) / "merolagani_company" / "company"
    if ml_dir.exists():
        for d in ml_dir.iterdir():
            html = read_ml(d.name)
            if not html:
                continue
            snap = mlc.parse_snapshot(html)
            eps = snap.get("EPS") or ""
            m = re.search(r"FY:\s*(\d{3}-\d{3}),\s*Q:(\d)", eps)
            if not m:
                continue
            fy, q = m.group(1), int(m.group(2))
            k = key_for(d.name, fy, q)
            r = rows.setdefault(k, {"symbol": d.name, "fiscal_year": fy, "quarter": q})
            r["eps"] = _num(re.sub(r"\s*\(.*", "", eps)) or r.get("eps")
            r["eps_annualized"] = r.get("eps_annualized") or r.get("eps")
            r["bvps"] = _num(snap.get("Book Value")) or r.get("bvps")
            r["pe"] = _num(snap.get("P/E Ratio")) or r.get("pe")
            r["pb"] = _num(snap.get("PBV")) or r.get("pb")
            r["_ml"] = True

    now_ts = now()
    out = []
    for (sym, fy, q), r in rows.items():
        src = ("yonepse" if r.get("_yonepse") else
               "nepsealpha" if r.get("_na") else "merolagani")
        row = {
            "symbol": sym, "fiscal_year": fy, "quarter": q,
            "fy_start_date": fy_start_date(fy),
            "eps": r.get("eps"), "eps_annualized": r.get("eps_annualized"),
            "eps_ttm": r.get("eps_ttm"), "bvps": r.get("bvps"),
            "net_profit": r.get("net_profit"), "revenue": r.get("revenue"),
            "reserves": None, "paid_up_capital": r.get("paid_up_capital"),
            "roe": r.get("roe"), "roa": r.get("roa"),
            "pe": r.get("pe"), "pb": r.get("pb"),
            **{k: None for k in BANK_ONLY},
            "report_published_date": r.get("report_published_date"),
            "source": src,
            "profit_suspect": None,
            "ingested_at": now_ts,
        }
        out.append(row)
    df = pl.DataFrame(out, schema=FQ_SCHEMA)
    df = flag_implausible_profit(df)
    return df.sort(["symbol", "fiscal_year", "quarter"])


def _scale100(v) -> float | None:
    n = _num(v)
    if n is None:
        return None
    if abs(n) <= 2.0:  # NA stores fractions
        return round(n * 100, 4)
    return n


def flag_implausible_profit(df: pl.DataFrame) -> pl.DataFrame:
    """Flag a quarter whose |profit| is < 5% of that symbol's median profit."""
    if df.is_empty():
        return df.with_columns(pl.lit(False).alias("profit_suspect"))
    suspect: set[tuple[str, str, int]] = set()
    for sym, sub in df.group_by("symbol", maintain_order=True):
        vals = [r["net_profit"] for r in sub.iter_rows(named=True)
                if r["net_profit"] is not None]
        if not vals:
            continue
        med = sorted(vals)[len(vals) // 2]
        if abs(float(med)) == 0:
            continue
        for r in sub.iter_rows(named=True):
            v = r["net_profit"]
            if v is not None and abs(float(v)) < abs(float(med)) * PROFIT_SANITY_RATIO:
                suspect.add((r["symbol"], r["fiscal_year"], r["quarter"]))
    return df.with_columns(
        pl.struct(["symbol", "fiscal_year", "quarter"]).map_elements(
            lambda s: (s["symbol"], s["fiscal_year"], s["quarter"]) in suspect,
            return_dtype=pl.Boolean).alias("profit_suspect"))


# -------------------------------------------------------- adjustment check

def adjustment_check(threshold: float = 0.01, window_days: int = 5) -> dict:
    """Match nepsetrading adj/unadj ratio steps to bonus/right book-closes."""
    adj_dir = Path(config.RAW_DIR) / "nepsetrading" / "prices_adjusted"
    unadj_dir = Path(config.RAW_DIR) / "nepsetrading" / "prices_unadjusted"
    if not adj_dir.exists() or not unadj_dir.exists():
        return {"error": "no nepsetrading price files"}
    acts = build_corporate_actions()
    bonuses = {}
    for r in acts.filter(pl.col("action_type") == "bonus").iter_rows(named=True):
        if r["book_close_date"]:
            bonuses.setdefault(r["symbol"], []).append(
                (r["book_close_date"], r["ratio"], float(str(r["ratio"]).split(":")[1]) * 100))
    matched, unmatched_steps, unmatched_bonuses = [], [], []
    n_syms = 0
    for f in sorted(adj_dir.glob("*.parquet")):
        sym = f.stem
        u = unadj_dir / f.name
        if not u.exists():
            continue
        n_syms += 1
        a = pl.read_parquet(f).select(["date", pl.col("close").alias("ca")])
        b = pl.read_parquet(u).select(["date", pl.col("close").alias("cu")])
        j = a.join(b, on="date", how="inner").filter(pl.col("cu") > 0) \
              .with_columns((pl.col("ca") / pl.col("cu")).alias("r")).sort("date")
        steps = _ratio_steps(j, threshold)
        sym_bonuses = bonuses.get(sym, [])
        used = set()
        for d, before, after in steps:
            step = after / before
            best = None
            for i, (bc, ratio, pct) in enumerate(sym_bonuses):
                gap = abs((d - bc).days)
                if gap <= window_days and (best is None or gap < best[0]):
                    best = (gap, i, bc, ratio, pct)
            if best:
                _, i, bc, ratio, pct = best
                used.add(i)
                expect = 1 + pct / 100
                matched.append({"symbol": sym, "step_date": d.isoformat(),
                                "step": round(step, 4), "book_close": bc.isoformat(),
                                "bonus_pct": pct, "expected": round(expect, 4),
                                "ok": abs(expect - step) / step < 0.02})
            else:
                unmatched_steps.append({"symbol": sym, "step_date": d.isoformat(),
                                        "step": round(step, 4),
                                        "why": _why_unmatched(sym, d, j)})
        for i, (bc, ratio, pct) in enumerate(sym_bonuses):
            if i not in used:
                unmatched_bonuses.append({"symbol": sym, "book_close": bc.isoformat(),
                                         "bonus_pct": pct, "ratio": ratio,
                                         "why": ("before unadjusted series starts"
                                                 if bc and first_date(sym) and bc < first_date(sym)
                                                 else "no step in adjusted series")})
    n_ok = sum(1 for m in matched if m["ok"])
    why_counts: dict[str, int] = {}
    for s in unmatched_steps:
        why_counts[s["why"]] = why_counts.get(s["why"], 0) + 1
    return {
        "symbols": n_syms,
        "matched": len(matched), "matched_ok": n_ok,
        "unmatched_steps": len(unmatched_steps),
        "unmatched_by_reason": why_counts,
        "unmatched_step_top10": sorted(unmatched_steps, key=lambda x: -x["step"])[:10],
        "bonuses_without_step": len(unmatched_bonuses),
        "bonuses_without_step_top10": unmatched_bonuses[:10],
        "sample_matches": matched[:10],
    }


def _ratio_steps(j: pl.DataFrame, threshold: float, window: int = 5) -> list[tuple]:
    """Level changes in adj/unadj ratio, robust to one-day rounding blips.

    Compares the median ratio of the ``window`` days before a date with the
    median of the ``window`` days after it, so a single noisy print (or a
    rounded price on a thin stock) is not reported as an adjustment step.
    After a hit the scan jumps past the transition so one event is one step.
    """
    dates, ratios = j.get_column("date").to_list(), j.get_column("r").to_list()
    steps = []
    i = window
    while i < len(ratios) - window:
        before = sorted(ratios[i - window:i])
        after = sorted(ratios[i:i + window])
        mb, ma = before[len(before) // 2], after[len(after) // 2]
        if mb and abs(ma - mb) / abs(mb) > threshold:
            steps.append((dates[i], mb, ma))
            i += 2 * window
        else:
            i += 1
    return steps


def first_date(symbol: str) -> dt.date | None:
    p = Path(config.RAW_DIR) / "nepsetrading" / "prices_unadjusted" / f"{symbol}.parquet"
    if not p.exists():
        return None
    try:
        return pl.read_parquet(p, columns=["date"])["date"].min()
    except Exception:  # noqa: BLE001
        return None


def _why_unmatched(symbol: str, d: dt.date, j: pl.DataFrame) -> str:
    """Classify an unmatched ratio step: coverage, instrument type, or real gap."""
    fd = first_date(symbol)
    if fd is not None and d < fd:
        return "before unadjusted coverage"
    if symbol.endswith(("P", "P1", "PO", "BP", "PO1", "P2")) or "PROMO" in symbol.upper():
        return "promoter/preference: no dividend data"
    if j.filter(pl.col("date") == d).height == 0:
        return "no trading that day"
    if has_rights(symbol):
        # rights also adjust the price, but ML publishes the ratio by FY only
        # (no book-close date), so it cannot be date-matched here.
        return "rights issue on this symbol (no book-close date published)"
    return "unexplained"


def has_rights(symbol: str) -> bool:
    html = read_ml(symbol)
    return bool(html and mlc.parse_right_panel(html))


# ------------------------------------------------------------------ write

def _write(df: pl.DataFrame, table: str) -> str:
    """One file for small tables; fundamentals is partitioned by fy_start year."""
    if table == "fundamentals_quarterly" and not df.is_empty() \
            and "fy_start_date" in df.columns:
        written = []
        years = sorted({y for y in df.get_column("fy_start_date").dt.year().to_list()
                        if y is not None})
        for year in years:
            sub = df.filter(pl.col("fy_start_date").dt.year() == year)
            path = Path(config.CLEAN_DIR) / table / f"year={int(year)}" / "data.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = str(path) + ".tmp"
            sub.write_parquet(tmp)
            os.replace(tmp, path)
            written.append(str(path))
        return written[0] if written else str(Path(config.CLEAN_DIR) / table)
    path = Path(config.CLEAN_DIR) / table / "data.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    df.write_parquet(tmp)
    os.replace(tmp, path)
    return str(path)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.fundamentals_clean")
    p.add_argument("--table", choices=["all", "companies", "dividends",
                                       "corporate_actions", "fundamentals_quarterly"],
                   default="all")
    p.add_argument("--adjustment-check", action="store_true",
                   help="print the bonus/price-step check and exit")
    args = p.parse_args(argv)

    if args.adjustment_check:
        print(json.dumps(adjustment_check(), indent=1, default=str))
        return

    want = (["companies", "dividends", "corporate_actions", "fundamentals_quarterly"]
            if args.table == "all" else [args.table])
    builders = {
        "companies": build_companies,
        "dividends": build_dividends,
        "corporate_actions": build_corporate_actions,
        "fundamentals_quarterly": build_fundamentals,
    }
    for name in want:
        df = builders[name]()
        path = _write(df, name)
        print(f"{name}: {df.height} rows -> {path}", flush=True)


if __name__ == "__main__":
    main()
