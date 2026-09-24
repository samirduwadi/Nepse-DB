"""Tests: fundamentals raw downloaders (STEP6A). HTTP mocked; samples are the
real saved pages/JSON from docs/samples/fundamentals/."""
from __future__ import annotations

import datetime as dt
import json
import pathlib

import httpx
import polars as pl
import pytest

from nepse import config
from nepse.sources import _prices_common as pc
from nepse.sources import merolagani_company as mlc
from nepse.sources import nepsealpha as na
from nepse.sources import yonepse as yn

SAMPLES = pathlib.Path("docs/samples/fundamentals")


def _sample(name: str) -> str:
    return (SAMPLES / name).read_text(encoding="utf-8", errors="replace")


def _json(name: str):
    return json.loads(_sample(name))


# ------------------------------------------------------------- yonepse

def test_yonepse_profiles_active_symbols() -> None:
    payload = _json("yonepse_profiles.json")
    syms = yn.profile_symbols(payload)
    assert "NABIL" in syms
    assert len(syms) > 300  # status == 'A' subset of 647 rows
    # the live upstream shape is a list of dicts; both must work
    assert yn.profile_symbols([{"symbol": "NABIL", "status": "A"},
                               {"symbol": "GONE", "status": "D"}]) == {"NABIL"}


def test_yonepse_financials_shape() -> None:
    fin = _json("yonepse_financials.json")
    assert isinstance(fin, list) and len(fin) > 250
    nabil = next(c for c in fin if c["symbol"] == "NABIL")
    assert nabil["reports"] and "fy_nepali" in nabil["reports"][0]


def test_yonepse_dividend_join_and_bonus() -> None:
    """Records are keyed by index into the file's own ``symbols`` list."""
    div = _json("yonepse_dividends.json")
    rows = [r for r in yn.dividend_rows(div) if r["symbol"] == "NABIL"]
    assert rows and all(r["bookclose"] or r["announce"] for r in rows)
    bonus = yn.bonus_events(rows)
    assert {r["bonus"] for r in bonus} >= {"20.00", "30.00", "33.5", "18.5"}
    # the 33.5% bonus with the 2020-12-30 book close = the x1.335 price step
    hit = next(r for r in bonus if r["bonus"] == "33.5")
    assert hit["bookclose"] == "2020-12-30"


def test_yonepse_store_and_manifest(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    assert yn.local_name("data/company/financials.json") == "company__financials.json"
    path = yn.store_file("2026-09-24", "dividend__history.json", b'{"records": []}')
    assert pathlib.Path(path).exists()
    pc.append_manifest("yonepse", {"symbol": "dividend__history.json", "rows": 0,
                                   "first_date": None, "last_date": None,
                                   "status": "done", "error": None,
                                   "commit_sha": "abc123", "fetched_at": pc.utcnow()},
                       yn.MANIFEST_SCHEMA)
    m = pc.read_manifest("yonepse", yn.MANIFEST_SCHEMA)
    assert m["commit_sha"].to_list() == ["abc123"]


# ---------------------------------------------------------- nepsealpha

def test_nepsealpha_parse_props_sample() -> None:
    props = na.parse_props(_sample("nepsealpha_NABIL.html"))
    assert props["symbol"] == "NABIL"
    assert na.quarter_count(props) == 8  # 8-quarter window
    assert props["masterData"]["shares_outstnading"] > 0
    assert "financialsEPS" in props and "quartesGrowths" in props


def test_nepsealpha_parse_missing_page() -> None:
    with pytest.raises(ValueError):
        na.parse_props("<html><body>nope</body></html>")


def test_nepsealpha_store_and_resume(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    props = na.parse_props(_sample("nepsealpha_UPPER.html"))
    na.store_props("UPPER", props)
    f = tmp_path / "nepsealpha" / "company" / "UPPER.json"
    assert json.loads(f.read_text())["symbol"] == "UPPER"
    pc.append_manifest("nepsealpha", {"symbol": "UPPER", "rows": 8, "first_date": None,
                                     "last_date": None, "status": "done", "error": None,
                                     "fetched_at": pc.utcnow()}, na.MANIFEST_SCHEMA)
    assert "UPPER" in pc.manifest_done_symbols("nepsealpha", na.MANIFEST_SCHEMA)


def test_nepsealpha_fetch_403_raises_blocked() -> None:
    class _Status:
        status_code = 403

    class C:
        def __init__(self): self.closed = False
        def get(self, url, params=None, timeout=60): return _Status()
        def close(self): self.closed = True

    with pytest.raises(na.BlockedError):
        na.fetch_props(C(), "NABIL", pc.RateLimiter(1000.0))


# --------------------------------------------------------- merolagani

def test_ml_snapshot_and_panels() -> None:
    html = _sample("merolagani_NABIL.html")
    snap = mlc.parse_snapshot(html)
    assert "EPS" in snap and "Book Value" in snap
    div = mlc.parse_dividend_panel(html)
    assert div[0] == ("10.80%", "082-083")
    assert any(fy == "076-077" for _, fy in div)  # deep tail present
    assert mlc.parse_bonus_panel(html) == []  # empty on this route (STEP6A finding)


def test_ml_form_and_tab_postback() -> None:
    html = _sample("merolagani_NABIL.html")
    form = mlc.tab_postback_form(html, mlc.TABS["quarterly"])
    assert form["__EVENTTARGET"].endswith("lnkQuaterlyTab")  # typo is literal
    assert "__VIEWSTATE" in form


def test_ml_store_tabs(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    mlc.store_tab("NABIL", "dividend", "<html>x</html>")
    assert (tmp_path / "merolagani_company" / "company" / "NABIL" / "dividend.html").exists()
