"""Unit tests for the sectors table + symbol->sector map (STEP7B). No network."""
from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from nepse import config
from nepse.sources import sectors as secs


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    d = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_DIR", d)
    monkeypatch.setattr(config, "CLEAN_DIR", d / "clean")
    monkeypatch.setattr(config, "RAW_DIR", d / "raw")
    yield


def _write_cache(root: Path) -> None:
    raw = Path(config.RAW_DIR) / "nepalstock"
    (raw / "security").mkdir(parents=True)
    (raw / "sector.json").write_text(json.dumps({"sectors": [
        {"id": 37, "sectorDescription": "Commercial Banks",
         "regulatoryBody": "Nepal Rastra Bank"},
        {"id": 41, "sectorDescription": "Hydro Power",
         "regulatoryBody": "Nepal Hydropower Board"},
    ]}))
    (raw / "company_list.json").write_text(json.dumps([
        {"symbol": "NABIL", "sectorName": "Commercial Banks"},
        {"symbol": "C30MF", "sectorName": "Commercial Banks"},
    ]))
    (raw / "security" / "9999.json").write_text(json.dumps(
        {"securityData": {"symbol": "ACEDPO", "sector": "Development Banks"}}))
    (raw / "index_sharehub.json").write_text(json.dumps([
        {"id": 5, "nepseIndexId": 51, "symbol": "BANKING"},
        {"id": 8, "nepseIndexId": 54, "symbol": "HYDROPOWER"},
        {"id": 16, "nepseIndexId": 66, "symbol": "MUTUAL"},
    ]))


def test_security_class_from_sector_text() -> None:
    assert secs.security_class("Promotor Share", "equity") == "promoter_share"
    assert secs.security_class("PROMOTSHARE", "equity") == "promoter_share"
    assert secs.security_class("Mutual Fund", "mutual funds") == "mutual_fund"
    assert secs.security_class("Corporate Debenture", "equity") == "debenture"
    assert secs.security_class("CORPDEBEN", "equity") == "debenture"
    assert secs.security_class("Preferred Stock", "equity") == "preference_share"


def test_security_class_from_instrument_type() -> None:
    assert secs.security_class("Commercial Banks", "mutual funds") == "mutual_fund"
    assert secs.security_class("Others", "non-convertible debentures") == "debenture"
    assert secs.security_class("Hotels And Tourism", "preference shares") == "preference_share"
    assert secs.security_class("Hydro Power", "equity") == "equity"
    assert secs.security_class(None, None) == "equity"


def test_sector_id_of_fallbacks() -> None:
    sym_map = {"NABIL": 37}
    assert secs.sector_id_of("NABIL", "Commercial Banks", sym_map) == 37
    assert secs.sector_id_of("OLD", "Non-Life Insurance", sym_map) == 43
    assert secs.sector_id_of("XYZ", "Mutual Fund", sym_map) is None
    assert secs.sector_id_of("XYZ", None, sym_map) is None


def test_symbol_sector_name_map_from_cache(tmp_path, monkeypatch) -> None:
    _write_cache(tmp_path)
    m = secs.symbol_sector_name_map(Path(config.RAW_DIR) / "nepalstock")
    assert m == {"NABIL": "Commercial Banks", "C30MF": "Commercial Banks",
                 "ACEDPO": "Development Banks"}


def test_symbol_sector_id_map(tmp_path) -> None:
    _write_cache(tmp_path)
    m = secs.symbol_sector_id_map(Path(config.RAW_DIR) / "nepalstock")
    # ACEDPO's sector (44) is not in the fake sector.json, so it drops out
    assert m == {"NABIL": 37, "C30MF": 37}


def test_build_sectors(tmp_path, monkeypatch) -> None:
    _write_cache(tmp_path)
    df = secs.build_sectors()
    assert df.height == 16
    assert df["sector_id"].is_unique().all()
    assert df.filter(pl.col("is_issuer_sector") == False).height == 4  # noqa: E712
    mf = df.filter(pl.col("name") == "Mutual Fund").to_dicts()[0]
    assert mf["sector_id"] == 900 and mf["sub_index_name"] == "MUTUAL"
    assert mf["nepse_index_id"] == 66 and mf["sharehub_index_id"] == 16
    nabil_row = df.filter(pl.col("sector_id") == 37).to_dicts()[0]
    assert nabil_row["regulator"] == "Nepal Rastra Bank"
    extra = df.filter(~pl.col("is_issuer_sector"))["sector_id"].to_list()
    assert all(s >= 900 for s in extra)


def test_sector_name_to_id(tmp_path) -> None:
    _write_cache(tmp_path)
    m = secs.sector_name_to_id()
    assert m == {"Commercial Banks": 37, "Hydro Power": 41}
