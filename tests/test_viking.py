"""Tests: viking parser, counts cache, complete-source guard (STEP4A)."""
from __future__ import annotations

import argparse
import datetime as dt
import zipfile

import polars as pl
import pytest

from nepse import config, ingest_log, schema
from nepse.cli import cmd_load_archives
from nepse.sources import merolagani_counts, viking

HEADER = "#,Transact. No.,Symbol,Buyer,Seller,Quantity,Rate,Amount,Date\n"


def _csv(rows: list[str], *, with_page: bool = False) -> bytes:
    head = HEADER if not with_page else "#,Transact. No.,Symbol,Buyer,Seller,Quantity,Rate,Amount,Page,Date\n"
    return (head + "".join(rows)).encode()


def _row(txn: str, sym: str = "NABIL", qty: str = "10", rate: str = "100.00",
         amount: str = "1000.00", date: str = "2014-05-05", page: str = "1",
         with_page: bool = False) -> str:
    base = f"1,{txn},{sym},58,26,{qty},{rate},{amount},"
    return base + (f"{page},{date}\n" if with_page else f"{date}\n")


def _zip(tmp_path, monkeypatch, days: dict[str, bytes]):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    zp = tmp_path / "viking.zip"
    with zipfile.ZipFile(zp, "w", zipfile.ZIP_DEFLATED) as zf:
        for key, data in days.items():
            y, m, d = key.split("-")
            zf.writestr(f"NEPSE_data/{y}/{y}_{m}_{d}_floorsheet.csv", data)
    return zp


def _vrun(zp, **kw) -> None:
    args = argparse.Namespace(
        source="viking", from_date=kw.get("from_date"), to_date=kw.get("to_date"),
        hf_dir=None, akt8_dir=None, viking_zip=str(zp),
        reload=kw.get("reload", False), workers=1,
    )
    cmd_load_archives(args)


def test_viking_parses_commas_and_id_lengths(tmp_path, monkeypatch) -> None:
    zp = _zip(tmp_path, monkeypatch, {
        "2014-05-05": _csv([
            _row("201405051234567", qty='"2,880"', rate='"540.60"', amount='"1,556,928.00"', with_page=True),
            _row("201405057658743", with_page=True),  # 15-digit old id
        ], with_page=True),
    })
    members = viking.day_members(zp)
    n, day = viking.load_viking_day(zp, members["2014-05-05"], "2014-05-05", schema.utcnow())
    assert n == 2
    ok, bad = schema.validate_floorsheet(day, dt.date(2014, 5, 5), check_id_date=True)
    assert ok.height == 2 and bad.height == 0
    assert ok["contract_id"].to_list() == ["201405051234567", "201405057658743"]
    assert ok["quantity"].to_list() == [2880, 10]
    assert ok["trade_time"].to_list() == [None, None]


def test_viking_missing_page_column(tmp_path, monkeypatch) -> None:
    zp = _zip(tmp_path, monkeypatch, {"2016-02-18": _csv([_row("201602183049743", date="2016-02-18")])})
    members = viking.day_members(zp)
    n, day = viking.load_viking_day(zp, members["2016-02-18"], "2016-02-18", schema.utcnow())
    assert n == 1
    ok, _ = schema.validate_floorsheet(day, dt.date(2016, 2, 18), check_id_date=True)
    assert ok.height == 1


def test_viking_float_formatted_csv(tmp_path, monkeypatch) -> None:
    # Newer files render every number as float ("33.0"); brokers/ids must parse.
    zp = _zip(tmp_path, monkeypatch, {"2023-12-18": _csv([
        '1,2023121805005991.0,BBC,33.0,45.0,10.0,3865.0,38650.0,2023-12-18\n',
        '2,2023121805005992.0,BBC,34.0,21.0,10.0,3862.50,38625.00,2023-12-18\n',
    ])})
    members = viking.day_members(zp)
    _, day = viking.load_viking_day(zp, members["2023-12-18"], "2023-12-18", schema.utcnow())
    ok, bad = schema.validate_floorsheet(day, dt.date(2023, 12, 18), check_id_date=True)
    assert ok.height == 2 and bad.height == 0
    assert ok["contract_id"].to_list() == ["2023121805005991", "2023121805005992"]
    assert ok["buyer_broker"].to_list() == ["33", "34"]


def test_viking_id_date_mismatch_rejected(tmp_path, monkeypatch) -> None:
    zp = _zip(tmp_path, monkeypatch, {"2014-05-05": _csv([
        _row("201405051234567"),
        _row("201801025670587"),  # prefix 20180102 != file date
        _row("XYZ-1"),  # no date prefix: exempt, otherwise valid
    ])})
    members = viking.day_members(zp)
    _, day = viking.load_viking_day(zp, members["2014-05-05"], "2014-05-05", schema.utcnow())
    ok, bad = schema.validate_floorsheet(day, dt.date(2014, 5, 5), check_id_date=True)
    assert ok.height == 2 and bad.height == 1
    assert bad["reason"][0] == "contract_id date mismatch"


def test_counts_parse_and_cache(tmp_path, monkeypatch) -> None:
    import pathlib
    html = pathlib.Path("tests/fixtures/merolagani_floorsheet.html").read_text()
    assert len(merolagani_counts._form_fields(html)) == 19
    assert merolagani_counts.parse_n(html) == 3032
    assert merolagani_counts.parse_n("<p>no total here</p>") is None
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    assert merolagani_counts.expected_for() == {}
    merolagani_counts.append(dt.date(2016, 2, 18), 3032)
    assert merolagani_counts.expected_for() == {dt.date(2016, 2, 18): 3032}
    assert merolagani_counts.cached_days() == {dt.date(2016, 2, 18)}


def test_viking_load_uses_cached_n_and_guard(tmp_path, monkeypatch) -> None:
    zp = _zip(tmp_path, monkeypatch, {
        "2014-05-05": _csv([_row("201405051234567"), _row("201405051234568")]),
        "2014-05-06": _csv([_row("201405061234567", date="2014-05-06")]),
    })
    # 2014-05-05 already done from a complete source: viking must skip it.
    ingest_log.append("akt8_tradedata", "floorsheet", "2014-05-05", "done",
                      rows_fetched=10, rows_expected=10)
    merolagani_counts.append(dt.date(2014, 5, 6), 1)
    _vrun(zp)
    assert not (config.CLEAN_DIR / "floorsheet/year=2014/2014-05-05.parquet").exists()
    day = config.CLEAN_DIR / "floorsheet/year=2014/2014-05-06.parquet"
    assert pl.read_parquet(day).height == 1
    log = ingest_log.read_all()
    vlog = log.filter(pl.col("source") == "viking303")
    assert vlog.height == 1 and vlog["status"][0] == "done"
    assert vlog["rows_expected"][0] == 1


def test_viking_missing_n_is_partial(tmp_path, monkeypatch) -> None:
    zp = _zip(tmp_path, monkeypatch, {"2014-05-05": _csv([_row("201405051234567")])})
    _vrun(zp)  # no counts cached
    vlog = ingest_log.read_all().filter(pl.col("source") == "viking303")
    assert vlog.height == 1 and vlog["status"][0] == "partial"
    assert vlog["rows_expected"][0] is None and vlog["error"][0] == "N unavailable"


def test_fetch_counts_circuit_breaker(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    monkeypatch.setattr(config, "ML_COUNT_DELAY", 0)
    monkeypatch.setattr(
        merolagani_counts, "fetch_day", lambda day, client: (None, "boom")
    )
    days = [dt.date(2016, 2, 18) + dt.timedelta(days=i) for i in range(12)]
    with pytest.raises(RuntimeError, match="circuit breaker"):
        merolagani_counts.fetch_counts(days)
