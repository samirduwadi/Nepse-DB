"""Tests: Chukul + viking303 union merge (STEP4D). All data synthetic."""
from __future__ import annotations

import datetime as dt

import polars as pl
import pytest

from nepse import config, ingest_log, schema
from nepse.sources import chukul
from nepse.sources import chukul_merge as cm
from nepse.sources import merolagani_counts as counts

DAY = dt.date(2022, 1, 25)


def _canon(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]


def _crow(cid: str, sym: str = "NABIL", rate: str = "100.00", src: str = "viking303") -> dict:
    return {
        "contract_id": cid, "trade_date": DAY, "trade_time": dt.time(10, 0),
        "symbol": sym, "buyer_broker": 58, "seller_broker": 26, "quantity": 10,
        "rate": rate, "amount": "1000.00", "source": src, "ingested_at": schema.utcnow(),
    }


def _raw(txn: str, **kw) -> dict:
    base = {"transaction": txn, "symbol": "NABIL", "buyer": "58", "seller": "26",
            "quantity": 10.0, "rate": 100.0, "amount": 1000.0,
            "fetched_at": schema.utcnow()}
    base.update(kw)
    return base


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    yield


def _write_counts(n: int) -> None:
    pl.DataFrame(
        {"trade_date": [DAY], "n_expected": [n],
         "fetched_at": [schema.utcnow()], "error": [None]}
    ).cast(counts.COUNTS_SCHEMA).write_parquet(str(config.ML_COUNTS_PATH))  # type: ignore[arg-type]


def _write_chukul_day(key: str, rows: list[dict], status: str = "done") -> None:
    now = schema.utcnow()
    frame = pl.DataFrame(rows, schema=chukul.RAW_SCHEMA) if rows else chukul.rows_to_frame([], now)
    chukul.write_day(key, frame)
    chukul.append_manifest(key, len(rows), 1, status, None, now)


def _write_viking_day(key: str, rows: list[dict]) -> None:
    from nepse import storage

    storage.write_clean_day(_canon(rows), "floorsheet", DAY.year, key, pk=["contract_id"])


def test_to_canonical() -> None:
    day = cm.to_canonical(
        pl.DataFrame([_raw("2022012501000001", symbol=" nabil ")]), DAY, schema.utcnow())
    assert day["contract_id"][0] == "2022012501000001"
    assert day["symbol"][0] == "NABIL"
    assert day["buyer_broker"][0] == "58" and day["source"][0] == "chukul"
    assert day["trade_time"][0] is None


def test_merge_chukul_wins_mismatch() -> None:
    vok = _canon([_crow("A"), _crow("B", rate="100.00")])
    ch = _canon([_crow("A", src="chukul"), _crow("B", rate="101.00", src="chukul"),
                 _crow("C", src="chukul")])
    ch = ch.with_columns(pl.col("quantity").cast(pl.Float64))
    merged, mism, vonly = cm.merge_days(vok, ch, schema.utcnow())
    assert mism == 1 and vonly == 0
    assert sorted(merged["contract_id"].to_list()) == ["A", "B", "C"]
    from decimal import Decimal

    assert merged.filter(pl.col("contract_id") == "B")["rate"][0] == Decimal("101.00")
    assert set(merged["source"].to_list()) == {"chukul+viking303"}


def test_merge_viking_only_kept() -> None:
    vok = _canon([_crow("NBF3-1", sym="NBF3"), _crow("A")])
    ch = _canon([_crow("A", src="chukul")]).with_columns(pl.col("quantity").cast(pl.Float64))
    merged, mism, vonly = cm.merge_days(vok, ch, schema.utcnow())
    assert mism == 0 and vonly == 1
    assert sorted(merged["contract_id"].to_list()) == ["A", "NBF3-1"]


def test_merge_empty_viking_source_chukul() -> None:
    merged, mism, vonly = cm.merge_days(
        schema.EMPTY_FLOORSHEET.clone(),
        _canon([_crow("A", src="chukul")]).with_columns(pl.col("quantity").cast(pl.Float64)),
        schema.utcnow(),
    )
    assert mism == 0 and merged.height == 1
    assert set(merged["source"].to_list()) == {"chukul"}


def test_merge_one_e2e_and_resume() -> None:
    key = "2022-01-25"
    _write_counts(3)
    _write_chukul_day(key, [_raw("A", rate=101.0, amount=1010.0), _raw("C")])
    _write_viking_day(key, [_crow("A"), _crow("B")])  # B is viking-only
    cands = cm.merge_candidates("2022-01-25", "2022-01-25")
    assert len(cands) == 1 and cands[0]["n_expected"] == 3
    res = cm.merge_one(key, 3, "done", schema.utcnow())
    assert not res["failed"] and not res["skipped"]
    assert res["n_ok"] == 3 and res["mism"] == 1 and res["viking_only"] == 1
    day = pl.read_parquet(config.CLEAN_DIR / "floorsheet" / "year=2022" / f"{key}.parquet")
    assert sorted(day["contract_id"].to_list()) == ["A", "B", "C"]
    from decimal import Decimal

    assert day.filter(pl.col("contract_id") == "A")["rate"][0] == Decimal("101.00")
    # Logged merge suppresses re-merge; re-download re-opens it.
    ingest_log.append(cm.MERGED_SOURCE, "floorsheet", key, "done",
                      rows_fetched=3, rows_expected=3, fetched_at=schema.utcnow())
    ingest_log.flush()
    assert cm.merge_candidates("2022-01-25", "2022-01-25") == []
    chukul.append_manifest(key, 2, 1, "done", None, schema.utcnow())  # re-downloaded
    assert len(cm.merge_candidates("2022-01-25", "2022-01-25")) == 1


def test_empty_chukul_keeps_viking() -> None:
    key = "2022-01-25"
    _write_counts(2)
    _write_chukul_day(key, [], status="empty")
    _write_viking_day(key, [_crow("A"), _crow("B")])
    res = cm.merge_one(key, 2, "empty", schema.utcnow())
    assert not res["failed"] and not res["skipped"]
    assert res["reason"] == "chukul empty, kept viking303" and res["n_ok"] == 2
    day = pl.read_parquet(config.CLEAN_DIR / "floorsheet" / "year=2022" / f"{key}.parquet")
    assert day.height == 2  # viking rows untouched


def test_both_empty_does_nothing() -> None:
    key = "2022-01-25"
    _write_counts(0)
    _write_chukul_day(key, [], status="empty")
    res = cm.merge_one(key, 0, "empty", schema.utcnow())
    assert res["skipped"] and res["reason"] == "both empty"
    assert not (config.CLEAN_DIR / "floorsheet" / "year=2022" / f"{key}.parquet").exists()
