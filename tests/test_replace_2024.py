"""Tests: 2024 replace-not-union (STEP4K). All data synthetic."""
from __future__ import annotations

import datetime as dt

import polars as pl
import pytest

from nepse import config, ingest_log, schema, storage
from nepse.sources import replace_2024 as r24
from nepse.sources import sharehub as shmod

DAY = dt.date(2024, 10, 15)
KEY = "2024-10-15"


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    yield


def _hf_day(n: int = 3) -> None:
    rows = [{
        "contract_id": f"123456789012{i}", "trade_date": DAY, "trade_time": None,
        "symbol": "NABIL", "buyer_broker": "58", "seller_broker": "26", "quantity": 10,
        "rate": "100.00", "amount": "1000.00", "source": "hf_urekmazino69",
        "ingested_at": schema.utcnow(),
    } for i in range(n)]
    df = pl.DataFrame(rows).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]
    storage.write_clean_day(df, "floorsheet", 2024, KEY, pk=["contract_id"])


def _sh_raw(rows: list[tuple[int, float]], n_manifest: int | None = None) -> None:
    base = dt.datetime(2024, 10, 15, tzinfo=dt.timezone.utc)
    frame = pl.DataFrame(
        {
            "symbol": ["NABIL"] * len(rows),
            "buyerMemberId": ["58"] * len(rows),
            "sellerMemberId": ["26"] * len(rows),
            "contractId": [t for t, _ in rows],
            "contractQuantity": [10] * len(rows),
            "contractRate": [r for _, r in rows],
            "contractAmount": [10.0 * r for _, r in rows],
            "businessDate": [base] * len(rows),
            "buyerBrokerName": ["A"] * len(rows),
            "sellerBrokerName": ["B"] * len(rows),
            "tradeTime": [base.replace(hour=10)] * len(rows),
            "fetched_at": [schema.utcnow()] * len(rows),
        },
        schema={k: v for k, v in shmod.RAW_SCHEMA.items() if k not in ("name", "iconUrl")},
    )
    frame = frame.with_columns(pl.lit("n").alias("name"), pl.lit("u").alias("iconUrl"))
    shmod.write_day(KEY, frame.select(shmod.RAW_COLUMNS))
    shmod.append_manifest(KEY, len(rows) if n_manifest is None else n_manifest,
                          1, "done", None, schema.utcnow())


def _nt_raw(rows: list[tuple[str, float]], n_manifest: int | None = None) -> None:
    base = dt.datetime(2024, 10, 15, 14, 59, tzinfo=dt.timezone.utc)
    frame = pl.DataFrame(
        {
            "symbol": ["NABIL"] * len(rows),
            "contract": [t for t, _ in rows],
            "dir": [None] * len(rows),
            "ts": [base] * len(rows),
            "rate": [r for _, r in rows],
            "qty": [10] * len(rows),
            "amt": [10.0 * r for _, r in rows],
            "buyer": ["58"] * len(rows),
            "seller": ["26"] * len(rows),
            "fetched_at": [schema.utcnow()] * len(rows),
        },
        schema={"symbol": pl.String, "contract": pl.String, "dir": pl.String,
                "ts": pl.Datetime(time_unit="us", time_zone="UTC"), "rate": pl.Float64,
                "qty": pl.Int64, "amt": pl.Float64, "buyer": pl.String,
                "seller": pl.String,
                "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC")},
    )
    p = config.RAW_DIR / "nepsetrading" / "floorsheet" / f"{KEY}.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(p)
    mrow = pl.DataFrame(
        {"date": [KEY], "rows": [len(rows) if n_manifest is None else n_manifest],
         "last_page": [1], "status": ["done"], "error": [None],
         "fetched_at": [schema.utcnow()]},
        schema=shmod.MANIFEST_SCHEMA,
    )
    mp = config.RAW_DIR / "nepsetrading" / "manifest.parquet"
    storage._atomic_write(mrow, mp)


def _clean() -> pl.DataFrame:
    return pl.read_parquet(storage.clean_day_path("floorsheet", 2024, KEY))


def test_sharehub_replaces_hf() -> None:
    _hf_day(3)
    _sh_raw([(2024101504008001 + i, 100.0) for i in range(3)])
    res = r24.replace_one(KEY, schema.utcnow())
    assert res["replaced"] and res["source"] == "sharehub"
    day = _clean()
    assert day.height == 3
    assert set(day["source"].to_list()) == {"sharehub"}
    assert day["contract_id"].str.len_chars().unique().to_list() == [16]
    assert day["trade_time"].null_count() == 0


def test_short_winner_keeps_hf() -> None:
    _hf_day(3)
    _nt_raw([("2024101504008001", 100.0), ("2024101504008002", 100.0)])  # 2 < 3
    res = r24.replace_one(KEY, schema.utcnow())
    assert not res["replaced"] and res["source"] == "hf_urekmazino69"
    assert "nepsetrading short 2/3" in (res["reason"] or "")
    assert set(_clean()["source"].to_list()) == {"hf_urekmazino69"}


def test_content_check_failure_keeps_hf() -> None:
    _hf_day(3)
    # Same count, but one HF value tuple absent from the winner (rate differs).
    _sh_raw([(2024101504008001, 100.0), (2024101504008002, 100.0),
             (2024101504008003, 999.0)])
    res = r24.replace_one(KEY, schema.utcnow())
    assert not res["replaced"]
    assert "content check" in (res["reason"] or "")
    assert _clean().height == 3


def test_nepsetrading_wins_without_sharehub() -> None:
    _hf_day(2)
    _nt_raw([("2024101504008001", 100.0), ("2024101504008002", 100.0)])
    res = r24.replace_one(KEY, schema.utcnow())
    assert res["replaced"] and res["source"] == "nepsetrading"
    assert _clean()["trade_time"].null_count() == 0


def test_idempotent_via_log() -> None:
    _hf_day(2)
    _sh_raw([(2024101504008001, 100.0), (2024101504008002, 100.0)])
    assert [c["key"] for c in r24.candidates(KEY, KEY)] == [KEY]
    res = r24.replace_one(KEY, schema.utcnow())
    ingest_log.append(res["source"], "floorsheet", KEY, "done",
                      rows_fetched=res["n_ok"], rows_expected=res["n_exp"],
                      error=res["error"], fetched_at=schema.utcnow())
    assert r24.candidates(KEY, KEY) == []
    # A kept decision also suppresses re-runs until manifests change.
    _hf_day(3)
    _nt_raw([("2024101504008001", 100.0)])
    res2 = r24.replace_one(KEY, schema.utcnow())
    ingest_log.append(res2["source"], "floorsheet", KEY, "done",
                      rows_fetched=res2["n_ok"], rows_expected=res2["n_exp"],
                      error=res2["error"], fetched_at=schema.utcnow())
    assert r24.candidates(KEY, KEY) == []


def test_force_bypasses_content_check() -> None:
    _hf_day(3)
    _sh_raw([(2024101504008001, 100.0), (2024101504008002, 100.0),
             (2024101504008003, 999.0)])  # fails content check (see above test)
    res = r24.replace_one(KEY, schema.utcnow())
    assert not res["replaced"]
    ingest_log.append(res["source"], "floorsheet", KEY, "done",
                      rows_fetched=res["n_ok"], rows_expected=res["n_exp"],
                      error=res["error"], fetched_at=schema.utcnow())
    assert r24.candidates(KEY, KEY) == []  # kept: suppressed...
    assert [c["key"] for c in r24.candidates(KEY, KEY, force={KEY})] == [KEY]  # ...unless forced
    forced = r24.replace_one(KEY, schema.utcnow(), force=True)
    assert forced["replaced"] and forced["source"] == "sharehub"
    assert r24.OWNER_NOTE in (forced["error"] or "")
