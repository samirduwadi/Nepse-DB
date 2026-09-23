"""Tests: streaming per-day pipeline (STEP0_FIX).

Covers: log written only after the day file exists (write failure -> no
``done`` row), within-day dedupe on contract_id, idempotent re-run of a day.
Runs through ``cmd_load_archives`` with workers=1 against tiny synthetic
AKT8-shaped archives in tmp dirs.
"""
from __future__ import annotations

import argparse
import datetime as dt

import polars as pl

from nepse import config, ingest_log, storage
from nepse.cli import cmd_load_archives


def _akt8_day(path, *, date: str = "2025-01-05", n_dup_contract: bool = False) -> None:
    base = dt.datetime.fromisoformat(date).replace(
        hour=4, minute=0, tzinfo=dt.timezone.utc
    )
    daynum = date.replace("-", "")
    rows = [
        {
            "symbol": "NABIL",
            "buyerMemberId": "58",
            "sellerMemberId": "26",
            "contractId": int(f"{daynum}00000001"),
            "contractQuantity": 10,
            "contractRate": "100.00",
            "contractAmount": "1000.00",
            "businessDate": base,
            "buyerBrokerName": "Broker A",
            "sellerBrokerName": "Broker B",
            "tradeTime": base.replace(hour=5),
        },
        {
            "symbol": "NIFRA",
            "buyerMemberId": "58",
            "sellerMemberId": "45",
            "contractId": int(f"{daynum}00000001") if n_dup_contract else int(f"{daynum}00000002"),
            "contractQuantity": 5,
            "contractRate": "200.00",
            "contractAmount": "1000.00",
            "businessDate": base,
            "buyerBrokerName": "Broker A",
            "sellerBrokerName": "Broker C",
            "tradeTime": base.replace(hour=6),
        },
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path)


def _run(source_dir, *, reload: bool = False, workers: int = 1, **kw) -> None:
    args = argparse.Namespace(
        source="akt8", from_date=None, to_date=None,
        hf_dir=None, akt8_dir=str(source_dir),
        reload=reload, workers=workers, **kw,
    )
    cmd_load_archives(args)


def _setup(tmp_path, monkeypatch, *, n_dup_contract: bool = False):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    akt8 = tmp_path / "akt8"
    _akt8_day(akt8 / "2025" / "2025-01-05.parquet", n_dup_contract=n_dup_contract)
    return akt8


def _done_keys() -> list[str]:
    log = ingest_log.read_all().filter(pl.col("status") == "done")
    return sorted(log.get_column("partition_key").to_list())


def test_day_file_written_then_logged(tmp_path, monkeypatch) -> None:
    akt8 = _setup(tmp_path, monkeypatch)
    _run(akt8)
    day = config.CLEAN_DIR / "floorsheet" / "year=2025" / "2025-01-05.parquet"
    assert day.exists()
    assert pl.read_parquet(day).height == 2
    assert _done_keys() == ["2025-01-05"]


def test_within_day_dedupe(tmp_path, monkeypatch) -> None:
    akt8 = _setup(tmp_path, monkeypatch, n_dup_contract=True)
    _run(akt8)
    day = config.CLEAN_DIR / "floorsheet" / "year=2025" / "2025-01-05.parquet"
    assert pl.read_parquet(day).height == 1
    rejects = list((tmp_path / "rejects").rglob("*.parquet"))
    assert len(rejects) == 1
    bad = pl.read_parquet(rejects[0])
    assert bad.height == 1 and bad["reason"][0] == "duplicate contract_id"
    # 1 clean of 2 expected -> partial per the ingest_log done rule.
    log = ingest_log.read_all()
    assert log.height == 1
    assert log["partition_key"][0] == "2025-01-05" and log["status"][0] == "partial"


def _content(df: pl.DataFrame) -> pl.DataFrame:
    return df.drop("ingested_at").sort("contract_id")


def test_rerun_idempotent(tmp_path, monkeypatch) -> None:
    akt8 = _setup(tmp_path, monkeypatch)
    _run(akt8)
    day = config.CLEAN_DIR / "floorsheet" / "year=2025" / "2025-01-05.parquet"
    first = _content(pl.read_parquet(day))
    _run(akt8)  # no --reload: skipped
    assert _content(pl.read_parquet(day)).equals(first)
    assert _done_keys() == ["2025-01-05"]
    _run(akt8, reload=True)  # --reload: overwritten, same rows, one done row
    assert _content(pl.read_parquet(day)).equals(first)
    assert _done_keys() == ["2025-01-05"]


def test_write_failure_logs_no_done(tmp_path, monkeypatch) -> None:
    akt8 = _setup(tmp_path, monkeypatch)

    def _boom(*a, **k):
        raise OSError("disk is full (simulated)")

    monkeypatch.setattr(storage, "write_clean_day", _boom)
    _run(akt8)
    day = config.CLEAN_DIR / "floorsheet" / "year=2025" / "2025-01-05.parquet"
    assert not day.exists()
    assert _done_keys() == []
    log = ingest_log.read_all()
    assert log.height == 1 and log["status"][0] == "failed"


def test_contract_ids_are_day_scoped(tmp_path, monkeypatch) -> None:
    """Same contract_id on two days: both day files keep their row (no merge)."""
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    import datetime as dt

    from nepse import schema

    row = {
        "contract_id": "SAME-ID",
        "trade_date": dt.date(2025, 1, 5),
        "trade_time": dt.time(10, 0),
        "symbol": "NABIL",
        "buyer_broker": 58,
        "seller_broker": 26,
        "quantity": 10,
        "rate": "100.00",
        "amount": "1000.00",
        "source": "akt8_tradedata",
        "ingested_at": schema.utcnow(),
    }
    df = pl.DataFrame([row]).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]
    storage.write_clean_day(df, "floorsheet", 2025, "2025-01-05", pk=["contract_id"])
    row2 = dict(row, trade_date=dt.date(2025, 1, 6))
    df2 = pl.DataFrame([row2]).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]
    storage.write_clean_day(df2, "floorsheet", 2025, "2025-01-06", pk=["contract_id"])
    assert pl.read_parquet(tmp_path / "clean/floorsheet/year=2025/2025-01-05.parquet").height == 1
    assert pl.read_parquet(tmp_path / "clean/floorsheet/year=2025/2025-01-06.parquet").height == 1


def test_parallel_workers_finish(tmp_path, monkeypatch) -> None:
    """Regression: the --workers 2 pool must finish, not fork-deadlock.

    Forking after polars' thread pool exists hung workers in futex wait, so
    the pool uses 'spawn'. Run outside the main thread with a timeout so a
    hang fails instead of blocking the suite forever.
    """
    import concurrent.futures

    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    akt8 = tmp_path / "akt8"
    days = ["2025-01-05", "2025-01-06", "2025-01-07"]
    for d in days:
        _akt8_day(akt8 / "2025" / f"{d}.parquet", date=d)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        fut = pool.submit(_run, akt8, workers=2)
        fut.result(timeout=300)
    for d in days:
        assert (config.CLEAN_DIR / "floorsheet" / "year=2025" / f"{d}.parquet").exists()
    assert _done_keys() == days
