"""Tests: multi-source merge-raw (STEP4G). All data synthetic."""
from __future__ import annotations

import datetime as dt

import polars as pl
import pytest

from nepse import config, ingest_log, schema
from nepse.cli import main
from nepse.sources import chukul
from nepse.sources import merge_raw as mr
from nepse.sources import sharehub as shmod

DAY = dt.date(2023, 8, 2)
KEY = "2023-08-02"


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    yield


def _canon_row(cid: str, rate: str = "100.00", sym: str = "NABIL", src: str = "viking303") -> dict:
    from decimal import Decimal

    return {
        "contract_id": cid, "trade_date": DAY, "trade_time": None,
        "symbol": sym, "buyer_broker": 58, "seller_broker": 26, "quantity": 10,
        "rate": rate, "amount": str(Decimal(rate) * 10), "source": src,
        "ingested_at": schema.utcnow(),
    }


def _canon(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]


def _write_base(rows: list[dict], source: str = "viking303") -> None:
    from nepse import storage

    df = _canon(rows).with_columns(pl.lit(source).alias("source"))
    storage.write_clean_day(df, "floorsheet", DAY.year, KEY, pk=["contract_id"])


def _chukul_raw(rows: list[tuple[str, float]]) -> None:
    now = schema.utcnow()
    frame = chukul.rows_to_frame(
        [{"transaction": t, "symbol": "NABIL", "buyer": "58", "seller": "26",
          "quantity": 10.0, "rate": r, "amount": 10.0 * r} for t, r in rows], now)
    chukul.write_day(KEY, frame)
    chukul.append_manifest(KEY, len(rows), 1, "done", None, now)


def _sharehub_raw(rows: list[tuple[int, float]]) -> None:
    base = dt.datetime(2023, 8, 2, tzinfo=dt.timezone.utc)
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
            "buyerBrokerName": ["Broker A"] * len(rows),
            "sellerBrokerName": ["Broker B"] * len(rows),
            "tradeTime": [base.replace(hour=10)] * len(rows),
            "fetched_at": [schema.utcnow()] * len(rows),
        },
        schema={k: v for k, v in shmod.RAW_SCHEMA.items() if k != "name" and k != "iconUrl"},
    )
    # Full raw shape (name/iconUrl included) then write.
    frame = frame.with_columns(pl.lit("n").alias("name"), pl.lit("u").alias("iconUrl"))
    frame = frame.select(shmod.RAW_COLUMNS)
    shmod.write_day(KEY, frame)
    shmod.append_manifest(KEY, len(rows), 1, "done", None, schema.utcnow())


def _fresh(*sources: str) -> dict[str, dict]:
    return {s: mr.manifest_row(s, KEY) for s in sources}  # type: ignore[misc]


def test_three_source_union_and_priority() -> None:
    _write_base([_canon_row("A", "100.00"), _canon_row("B", "100.00")])
    _chukul_raw([("B", 101.0), ("C", 101.0)])
    _sharehub_raw([(int("2023080201017199"), 102.0), (int("2023080201017200"), 102.0)])
    res = mr.merge_one(KEY, _fresh("chukul", "sharehub"), 5, schema.utcnow())
    assert not res["failed"] and not res["skipped"]
    assert res["source"] == "chukul+sharehub+viking303"
    day = pl.read_parquet(config.CLEAN_DIR / "floorsheet" / "year=2023" / f"{KEY}.parquet")
    from decimal import Decimal

    got = {r["contract_id"]: r["rate"] for r in day.to_dicts()}
    assert got["A"] == Decimal("100.00")  # viking-only kept
    assert got["B"] == Decimal("101.00")  # chukul beat viking
    assert got["C"] == Decimal("101.00")  # chukul-only (sharehub had other IDs)
    assert day.filter(pl.col("contract_id") == "2023080201017199").height == 1
    assert res["mism"]["rate"] >= 1 and res["mism"]["symbol"] == 0


def test_sharehub_beats_chukul_on_overlap() -> None:
    # Same ID in all three: sharehub must win.
    _sharehub_raw([(9001, 102.0)])
    _chukul_raw([("9001", 101.0)])
    _write_base([_canon_row("9001", "100.00")])
    res = mr.merge_one(KEY, _fresh("chukul", "sharehub"), 1, schema.utcnow())
    day = pl.read_parquet(config.CLEAN_DIR / "floorsheet" / "year=2023" / f"{KEY}.parquet")
    from decimal import Decimal

    assert day.filter(pl.col("contract_id") == "9001")["rate"][0] == Decimal("102.00")
    assert res["mism"]["rate"] == 2  # viking->chukul and chukul->sharehub


def test_sharehub_normalization_keeps_time() -> None:
    _sharehub_raw([(int("2023080201017199"), 470.0)])
    day = mr.canonicalize("sharehub", DAY, schema.utcnow())
    assert day is not None and day.height == 1
    assert day["source"][0] == "sharehub"
    assert day["trade_time"][0] == dt.time(10, 0)
    assert day["buyer_broker"][0] == "58"


def test_chukul_redownload_never_clobbers_sharehub() -> None:
    _write_base([_canon_row("X", "102.00")], source="sharehub+viking303")
    old = schema.utcnow() - dt.timedelta(hours=1)
    ingest_log.append("sharehub+viking303", "floorsheet", KEY, "done",
                      rows_fetched=1, rows_expected=1, fetched_at=old)
    _chukul_raw([("X", 101.0), ("NEW", 50.0)])  # manifest fetched_at = now > merge
    cands = mr.merge_candidates(["chukul", "sharehub"], KEY, KEY)
    assert [c["key"] for c in cands] == [KEY]
    assert set(cands[0]["fresh"]) == {"chukul"}  # sharehub not fresh
    res = mr.merge_one(KEY, cands[0]["fresh"], 2, schema.utcnow())
    day = pl.read_parquet(config.CLEAN_DIR / "floorsheet" / "year=2023" / f"{KEY}.parquet")
    from decimal import Decimal

    assert day.filter(pl.col("contract_id") == "X")["rate"][0] == Decimal("102.00")
    assert day.filter(pl.col("contract_id") == "NEW").height == 1
    assert "add-only" in (res["reason"] or "")


def test_resume_skips_nothing_new() -> None:
    _write_base([_canon_row("A", "100.00")], source="chukul+viking303")
    _chukul_raw([("A", 100.0)])
    ingest_log.append("chukul+viking303", "floorsheet", KEY, "done",
                      rows_fetched=1, rows_expected=1, fetched_at=schema.utcnow())
    # Chukul manifest is older than the merge log row -> nothing fresh.
    assert mr.merge_candidates(["chukul"], KEY, KEY) == []


def test_merge_chukul_alias(capsys) -> None:
    main(["merge-chukul", "--from", KEY, "--to", KEY, "--workers", "1"])
    out = capsys.readouterr().out
    assert "merge-raw [chukul]: 0 day(s)" in out
    main(["merge-raw", "--sources", "chukul", "--from", KEY, "--to", KEY, "--workers", "1"])
    assert "merge-raw [chukul]: 0 day(s)" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        main(["merge-raw", "--sources", "nope"])
