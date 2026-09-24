"""Tests: schema validation, amount tolerance, fractional qty, dedupe, log rules."""
from __future__ import annotations

import datetime as dt

import polars as pl
import pytest

from nepse import ingest_log, schema, storage


def _row(**kw: object) -> dict:
    base = {
        "contract_id": "2026090205010473",
        "trade_date": dt.date(2026, 9, 2),
        "trade_time": dt.time(10, 46),
        "symbol": "NABIL",
        "buyer_broker": 58,
        "seller_broker": 26,
        "quantity": 10.0,
        "rate": "540.60",
        "amount": "5406.00",
        "source": "akt8_tradedata",
        "ingested_at": schema.utcnow(),
    }
    base.update(kw)
    return base


def _frame(*rows: dict) -> pl.DataFrame:
    return pl.DataFrame(list(rows))


def _one(**kw: object) -> pl.DataFrame:
    return _frame(_row(**kw))


def test_valid_row_passes() -> None:
    ok, bad = schema.validate_floorsheet(_frame(_row()), dt.date(2026, 9, 2))
    assert ok.height == 1 and bad.height == 0
    assert ok.schema["contract_id"] == pl.String
    assert ok.schema["quantity"] == pl.Int64
    assert ok.schema["buyer_broker"] == pl.String


def test_amount_tolerance_boundary() -> None:
    # qty=1, rate=100: tol = max(1.00, 0.10) = 1.00. Diff 1.00 passes, 1.01 fails.
    ok, _ = schema.validate_floorsheet(
        _one(quantity=1.0, rate="100.00", amount="101.00"), dt.date(2026, 9, 2)
    )
    assert ok.height == 1
    ok, bad = schema.validate_floorsheet(
        _one(quantity=1.0, rate="100.00", amount="101.01"), dt.date(2026, 9, 2)
    )
    assert ok.height == 0 and bad["reason"][0] == "amount mismatch"


def test_amount_relative_tolerance() -> None:
    # large amount: 0.001*amount tolerance; 200k trade allows 200 diff.
    ok, _ = schema.validate_floorsheet(
        _one(quantity=1000.0, rate="200.00", amount="200150.00"),
        dt.date(2026, 9, 2),
    )
    assert ok.height == 1
    ok, bad = schema.validate_floorsheet(
        _one(contract_id="x2", quantity=1000.0, rate="200.00", amount="200250.00"),
        dt.date(2026, 9, 2),
    )
    assert ok.height == 0 and bad["reason"][0] == "amount mismatch"


def test_fractional_qty_rejected_never_rounded() -> None:
    ok, bad = schema.validate_floorsheet(
        _one(quantity=40.5, amount="21864.30"), dt.date(2026, 9, 2)
    )
    assert ok.height == 0 and bad["reason"][0] == "fractional quantity"


@pytest.mark.parametrize(
    "kw,reason",
    [
        ({"quantity": 0.0}, "bad quantity"),
        ({"quantity": -5.0}, "bad quantity"),
        ({"rate": "0.00"}, "bad rate"),
        ({"amount": "0.00"}, "bad amount"),
        ({"contract_id": ""}, "null contract_id"),
        ({"symbol": ""}, "null symbol"),
        ({"buyer_broker": None}, "null broker"),
        ({"buyer_broker": ""}, "null broker"),
        ({"buyer_broker": "D01"}, None),  # dealer code passes (reason None = ok)
        ({"buyer_broker": "058"}, None),  # validated as text; normalization strips zeros
        ({"buyer_broker": "XX!"}, "bad broker"),
        ({"seller_broker": "1234"}, "bad broker"),
    ],
)
def test_bad_rows_rejected(kw: dict, reason: str | None) -> None:
    ok, bad = schema.validate_floorsheet(_frame(_row(**kw)), dt.date(2026, 9, 2))
    if reason is None:
        assert ok.height == 1 and bad.height == 0
    else:
        assert ok.height == 0 and bad["reason"][0] == reason


def test_trade_date_mismatch_rejected() -> None:
    ok, bad = schema.validate_floorsheet(_frame(_row()), dt.date(2026, 9, 3))
    assert ok.height == 0 and bad["reason"][0] == "trade_date mismatch"


def test_duplicate_contract_id_rejected() -> None:
    r2 = _row(contract_id="2026090205010473", quantity=5.0, amount="2703.00")
    ok, bad = schema.validate_floorsheet(_frame(_row(), r2), dt.date(2026, 9, 2))
    assert ok.height == 1 and bad.height == 1
    assert bad["reason"][0] == "duplicate contract_id"


def test_ingest_log_done_rule() -> None:
    assert ingest_log.is_done(10, 10) is True
    assert ingest_log.is_done(9, 10) is False
    assert ingest_log.is_done(5, None) is True
    assert ingest_log.status_for(10, 10) == "done"
    assert ingest_log.status_for(9, 10) == "partial"
    assert ingest_log.status_for(5, None) == "done"


def test_storage_dedupe_idempotent(tmp_path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setattr(storage.config, "CLEAN_DIR", tmp_path / "clean")
    df = pl.DataFrame([_row()]).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]
    storage.write_clean_year(df, "floorsheet", 2026, pk=["contract_id"])
    storage.write_clean_year(df, "floorsheet", 2026, pk=["contract_id"])
    out = storage.read_clean_year("floorsheet", 2026)
    assert out is not None and out.height == 1


def test_hf_synthetic_id_deterministic() -> None:
    import gzip
    import tempfile
    from pathlib import Path

    from nepse.sources import archives

    with tempfile.TemporaryDirectory() as d:
        p = Path(d) / "2024-01-02.csv.gz"
        with gzip.open(p, "wt") as fh:
            fh.write("contract_no,calculation_date,time,stock_symbol,sector,buyer,seller,quantity,rate,amount,id\n")
            fh.write("X,2024-01-02,,NABIL,Commercial Banks,58,26,10,100.00,1000.00,X\n")
            fh.write("X,2024-01-02,,NABIL,Commercial Banks,58,26,10,100.00,1000.00,X\n")
        _, day, strategy = archives.load_hf_day(p, schema.utcnow())
        assert strategy == "synthetic"
        assert day["contract_id"].to_list() == ["hf-20240102-000000", "hf-20240102-000001"]
