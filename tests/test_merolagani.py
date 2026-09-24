"""Tests: Merolagani pager loop and viking+ML union merge (STEP4C)."""
from __future__ import annotations

import datetime as dt

import httpx
import polars as pl
import pytest

from nepse import config, ingest_log, schema
from nepse.cli import merolagani_failed_keys, merolagani_pending, merolagani_refetch_scope
from nepse.sources import merolagani_counts as counts
from nepse.sources import merolagani_floorsheet as mlf


def _page(rows: list[tuple], total: int, n: int) -> str:
    trs = "".join(
        "<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows
    )
    return (
        '<form><input type="hidden" name="__VIEWSTATE" value="v">'
        f'<table class="table"><tbody>{trs}</tbody></table>'
        f"<span>Showing 1-{len(rows)} of {n} records</span>"
        f"<span>Total pages: {total}</span></form>"
    )


def _row(txn: str, sym: str = "NABIL") -> tuple:
    return ("1", txn, sym, "58", "26", "10", "100.00", "1000.00")


def _client() -> httpx.Client:
    p1 = _page([_row("202101010000001")], total=2, n=2)  # short page must not stop it
    p2 = _page([_row("202101010000002", "NIFRA")], total=2, n=2)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, text='<form><input type="hidden" name="__VIEWSTATE" value="v"></form>')
        body = request.read().decode()
        if "hdnCurrentPage" in body:
            return httpx.Response(200, text=p2)
        return httpx.Response(200, text=p1)

    return httpx.Client(transport=httpx.MockTransport(handler))


def test_pager_collects_all_pages() -> None:
    n, pages = mlf.fetch_day_pages(dt.date(2021, 1, 1), _client())
    assert n == 2
    assert [p for p, _ in pages] == [1, 2]
    assert [r[1] for _, r in pages] == ["202101010000001", "202101010000002"]


def _canon(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]


def _crow(cid: str, sym: str = "NABIL", rate: str = "100.00", src: str = "viking303") -> dict:
    return {
        "contract_id": cid, "trade_date": dt.date(2021, 1, 1), "trade_time": dt.time(10, 0),
        "symbol": sym, "buyer_broker": 58, "seller_broker": 26, "quantity": 10,
        "rate": rate, "amount": "1000.00", "source": src, "ingested_at": schema.utcnow(),
    }


def test_merge_union_and_mismatch() -> None:
    vok = _canon([_crow("A"), _crow("B", rate="100.00")])
    ml = _canon([_crow("A", src="merolagani"), _crow("B", rate="101.00", src="merolagani"),
                 _crow("C", src="merolagani")])
    # Production ML input is Float64 quantity (pre-validation); concat must hold.
    ml = ml.with_columns(pl.col("quantity").cast(pl.Float64))
    merged, mism = mlf.merge_days(vok, ml, schema.utcnow())
    assert mism == 1
    assert sorted(merged.get_column("contract_id").to_list()) == ["A", "B", "C"]
    from decimal import Decimal

    assert merged.filter(pl.col("contract_id") == "B").get_column("rate")[0] == Decimal("100.00")
    assert set(merged.get_column("source").to_list()) == {"merolagani+viking303"}


def test_merge_empty_viking() -> None:
    vok = schema.EMPTY_FLOORSHEET.clone()
    ml = _canon([_crow("A", src="merolagani")])
    merged, mism = mlf.merge_days(vok, ml, schema.utcnow())
    assert mism == 0 and merged.height == 1


def test_merge_int_brokers_meet_text() -> None:
    """Old Int16 viking clean + new text ML canonical: no dtype crash."""
    vok = _canon([_crow("A")]).with_columns(
        pl.col("buyer_broker").cast(pl.Int16), pl.col("seller_broker").cast(pl.Int16))
    ml = _canon([_crow("A", src="merolagani"), _crow("B", src="merolagani")])
    merged, mism = mlf.merge_days(vok, ml, schema.utcnow())
    assert mism == 0 and sorted(merged["contract_id"].to_list()) == ["A", "B"]


@pytest.fixture
def _ml_isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    return tmp_path


def test_failed_days_are_retried(_ml_isolate) -> None:
    day = dt.date(2021, 4, 25)
    key = "2021-04-25"
    counts.append_many([(day, 100, None)])
    t0 = schema.utcnow()
    ingest_log.append("viking303", "floorsheet", key, "partial",
                      rows_fetched=90, rows_expected=100, fetched_at=t0)
    scope = merolagani_refetch_scope(2.0, [])
    assert scope == [(key, 100)]
    # A failed attempt does not block the retry.
    ingest_log.append("merolagani", "floorsheet", key, "failed",
                      rows_fetched=0, rows_expected=100, error="boom", fetched_at=schema.utcnow())
    assert merolagani_failed_keys() == {key}
    assert merolagani_pending(scope, reload=False) == [(key, 100)]
    # A later non-failed entry closes it again.
    ingest_log.append("merolagani", "floorsheet", key, "partial",
                      rows_fetched=95, rows_expected=100, fetched_at=schema.utcnow())
    assert merolagani_failed_keys() == set()
    assert merolagani_pending(scope, reload=False) == []
