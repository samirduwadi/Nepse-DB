"""Tests: dealer brokers as text, symbols as traded, conversion (STEP4H)."""
from __future__ import annotations

import datetime as dt
import zipfile

import polars as pl
import pytest

from nepse import config, schema, storage, symbols
from nepse.convert import convert_brokers, convert_day
from nepse.sources import chukul
from nepse.sources import merge_raw as mr

DAY = dt.date(2022, 1, 25)
KEY = "2022-01-25"
EFF = dt.date(2023, 2, 23)


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "ML_COUNTS_PATH", tmp_path / "counts.parquet")
    monkeypatch.setattr(config, "VIKING_ZIP", tmp_path / "viking.zip")
    yield


def _hist() -> pl.DataFrame:
    now = schema.utcnow()
    return pl.DataFrame(
        {"old_symbol": ["NIB"], "new_symbol": ["NIMB"], "effective_date": [EFF],
         "event_type": ["rename"], "ratio": [None], "source": ["floorsheet"],
         "ingested_at": [now]},
    ).cast(schema.SYMBOL_HISTORY_SCHEMA)


def _day_row(sym: str, day: dt.date, src: str = "viking303") -> dict:
    return {
        "contract_id": "X1", "trade_date": day, "trade_time": None,
        "symbol": sym, "buyer_broker": "58", "seller_broker": "26", "quantity": 10,
        "rate": "100.00", "amount": "1000.00", "source": src, "ingested_at": schema.utcnow(),
    }


def _canon(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows).select(schema.FLOORSHEET_COLUMNS).cast(schema.FLOORSHEET_SCHEMA)  # type: ignore[arg-type]


def test_normalize_broker() -> None:
    df = pl.DataFrame({"b": ["58", "058", "58.0", "D01", "d01", " 26 ", "N/A", None]})
    got = df.with_columns(schema.normalize_broker(pl.col("b")).alias("b"))["b"].to_list()
    assert got == ["58", "58", "58", "D01", "D01", "26", "N/A", None]


def test_dealer_row_passes_validation() -> None:
    row = _day_row("NABIL", DAY)
    row["buyer_broker"] = "D01"
    ok, bad = schema.validate_floorsheet(_canon([row]), DAY)
    assert ok.height == 1 and bad.height == 0
    assert ok["buyer_broker"][0] == "D01"


def test_resolve_as_traded_and_idempotent() -> None:
    hist = _hist()
    df = _canon([_day_row("NIMB", DAY), _day_row("NIB", EFF), _day_row("NABIL", DAY)])
    once = symbols.resolve_as_traded(df, hist)
    assert once["symbol"].to_list() == ["NIB", "NIMB", "NABIL"]
    assert symbols.resolve_as_traded(once, hist)["symbol"].to_list() == ["NIB", "NIMB", "NABIL"]
    assert symbols.resolve_as_traded(df, symbols.empty())["symbol"].to_list() == ["NIMB", "NIB", "NABIL"]


def test_merge_symbol_rule_pre_effective() -> None:
    symbols.write(_hist())
    storage.write_clean_day(_canon([_day_row("NIB", DAY)]), "floorsheet", 2022, KEY, pk=["contract_id"])
    now = schema.utcnow()
    chukul.write_day(KEY, chukul.rows_to_frame(
        [{"transaction": "X1", "symbol": "NIMB", "buyer": "58", "seller": "26",
          "quantity": 10.0, "rate": 100.0, "amount": 1000.0}], now))
    chukul.append_manifest(KEY, 1, 1, "done", None, now)
    res = mr.merge_one(KEY, {"chukul": mr.manifest_row("chukul", KEY)}, 1, schema.utcnow())
    assert res["mism"]["symbol"] == 1  # disagreement still counted
    day = pl.read_parquet(config.CLEAN_DIR / "floorsheet" / "year=2022" / f"{KEY}.parquet")
    assert day["symbol"].to_list() == ["NIB"]  # as traded wins over priority


def test_merge_keeps_dealer_trade() -> None:
    symbols.write(_hist())
    storage.write_clean_day(schema.EMPTY_FLOORSHEET.clone(), "floorsheet", 2022, KEY, pk=["contract_id"])
    now = schema.utcnow()
    chukul.write_day(KEY, chukul.rows_to_frame(
        [{"transaction": "D1", "symbol": "NABIL", "buyer": "D01", "seller": "56",
          "quantity": 2000.0, "rate": 288.6, "amount": 577200.0}], now))
    chukul.append_manifest(KEY, 1, 1, "done", None, now)
    res = mr.merge_one(KEY, {"chukul": mr.manifest_row("chukul", KEY)}, 1, schema.utcnow())
    assert res["n_ok"] == 1 and res["n_bad"] == 0
    day = pl.read_parquet(config.CLEAN_DIR / "floorsheet" / "year=2022" / f"{KEY}.parquet")
    assert day["buyer_broker"][0] == "D01"


def _write_old_clean(rows: list[dict]) -> None:
    df = pl.DataFrame(rows)  # int brokers, old format
    storage._atomic_write(df, storage.clean_day_path("floorsheet", 2022, KEY))


def test_convert_recovers_dealer_and_idempotent() -> None:
    symbols.write(_hist())
    base = dict(_day_row("NABIL", DAY), buyer_broker=58, seller_broker=26)
    _write_old_clean([base])  # Int64 brokers, D01 row missing
    rpath = config.REJECTS_DIR / "floorsheet" / f"{KEY}.parquet"
    rpath.parent.mkdir(parents=True, exist_ok=True)
    rej = _canon([dict(_day_row("NABIL", DAY), contract_id="D1")]).with_columns(
        pl.col("buyer_broker").cast(pl.Int16), pl.col("seller_broker").cast(pl.Int16))
    rej.with_columns(pl.lit("null broker").alias("reason")).write_parquet(rpath)
    now = schema.utcnow()
    chukul.write_day(KEY, chukul.rows_to_frame(
        [{"transaction": "D1", "symbol": "NABIL", "buyer": "D01", "seller": "56",
          "quantity": 2000.0, "rate": 288.6, "amount": 577200.0}], now))
    chukul.append_manifest(KEY, 1, 1, "done", None, now)
    res = convert_day(KEY, schema.utcnow())
    assert res["converted"] and res["dealer_added"] == 1
    day = pl.read_parquet(storage.clean_day_path("floorsheet", 2022, KEY))
    assert day.schema["buyer_broker"] == pl.String
    assert set(day["contract_id"].to_list()) == {"X1", "D1"}
    assert day.filter(pl.col("contract_id") == "D1")["buyer_broker"][0] == "D01"
    again = convert_day(KEY, schema.utcnow())
    assert again == {"key": KEY, "converted": False, "reason": "already converted",
                     "dealer_added": 0, "symbols_fixed": 0}


def test_convert_brokers_table() -> None:
    p = config.CLEAN_DIR / "brokers" / "data.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"broker_id": [58], "name": ["B"], "active": [True],
                  "ingested_at": [schema.utcnow()]}).write_parquet(p)
    assert convert_brokers(schema.utcnow()) is True
    assert pl.read_parquet(p).schema["broker_id"] == pl.String
    assert convert_brokers(schema.utcnow()) is False


def _tiny_viking_zip(tmp_path, days: dict[str, list[str]]):
    zpath = tmp_path / "viking.zip"
    import csv
    import io

    with zipfile.ZipFile(zpath, "w") as zf:
        for key, syms in days.items():
            buf = io.StringIO()
            w = csv.writer(buf)
            w.writerow(["Transact. No.", "Symbol", "Buyer", "Seller", "Quantity", "Rate", "Amount"])
            for i, s in enumerate(syms):
                w.writerow([f"{key.replace('-', '')}0100000{i}", s, "58", "26", "10", "100.00", "1000.00"])
            y, m, d = key.split("-")
            zf.writestr(f"data/{y}_{m}_{d}_floorsheet.csv", buf.getvalue())
    return zpath


def test_seed_from_tiny_zip(tmp_path, monkeypatch) -> None:
    zpath = _tiny_viking_zip(tmp_path, {
        "2022-06-01": ["NIB"], "2023-02-22": ["HDL"], "2023-02-23": ["NIMB"], "2023-02-26": ["NIMB"]})
    monkeypatch.setattr(config, "VIKING_ZIP", zpath)
    seed = symbols.seed_nib_nimb()
    assert seed.height == 1
    row = seed.to_dicts()[0]
    assert (row["old_symbol"], row["new_symbol"], row["effective_date"]) == ("NIB", "NIMB", dt.date(2023, 2, 23))
    assert row["event_type"] == "rename"


def test_symbol_views_sql(tmp_path, monkeypatch) -> None:
    duckdb = pytest.importorskip("duckdb")
    (tmp_path / "data" / "clean" / "floorsheet" / "year=2023").mkdir(parents=True)
    (tmp_path / "data" / "clean" / "symbol_history").mkdir(parents=True)
    pl.DataFrame({"symbol": ["NIB", "NABIL"], "trade_date": [dt.date(2022, 6, 1)] * 2,
                  "amount": [1.0, 2.0]}).write_parquet(
        tmp_path / "data" / "clean" / "floorsheet" / "year=2023" / "d.parquet")
    _hist().select(schema.SYMBOL_HISTORY_COLUMNS).write_parquet(
        tmp_path / "data" / "clean" / "symbol_history" / "data.parquet")
    monkeypatch.chdir(tmp_path)
    con = duckdb.connect()
    sql = open("/mnt/c/Personal/Nepse/docs/symbol_views.sql").read()
    for stmt in sql.split(";"):
        lines = [ln for ln in stmt.splitlines() if not ln.strip().startswith("--")]
        if "".join(lines).strip():
            con.execute("\n".join(lines))
    got = dict(con.execute("SELECT old_symbol, current_symbol FROM rename_map").fetchall())
    assert got == {"NIB": "NIMB"}
    cur = dict(con.execute("SELECT symbol, symbol_current FROM floorsheet_current_symbols").fetchall())
    assert cur == {"NIB": "NIMB", "NABIL": "NABIL"}
