"""Tests: indices_daily parsers, merge precedence, validation, build/upsert, the
corrected daily totals (STEP7C fix) and the daily top-up. No network: the
fixtures in tests/fixtures are used and every fetch is faked.
"""
from __future__ import annotations

import datetime as dt
import json
import pathlib
from decimal import Decimal

import polars as pl
import pytest

from nepse import config, storage
from nepse.sources import indices as ix

D = dt.date
FIX = pathlib.Path("tests/fixtures")
NOW = dt.datetime(2026, 10, 5, 17, 0, tzinfo=dt.UTC)


@pytest.fixture()
def data_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "REJECTS_DIR", tmp_path / "rejects")
    return tmp_path


def _sample(name: str) -> dict:
    return json.loads((FIX / name).read_text())


def _empty_nt() -> pl.DataFrame:
    return pl.DataFrame(schema={**ix.NT_RAW_SCHEMA, "index_name": pl.String})


def _empty_sh() -> pl.DataFrame:
    return pl.DataFrame(schema={**ix.SH_RAW_SCHEMA, "index_name": pl.String})


class FakeClient:
    """Stands in for the httpx clients (topup only closes them)."""

    closed = False

    def close(self) -> None:
        self.closed = True


def _nt_frame(index_name: str = "NEPSE", days: int = 3) -> pl.DataFrame:
    """A nepsetrading-shaped raw frame with strictly rising closes."""
    return pl.DataFrame(
        {
            "index_name": [index_name] * days,
            "trade_date": [D(2026, 10, 1) + dt.timedelta(days=i) for i in range(days)],
            "open": [100.0 + i for i in range(days)],
            "high": [110.0 + i for i in range(days)],
            "low": [90.0 + i for i in range(days)],
            "close": [105.0 + i for i in range(days)],
            "prev_close": [104.0 + i for i in range(days)],
            "nt_turnover": [1.0e9] * days,
        },
        schema={**{k: v for k, v in ix.NT_RAW_SCHEMA.items() if k != "fetched_at"},
                "index_name": pl.String},
    )


def _sh_frame(index_name: str = "NEPSE", days: int = 3) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "index_name": [index_name] * days,
            "trade_date": [D(2026, 10, 1) + dt.timedelta(days=i) for i in range(days)],
            "open": [200.0] * days,
            "high": [210.0] * days,
            "low": [190.0] * days,
            "close": [205.0] * days,
            "turnover": [2.0e9] * days,
            "volume": [1234] * days,
            "transactions": [56] * days,
            "change": [-1.0] * days,
        },
        schema={**{k: v for k, v in ix.SH_RAW_SCHEMA.items() if k != "fetched_at"},
                "index_name": pl.String},
    )


# ------------------------------------------------------------------ the list

def test_index_list_is_consistent():
    assert len(ix.INDICES) == 17
    names = list(ix.INDEX_NAMES)
    assert names[:4] == ["NEPSE", "SENSITIVE", "FLOAT", "SENFLOAT"]
    assert len(set(names)) == 17
    assert sorted(i.sharehub_id for i in ix.INDICES) == list(range(1, 18))
    assert len(ix.NEPALSTOCK_IDS) == 4  # nepalstock only has the 4 main indices
    assert not any(i.is_sub_index for i in ix.INDICES[:4])
    assert ix.index_by_name("BANKING").index_id == 51


# ------------------------------------------------------------------ parsers

def test_parse_nepsetrading():
    df = ix.parse_nepsetrading(_sample("indices_nepsetrading_nepse.json"))
    assert df.height == 5
    assert df.schema["trade_date"] == pl.Date
    assert df["trade_date"].is_sorted()
    assert df["trade_date"][0] == D(2026, 9, 29)
    assert df["close"][-1] == 2566.76
    assert df["prev_close"][-1] == 2587.25
    # nepsetrading's v is kept raw only (it is not the official turnover).
    assert "nt_turnover" in df.columns and "turnover" not in df.columns


def test_parse_nepsetrading_rejects_bad_payloads():
    with pytest.raises(ValueError):
        ix.parse_nepsetrading({"s": "error", "t": [], "o": [], "h": [], "l": [],
                               "c": [], "v": [], "pc": []})
    payload = _sample("indices_nepsetrading_nepse.json")
    payload["c"] = payload["c"][:-1]
    with pytest.raises(ValueError):
        ix.parse_nepsetrading(payload)


def test_parse_sharehub_page():
    rows, total, pages = ix.parse_sharehub_page(_sample("indices_sharehub_datewise.json"))
    assert (rows.height, total, pages) == (5, 2288, 458)
    assert rows["trade_date"][0] == D(2026, 10, 5)
    assert rows["turnover"][0] == 3279509836.32
    empty = {"data": {"content": [], "totalItems": 0, "totalPages": 0}}
    assert ix.parse_sharehub_page(empty)[0].is_empty()


def test_parse_sharehub_analysis_uses_the_requested_date_and_drops_unknown():
    payload = _sample("indices_sharehub_analysis.json")
    payload["data"]["content"].append({"symbol": "NOPE", "close": 1.0})
    df, dropped = ix.parse_sharehub_analysis(payload, "2026-10-05")
    assert df.height == 17 and dropped == 1
    assert set(df["index_name"]) == set(ix.INDEX_NAMES)
    assert set(df["trade_date"]) == {D(2026, 10, 5)}  # the rows carry no date
    nepse = df.filter(pl.col("index_name") == "NEPSE").row(0, named=True)
    assert nepse["close"] == 2566.76 and nepse["volume"] == 9003388


def test_parse_nepalstock_index_uses_current_value_as_the_close():
    df = ix.parse_nepalstock_index(_sample("indices_nepalstock_nepse_index.json"))
    assert set(df["index_name"]) == {"NEPSE", "SENSITIVE", "FLOAT", "SENFLOAT"}
    nepse = df.filter(pl.col("index_name") == "NEPSE").row(0, named=True)
    assert nepse["close"] == 2566.76  # currentValue, not the stale "close" field
    assert nepse["previous_close"] == 2587.25


# -------------------------------------------------------------------- merge

def test_merge_precedence_and_source_string():
    nt, sh = _nt_frame(), _sh_frame()
    out = ix.merge_sources(nt, sh, ingested_at=NOW)
    row = out.row(0, named=True)
    assert row["close"] == 105.0  # nepsetrading OHLC wins over sharehub's
    assert row["prev_close"] == 104.0
    assert row["turnover"] == 2.0e9  # sharehub only
    assert row["volume"] == 1234 and row["transactions"] == 56
    assert row["source"] == ("ohlc=nepsetrading,turnover=sharehub,"
                              "prev_close=nepsetrading")
    assert row["ingested_at"] == NOW and row["index_id"] == 58
    assert row["is_sub_index"] is False


def test_merge_falls_back_to_sharehub_ohlc_and_keeps_nepsetrading_prev_close():
    sh = _sh_frame()
    stored = _nt_frame().with_columns(
        pl.lit(None, dtype=pl.Float64).alias("open"), pl.lit(None, dtype=pl.Float64).alias("high"),
        pl.lit(None, dtype=pl.Float64).alias("low"), pl.lit(None, dtype=pl.Float64).alias("close"),
        pl.lit(999.0).alias("prev_close"))
    row = ix.merge_sources(stored, sh, ingested_at=NOW).row(0, named=True)
    assert row["close"] == 205.0 and row["source"].startswith("ohlc=sharehub")
    assert row["prev_close"] == 999.0 and "prev_close=nepsetrading" in row["source"]


def test_merge_does_not_cross_join_two_indices():
    nt = pl.concat([_nt_frame("NEPSE", 2), _nt_frame("BANKING", 2)])
    sh = pl.concat([_sh_frame("NEPSE", 2), _sh_frame("BANKING", 2)])
    out = ix.merge_sources(nt, sh, ingested_at=NOW)
    assert out.height == 4  # 2 indices x 2 days, not 8
    assert out["index_name"].n_unique() == 2


def test_merge_keeps_days_only_one_source_has():
    out = ix.merge_sources(_nt_frame(days=3), _sh_frame(days=1), ingested_at=NOW)
    assert out.height == 3
    only_nt = out.sort("trade_date").row(2, named=True)
    assert only_nt["turnover"] is None
    assert only_nt["source"] == "ohlc=nepsetrading,prev_close=nepsetrading"


# ---------------------------------------------------------------- validation

def test_validate_reasons():
    good = ix.merge_sources(_nt_frame(), _sh_frame(), ingested_at=NOW)
    ok, bad = ix.validate(good)
    assert ok.height == 3 and bad.is_empty()

    zero_close = good.with_columns(pl.when(pl.col("close") > 0).then(0.0)
                                   .otherwise(pl.col("close")).alias("close"))
    assert set(ix.validate(zero_close)[1]["reason"]) == {"bad close"}
    high = good.with_columns(pl.col("low").alias("high"))
    assert set(ix.validate(high)[1]["reason"]) == {"high below open/close"}
    low = good.with_columns(pl.col("high").alias("low"))
    assert set(ix.validate(low)[1]["reason"]) == {"low above open/close"}
    unknown = good.with_columns(pl.lit("DOPE").alias("index_name"))
    assert set(ix.validate(unknown)[1]["reason"]) == {"unknown index_name"}
    assert ix.validate(pl.DataFrame(schema=ix.CLEAN_SCHEMA))[1].is_empty()


# -------------------------------------------------------------- build/store

def test_build_from_raw_writes_year_files_and_rejects(data_dir):
    for name in ("NEPSE", "BANKING"):
        storage._atomic_write(_nt_frame(name).drop("index_name"),
                              ix.raw_path(ix.NT_SOURCE, name))
    storage._atomic_write(_sh_frame("NEPSE").drop("index_name"),
                          ix.raw_path(ix.SH_SOURCE, "NEPSE"))
    out = ix.build()
    assert out["rows"] == 6 and out["rejected"] == 0
    assert out["written"] == {2026: 6}
    assert out["per_index"] == {"BANKING": 3, "NEPSE": 3}
    stored = ix.read_clean()
    assert stored.height == 6
    assert stored.schema == ix.CLEAN_SCHEMA
    assert stored["index_name"].is_in(list(ix.INDEX_NAMES)).all()


def test_upsert_replaces_only_the_given_keys(data_dir):
    ix.upsert(ix.merge_sources(_nt_frame(), _sh_frame(), ingested_at=NOW))
    newer = _sh_frame().with_columns(pl.lit(999.0).alias("close"))
    ix.upsert(ix.merge_sources(_empty_nt(), newer))
    out = ix.read_clean()
    assert out.height == 3  # replaced, not appended
    assert set(out["close"]) == {999.0}


def test_build_writes_rejects_with_a_reason(data_dir):
    assert ix.build()["rows"] == 0  # no raw at all: nothing to do
    broken = _sh_frame().with_columns(pl.lit(0.0).alias("close"))
    ok, bad = ix.validate(ix.merge_sources(_empty_nt(), broken, ingested_at=NOW))
    assert bad.height == 3
    for year, part in ix.by_year(bad):
        storage.write_rejects(part, ix.TABLE, str(year))
    rejects = pl.read_parquet(data_dir / "rejects" / ix.TABLE / "2026.parquet")
    assert rejects.height == 3 and set(rejects["reason"]) == {"bad close"}


# --------------------------------------------------------------- daily path

def test_topup_stores_all_indices_for_one_day(data_dir, monkeypatch):
    payload = _sample("indices_sharehub_analysis.json")
    calls: list[str] = []

    def fake_analysis(day: str, client=None):  # noqa: ANN001
        calls.append(day)
        return ix.parse_sharehub_analysis(payload, day)

    monkeypatch.setattr(ix, "fetch_analysis", fake_analysis)
    monkeypatch.setattr(ix, "_sh_client", FakeClient)
    out = ix.topup(["2026-10-05"])
    assert out == {"days": 1, "failed": 0, "fallback": 0, "rows": 17, "errors": [],
                   "rejected": 0, "written": {2026: 17}, "own_totals_rows": 0}
    assert calls == ["2026-10-05"]
    stored = ix.read_clean()
    assert stored.height == 17
    row = stored.filter(pl.col("index_name") == "NEPSE").row(0, named=True)
    assert row["close"] == 2566.76 and row["turnover"] == 3279509836.32
    assert row["source"] == "ohlc=sharehub,turnover=sharehub"


def test_topup_falls_back_to_nepsetrading(data_dir, monkeypatch):
    def boom(day: str, client=None):  # noqa: ANN001
        raise RuntimeError("502")

    fallback = _nt_frame()
    monkeypatch.setattr(ix, "fetch_analysis", boom)
    monkeypatch.setattr(ix, "_sh_client", FakeClient)
    monkeypatch.setattr(ix, "_nepsetrading_day", lambda day: fallback)
    out = ix.topup(["2026-10-05"])
    assert out["fallback"] == 1 and out["failed"] == 0 and out["rows"] == 3
    assert any("sharehub" in e for e in out["errors"])
    row = ix.read_clean().filter(pl.col("index_name") == "NEPSE").row(0, named=True)
    assert row["close"] == 105.0 and row["turnover"] is None
    assert row["source"] == "ohlc=nepsetrading,prev_close=nepsetrading"


def test_topup_keeps_the_stored_prev_close(data_dir, monkeypatch):
    nt = _nt_frame().with_columns(pl.lit(D(2026, 10, 3)).alias("trade_date"))
    storage._atomic_write(nt.drop("index_name"), ix.raw_path(ix.NT_SOURCE, "NEPSE"))
    analysis = _sh_frame(days=1).with_columns(pl.lit(D(2026, 10, 3)).alias("trade_date"))
    monkeypatch.setattr(ix, "fetch_analysis", lambda day, client=None: (analysis, 0))
    monkeypatch.setattr(ix, "_sh_client", FakeClient)
    ix.topup(["2026-10-03"])
    row = ix.read_clean().filter(pl.col("index_name") == "NEPSE").row(0, named=True)
    assert row["close"] == 205.0  # sharehub's fresh OHLC wins
    assert row["prev_close"] == 106.0  # nepsetrading's stored prev_close is kept
    assert row["source"] == "ohlc=sharehub,turnover=sharehub,prev_close=nepsetrading"


def test_topup_reports_a_failure_without_raising(data_dir, monkeypatch):
    def boom(day: str, client=None):  # noqa: ANN001
        raise RuntimeError("502")

    monkeypatch.setattr(ix, "fetch_analysis", boom)
    monkeypatch.setattr(ix, "_sh_client", FakeClient)
    monkeypatch.setattr(ix, "_nepsetrading_day", lambda day: None)
    out = ix.topup(["2026-10-05"])
    assert out["days"] == 0 and out["failed"] == 1
    assert len(out["errors"]) == 2 and ix.read_clean().is_empty()

# ------------------------------------------------------------ daily.py hook

def test_daily_update_indices_is_a_warning_only(data_dir, monkeypatch):
    from nepse import daily

    rep = daily.Report()
    monkeypatch.setattr(ix, "topup", lambda days: (_ for _ in ()).throw(RuntimeError("502")))
    daily.update_indices([D(2026, 10, 5)], rep)  # must not raise
    assert rep.code == daily.EXIT_OK and len(rep.warnings) == 1
    assert "502" in rep.warnings[0]

    seen: list[list[str]] = []

    def ok(days: list[str]) -> dict:
        seen.append(days)
        return {"days": len(days), "failed": 0, "fallback": 0, "rows": 17,
                "errors": ["2026-10-05: dropped 1 unknown symbol(s)"],
                "rejected": 0, "written": {2026: 17}}

    monkeypatch.setattr(ix, "topup", ok)
    daily.update_indices([D(2026, 10, 5)], rep)
    assert seen == [["2026-10-05"]]
    assert rep.code == daily.EXIT_OK and "dropped 1 unknown" in rep.warnings[-1]


def test_indices_daily_is_published_by_daily():
    from nepse import daily

    assert "indices_daily" in daily.PUBLISH_TABLES


# ------------------------------------------------- corrected daily totals

def _fs_day(root, day: str, rows: list[tuple[str, int, str]]) -> None:
    """One clean floorsheet day file: (symbol, quantity, amount)."""
    path = storage.clean_day_path(ix.FLOORSHEET_TABLE, int(day[:4]), day)
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"trade_date": [day] * len(rows), "symbol": [r[0] for r in rows],
                  "quantity": [r[1] for r in rows],
                  "amount": [Decimal(r[2]) for r in rows]},
                 schema={"trade_date": pl.String, "symbol": pl.String,
                         "quantity": pl.Int64, "amount": pl.Decimal(18, 2)}).write_parquet(path)


def _store_lookups(data_dir, symbols: list[tuple[str, int | None, str]]) -> None:
    """companies (symbol, sector_id, security_class) and sectors."""
    comp = pl.DataFrame({"symbol": [s[0] for s in symbols],
                         "sector_id": [s[1] for s in symbols],
                         "security_class": [s[2] for s in symbols]})
    storage._atomic_write(comp, config.CLEAN_DIR / "companies" / "data.parquet")
    sec = pl.DataFrame({"sector_id": [37, 41], "sub_index_name": ["BANKING", "HYDROPOWER"]})
    storage._atomic_write(sec, config.CLEAN_DIR / "sectors" / "data.parquet")


def _store_totals(source: str, rows: list[tuple[str, int, int, str]]) -> None:
    from nepse.sources import daily_totals as dtot

    dtot.flush_batch(source, [(dt.date.fromisoformat(d), t, q, Decimal(a))
                              for d, t, q, a in rows])


def test_reported_totals_needs_two_agreeing_sources(data_dir):
    _store_totals("sharehub", [("2026-10-05", 1, 10, "1000.00")])
    # One reported source and no floorsheet day to witness it: not enough.
    assert ix.reported_totals(["2026-10-05"]).is_empty()
    # Our own floorsheet day agreeing is what makes a single source usable.
    _fs_day(data_dir, "2026-10-05", [("NABIL", 10, "1000.00")])
    got = ix.reported_totals(["2026-10-05"])
    assert got.height == 1
    row = got.row(0, named=True)
    assert set(row["agreed_by"].split(",")) == {"sharehub", ix.WITNESS}
    assert row["agreed_source"] == "sharehub"
    # A floorsheet day that disagrees is not a witness.
    _fs_day(data_dir, "2026-10-05", [("NABIL", 10, "999.00")])
    assert ix.reported_totals(["2026-10-05"]).is_empty()
    # A second reported source agreeing restores it, nepalstock > sharehub wins.
    _fs_day(data_dir, "2026-10-05", [("NABIL", 10, "1000.00")])
    _store_totals("nepsetrading", [("2026-10-05", 1, 10, "1000.00")])
    got = ix.reported_totals(["2026-10-05"])
    assert got.height == 1
    row = got.row(0, named=True)
    # The value comes from the reported total, nepalstock > sharehub > nepsetrading.
    assert (row["turnover"], row["volume"], row["transactions"]) == (1000.0, 10, 1)
    assert row["agreed_source"] == "sharehub"  # present, outranks nepsetrading
    assert row["_turn"] == ix.TOTALS_LABEL
    assert set(row["agreed_by"].split(",")) == {"sharehub", "nepsetrading", ix.WITNESS}


def test_reported_totals_prefers_nepalstock_and_tolerances_a_paisa(data_dir):
    _fs_day(data_dir, "2026-10-05", [("NABIL", 10, "1000.00")])
    _store_totals("sharehub", [("2026-10-05", 1, 10, "1000.00")])
    _store_totals("nepalstock", [("2026-10-05", 1, 10, "1000.01")])
    got = ix.reported_totals(["2026-10-05"])
    assert got.height == 1
    row = got.row(0, named=True)
    assert row["agreed_source"] == "nepalstock"
    assert row["turnover"] == 1000.01  # nepalstock's own figure wins


def test_sector_totals_count_equity_only(data_dir):
    _store_lookups(data_dir, [("NABIL", 37, "equity"), ("NABILPO", 37, "promoter_share"),
                              ("HIDW", 41, "equity"), ("X", None, "equity")])
    _fs_day(data_dir, "2026-10-05", [("NABIL", 10, "1000.00"), ("NABILPO", 5, "500.00"),
                                     ("HIDW", 4, "400.00"), ("X", 1, "100.00")])
    market, sub = ix.floorsheet_aggregates(["2026-10-05"])
    m = market.row(0, named=True)
    assert (m["trades"], m["quantity"], m["amount"]) == (4, 20, 2000.00)  # every symbol
    got = {r["index_name"]: r for r in sub.to_dicts()}
    assert set(got) == {"BANKING", "HYDROPOWER"}
    assert (got["BANKING"]["turnover"], got["BANKING"]["volume"],
            got["BANKING"]["transactions"]) == (1000.0, 10, 1)  # promoter share excluded
    assert got["HYDROPOWER"]["turnover"] == 400.0


def test_sub_index_override_only_on_verified_days(data_dir):
    _store_lookups(data_dir, [("NABIL", 37, "equity")])
    # Two days: our floorsheet agrees with the reported totals on one of them.
    _fs_day(data_dir, "2026-10-05", [("NABIL", 10, "1000.00")])
    _fs_day(data_dir, "2026-10-02", [("NABIL", 10, "900.00")])
    _store_totals("sharehub", [("2026-10-05", 1, 10, "1000.00"), ("2026-10-02", 1, 10, "1.00")])
    got = ix.turnover_overrides(["2026-10-05", "2026-10-02"])
    days = {str(r["trade_date"]): r["index_name"] for r in
            got.filter(pl.col("index_name") == "BANKING").to_dicts()}
    assert days == {"2026-10-05": "BANKING"}  # 2026-10-02: our floorsheet is incomplete


def test_merge_overrides_sharehub_turnover(data_dir):
    nt, sh = _nt_frame(), _sh_frame()
    ov = pl.DataFrame({"index_name": ["NEPSE"], "trade_date": [D(2026, 10, 1)],
                       "turnover": [9.0e9], "volume": [4242], "transactions": [77],
                       "_turn": [ix.TOTALS_LABEL]}, schema=ix.OVERRIDE_SCHEMA)
    out = ix.merge_sources(nt, sh, ingested_at=NOW, overrides=ov)
    row = out.filter(pl.col("trade_date") == D(2026, 10, 1)).row(0, named=True)
    assert (row["turnover"], row["volume"], row["transactions"]) == (9.0e9, 4242, 77)
    assert f"turnover={ix.TOTALS_LABEL}" in row["source"]
    # A day without an override keeps sharehub's value.
    other = out.filter(pl.col("trade_date") != D(2026, 10, 1)).row(0, named=True)
    assert other["turnover"] == 2.0e9 and f"turnover={ix.SH_SOURCE}" in other["source"]


def test_merge_ohlc_override_own_floorsheet_label():
    ov = pl.DataFrame({"index_name": ["BANKING"], "trade_date": [D(2026, 10, 1)],
                       "turnover": [5.0e8], "volume": [10], "transactions": [5],
                       "_turn": [ix.OWN_LABEL]}, schema=ix.OVERRIDE_SCHEMA)
    out = ix.merge_sources(_nt_frame("BANKING"), _sh_frame("BANKING"), ingested_at=NOW,
                           overrides=ov)
    assert f"turnover={ix.OWN_LABEL}" in out["source"][0]
