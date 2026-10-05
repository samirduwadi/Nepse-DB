"""Tests: the weekly fundamentals job and the NepseAlpha bundle (STEP6.4). No network."""
from __future__ import annotations

import argparse
import datetime as dt

import polars as pl
import pytest
from test_sync import FakeS3

from nepse import config, daily, sync, weekly
from nepse.sources import _prices_common as pc


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    d = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_DIR", d)
    monkeypatch.setattr(config, "CLEAN_DIR", d / "clean")
    monkeypatch.setattr(config, "RAW_DIR", d / "raw")
    monkeypatch.delenv("NTFY_TOPIC", raising=False)
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    yield


def _args(**kw) -> argparse.Namespace:
    base = {"no_publish": False, "no_restore": False, "ml_symbols": None}
    return argparse.Namespace(**{**base, **kw})


def _stub(monkeypatch, *, fail_at: str | None = None, jumps: bool = False,
          ml_error: str | None = None) -> list[str]:
    """Replace every step with a recorder; ``fail_at`` raises in that step."""
    calls: list[str] = []

    def step(name, then=None):  # noqa: ANN001, ANN202
        def fn(*a, **k):  # noqa: ANN002, ANN003, ANN202
            calls.append(name)
            if fail_at == name:
                raise RuntimeError(f"{name} boom")
            return then
        return fn

    monkeypatch.setattr(weekly, "restore", step("restore"))
    monkeypatch.setattr(weekly, "table_counts", lambda: {t: 1 for t in weekly.PUBLISH_TABLES})
    monkeypatch.setattr(weekly, "build_clean", step("clean"))
    monkeypatch.setattr(weekly, "refresh_sectors", step("sectors"))
    monkeypatch.setattr(weekly, "refresh_sharesansar", step("sharesansar"))
    monkeypatch.setattr(weekly, "publish", lambda tables: calls.append("publish:" + ",".join(tables)))

    def raw(today, ml_symbols, rep):  # noqa: ANN001, ANN202
        calls.append("raw")
        rep.error = ml_error

    def adjust(rep, days):  # noqa: ANN001, ANN202
        calls.append("adjust")
        return not jumps

    monkeypatch.setattr(weekly, "refresh_raw", raw)
    monkeypatch.setattr(daily, "run_adjust", adjust)
    return calls


def test_weekly_order_and_publish(monkeypatch, tmp_path) -> None:
    calls = _stub(monkeypatch)
    out = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(out))
    sent: list[tuple] = []
    monkeypatch.setattr(daily, "notify", lambda *a: sent.append(a))
    assert weekly.run(_args()) == 0
    assert calls == ["restore", "raw", "sectors", "sharesansar", "clean", "adjust",
                     "publish:" + ",".join(weekly.PUBLISH_TABLES)]
    assert "companies: 1 -> 1" in out.read_text()
    assert sent[0][0] == "NEPSE weekly OK" and sent[0][2] is False


def test_weekly_no_publish_and_no_restore(monkeypatch) -> None:
    calls = _stub(monkeypatch)
    assert weekly.run(_args(no_publish=True, no_restore=True)) == 0
    assert calls == ["raw", "sectors", "sharesansar", "clean", "adjust"]


def test_ml_symbols_never_publish(monkeypatch) -> None:
    calls = _stub(monkeypatch)
    assert weekly.run(_args(ml_symbols=["NABIL"])) == 0
    assert not any(c.startswith("publish") for c in calls)


def test_verify_jumps_exit_1_and_no_publish(monkeypatch) -> None:
    calls = _stub(monkeypatch, jumps=True)
    sent: list[tuple] = []
    monkeypatch.setattr(daily, "notify", lambda *a: sent.append(a))
    assert weekly.run(_args()) == 1
    assert not any(c.startswith("publish") for c in calls)
    assert sent[0][0] == "NEPSE weekly FAILED" and sent[0][2] is True


def test_raw_error_stops_before_clean_exit_2(monkeypatch) -> None:
    calls = _stub(monkeypatch, ml_error="merolagani_company: 3 symbol(s) failed or partial")
    assert weekly.run(_args()) == 2
    assert calls == ["restore", "raw"]


def test_exception_is_exit_2(monkeypatch) -> None:
    calls = _stub(monkeypatch, fail_at="clean")
    sent: list[tuple] = []
    monkeypatch.setattr(daily, "notify", lambda *a: sent.append(a))
    assert weekly.run(_args()) == 2
    assert "publish" not in "".join(calls)
    assert sent[0][0] == "NEPSE weekly FAILED" and "clean boom" in sent[0][1]


def test_ntfy_posts_with_topic(monkeypatch) -> None:
    _stub(monkeypatch)
    posts: list[tuple] = []
    monkeypatch.setenv("NTFY_TOPIC", "t")
    monkeypatch.setattr(daily.notify, "__defaults__", (None, lambda url, content=None, headers=None,
                        timeout=None: posts.append((url, headers))))  # (topic, post)
    assert weekly.run(_args()) == 0
    assert posts[0] == ("https://ntfy.sh/t", {"Title": "NEPSE weekly OK"})


def test_refresh_raw_order_and_ml_failures(monkeypatch) -> None:
    from nepse.sources import merolagani_company as mlc
    from nepse.sources import yonepse

    seen: dict = {}
    monkeypatch.setattr(yonepse, "run", lambda: {"stats": {"failed": 0}, "date": "2026-10-10"})
    monkeypatch.setattr(yonepse, "symbol_universe", lambda fd: ["AAA", "BBB"])

    def run_all(symbols, workers, rate, refresh_before=None):  # noqa: ANN001, ANN202
        seen.update(symbols=symbols, workers=workers, rate=rate, since=refresh_before)
        return {"stats": {"done": 1, "failed": 1}, "exit_code": 0}

    monkeypatch.setattr(mlc, "run_all", run_all)
    rep = weekly.Report()
    weekly.refresh_raw(dt.date(2026, 10, 10), None, rep)
    assert seen == {"symbols": ["AAA", "BBB"], "workers": 4, "rate": 4.0,
                    "since": dt.date(2026, 10, 4)}
    assert "1 symbol(s) failed" in rep.error
    rep = weekly.Report()
    weekly.refresh_raw(dt.date(2026, 10, 10), ["NABIL"], rep)
    assert seen["symbols"] == ["NABIL"]


def test_refresh_raw_yonepse_failure_skips_merolagani(monkeypatch) -> None:
    from nepse.sources import merolagani_company as mlc
    from nepse.sources import yonepse

    monkeypatch.setattr(yonepse, "run", lambda: {"stats": {"failed": 2}, "date": "x"})
    monkeypatch.setattr(mlc, "run_all", lambda *a, **k: pytest.fail("must not run"))
    rep = weekly.Report()
    weekly.refresh_raw(dt.date(2026, 10, 10), None, rep)
    assert "yonepse" in rep.error


def test_table_counts(tmp_path) -> None:
    clean = config.CLEAN_DIR
    (clean / "companies").mkdir(parents=True)
    pl.DataFrame({"a": [1, 2, 3]}).write_parquet(clean / "companies" / "data.parquet")
    for y in (2025, 2026):
        p = clean / "ohlcv_adjusted" / f"year={y}"
        p.mkdir(parents=True)
        pl.DataFrame({"a": [1, 2]}).write_parquet(p / "data.parquet")
    counts = weekly.table_counts()
    assert counts["companies"] == 3 and counts["ohlcv_adjusted"] == 4 and counts["dividends"] == 0


def test_floorsheet_symbols_from_ohlcv_floorsheet_without_day_files() -> None:
    p = config.CLEAN_DIR / "ohlcv_floorsheet" / "year=2026"
    p.mkdir(parents=True)
    pl.DataFrame({"symbol": ["B", "A", "B"]}).write_parquet(p / "data.parquet")
    assert pc.floorsheet_symbols() == {"A", "B"}


def test_nepsealpha_bundle_roundtrip_and_skip(tmp_path) -> None:
    data = config.DATA_DIR
    na = data / "raw" / "nepsealpha"
    (na / "company").mkdir(parents=True)
    (na / "company" / "NABIL.json").write_text('{"a": 1}')
    (na / "prices_manifest.parquet").write_bytes(b"m")
    (na / "company" / "X.json.tmp").write_text("partial")
    s3 = FakeS3()
    assert sync.nepsealpha_push(s3, "b") is True
    assert sync.NEPSEALPHA_KEY in s3.objects
    puts = s3.puts
    assert sync.nepsealpha_push(s3, "b") is False  # equal MD5: nothing uploaded
    assert s3.puts == puts
    (na / "company" / "NABIL.json").write_text('{"a": 2}')
    assert sync.nepsealpha_push(s3, "b") is True
    # the version-checked state bundles never include it
    assert not any("nepsealpha" in r for r in sync.covered_files(data)["raw"])
    # restore into an empty root
    other = tmp_path / "other"
    assert sync.nepsealpha_restore(s3, "b", data=other) == 2
    assert (other / "raw/nepsealpha/company/NABIL.json").read_text() == '{"a": 2}'
    assert (other / "raw/nepsealpha/prices_manifest.parquet").read_bytes() == b"m"
    assert not (other / "raw/nepsealpha/company/X.json.tmp").exists()


def test_nepsealpha_restore_absent_object(tmp_path) -> None:
    assert sync.nepsealpha_restore(FakeS3(), "b", data=tmp_path / "d") is None


def test_trading_dates_without_a_floorsheet_dir() -> None:
    from nepse.sources import adjust

    p = config.CLEAN_DIR / "ohlcv_floorsheet" / "year=2026"
    p.mkdir(parents=True)
    pl.DataFrame({"trade_date": [dt.date(2026, 1, 5), dt.date(2026, 1, 6)]}).write_parquet(p / "data.parquet")
    assert not (config.CLEAN_DIR / "floorsheet").exists()
    assert adjust.trading_dates() == [dt.date(2026, 1, 5), dt.date(2026, 1, 6)]


def test_refresh_sectors_success_appends_line(monkeypatch) -> None:
    from nepse.sources import sectors as secs

    monkeypatch.setattr(secs, "run", lambda: {"rows": 16})
    rep = weekly.Report()
    weekly.refresh_sectors(rep)
    assert rep.error is None and rep.lines == ["sectors: refreshed"]


def test_refresh_sectors_failure_nonfatal(monkeypatch) -> None:
    from nepse.sources import sectors as secs

    def boom():  # noqa: ANN202
        raise RuntimeError("net down")

    monkeypatch.setattr(secs, "run", boom)
    rep = weekly.Report()
    weekly.refresh_sectors(rep)
    assert rep.error is None
    assert any("kept old" in line for line in rep.lines)
