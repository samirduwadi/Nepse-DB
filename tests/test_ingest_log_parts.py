"""Tests: ingest_log part-file appends (STEP4D).

Concurrent writers each write their own part file (no read-modify-write),
so no rows are lost. Every append is a synchronous atomic write: a SIGKILLed
job never loses the days it already logged.
"""
from __future__ import annotations

import multiprocessing as mp
import os
import subprocess
import sys

import polars as pl
import pytest

from nepse import config, ingest_log, schema


@pytest.fixture(autouse=True)
def _isolate(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path / "clean")
    yield


def _append(source: str, key: str, **kw) -> None:
    ingest_log.append(source, "floorsheet", key, "done",
                      rows_fetched=kw.get("fetched", 1),
                      rows_expected=kw.get("expected", 1),
                      fetched_at=kw.get("at") or schema.utcnow())


def test_append_durable_immediately() -> None:
    _append("a", "2022-01-01")
    parts = list((config.CLEAN_DIR / "ingest_log").rglob("part-*.parquet"))
    assert len(parts) == 1  # on disk after one append, no flush needed
    assert ingest_log.read_all().height == 1


def test_crash_loses_nothing_logged(tmp_path) -> None:
    """Append, then die via os._exit (no flush, no atexit): row is on disk."""
    script = (
        "import os; "
        "from nepse import ingest_log; "
        "ingest_log.append('crash', 'floorsheet', '2022-01-01', 'done',"
        " rows_fetched=1, rows_expected=1); "
        "os._exit(1)"
    )
    env = dict(os.environ, NEPSE_DATA_DIR=str(tmp_path / "data"))
    proc = subprocess.run([sys.executable, "-c", script], env=env,
                          cwd="/mnt/c/Personal/Nepse", capture_output=True, text=True)
    assert proc.returncode == 1  # died without cleanup
    saved, config.CLEAN_DIR = config.CLEAN_DIR, tmp_path / "data" / "clean"
    try:
        log = ingest_log.read_all()
    finally:
        config.CLEAN_DIR = saved
    assert log.height == 1 and log["partition_key"][0] == "2022-01-01"


def test_existing_data_parquet_stays_readable() -> None:
    old = pl.DataFrame(
        {"source": ["x"], "table_name": ["floorsheet"], "partition_key": ["2020-01-01"],
         "status": ["done"], "rows_fetched": [5], "rows_expected": [5],
         "fetched_at": [schema.utcnow()], "error": [None]}
    ).cast(schema.INGEST_LOG_SCHEMA)
    path = config.CLEAN_DIR / "ingest_log" / "year=2026" / "data.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    old.write_parquet(path)
    _append("a", "2022-01-01")
    assert sorted(ingest_log.read_all()["partition_key"].to_list()) == ["2020-01-01", "2022-01-01"]


def _child_work(clean_dir: str, tag: str, n: int) -> None:
    from pathlib import Path

    from nepse import config as cfg
    from nepse import ingest_log as ilog
    from nepse import schema as sch

    cfg.CLEAN_DIR = Path(clean_dir)
    for i in range(n):
        ilog.append(tag, "floorsheet", f"{tag}-{i:03d}", "done",
                    rows_fetched=1, rows_expected=1, fetched_at=sch.utcnow())


def test_two_processes_no_lost_rows(tmp_path) -> None:
    clean = str(tmp_path / "clean")
    ctx = mp.get_context("spawn")
    procs = [ctx.Process(target=_child_work, args=(clean, f"p{k}", 30)) for k in (1, 2)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(120)
    assert all(p.exitcode == 0 for p in procs)
    log = ingest_log.read_all()
    assert log.height == 60
    assert log.filter(pl.col("source") == "p1").height == 30
    assert log.filter(pl.col("source") == "p2").height == 30


def test_remove_keys() -> None:
    _append("a", "2022-01-01")
    _append("a", "2022-01-02")
    assert ingest_log.remove_keys("a", "floorsheet", ["2022-01-01", "2022-01-02"]) == 2
    assert ingest_log.read_all().is_empty()


def test_compact_merges_parts() -> None:
    for i in range(3):
        _append("a", f"2022-01-0{i + 1}")
    assert len(list((config.CLEAN_DIR / "ingest_log").rglob("part-*.parquet"))) == 3
    out = ingest_log.compact()
    assert out == {"year=2026": 3}
    files = list((config.CLEAN_DIR / "ingest_log").rglob("*.parquet"))
    assert [f.name for f in files] == ["data.parquet"]
    assert ingest_log.read_all().height == 3


def test_status_for_at_least() -> None:
    assert ingest_log.status_for_at_least(10, 10) == "done"
    assert ingest_log.status_for_at_least(12, 10) == "done"  # union can exceed N
    assert ingest_log.status_for_at_least(9, 10) == "partial"
    assert ingest_log.status_for_at_least(0, None) == "done"
