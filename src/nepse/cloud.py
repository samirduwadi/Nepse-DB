"""Migrate clean Parquet tables to MotherDuck (roadmap step 5).

    python -m nepse.cloud [--tables a,b] [--years 2014,2015] [--db nepse]

Local DuckDB (1 GB, 2 threads) reads the Parquet files and inserts them into
the MotherDuck database. Small tables are replaced whole. The floorsheet goes
up one year at a time: delete that year remotely, insert, then compare
count / sum(quantity) / sum(amount) against the local files; only a matching
year is written to ``_migrate_log``. A rerun skips years whose logged
fingerprint still equals the local one, so the job resumes after a crash and
re-uploads a year whose local files changed.

The token comes from ``MOTHERDUCK_TOKEN`` (env or the project ``.env``) and is
never printed.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
import time

import duckdb

from nepse import config

REJECTS = config.DATA_DIR / "rejects"

# name -> parquet glob. hive_partitioning is off, so year= dirs add no column.
SMALL = {
    "companies": "companies/data.parquet",
    "dividends": "dividends/data.parquet",
    "corporate_actions": "corporate_actions/data.parquet",
    "fundamentals_quarterly": "fundamentals_quarterly/year=*/*.parquet",
    "brokers": "brokers/data.parquet",
    "symbol_history": "symbol_history/data.parquet",
    "floorsheet_daily_totals": "floorsheet_daily_totals/*.parquet",
}
# Uploaded only when named in --tables (after steps 5C/6C are verified).
OHLCV = {
    "ohlcv_daily": "ohlcv_daily/year=*/*.parquet",
    "ohlcv_floorsheet": "ohlcv_floorsheet/year=*/*.parquet",
    "ohlcv_disagreements": "ohlcv_disagreements/data.parquet",
    "ohlcv_adjusted_ref": "ohlcv_adjusted_ref/data.parquet",
    "adjustment_factors": "adjustment_factors/*.parquet",
    "ohlcv_adjusted": "ohlcv_adjusted/year=*/*.parquet",
}
DEFAULT = [*SMALL, "floorsheet_rejects", "floorsheet"]


def _glob(name: str) -> str:
    if name == "floorsheet_rejects":
        return str(REJECTS / "floorsheet" / "*.parquet")
    rel = SMALL.get(name) or OHLCV[name]
    return str(config.CLEAN_DIR / rel)


def _scan(glob: str) -> str:
    return f"read_parquet('{glob}', hive_partitioning=false, union_by_name=true)"


def _token() -> str:
    tok = os.environ.get("MOTHERDUCK_TOKEN", "")
    env = config.PROJECT_ROOT / ".env"
    if not tok and env.exists():
        for line in env.read_text().splitlines():
            if line.startswith("MOTHERDUCK_TOKEN="):
                tok = line.split("=", 1)[1].strip().strip("'\"")
    if not tok:
        sys.exit("MOTHERDUCK_TOKEN not set (env or .env)")
    return tok


def connect(db: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'; SET threads=2; SET enable_progress_bar=false")
    os.environ["motherduck_token"] = _token()  # read by the extension on ATTACH
    con.execute("ATTACH 'md:'")
    con.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
    con.execute(f"""CREATE TABLE IF NOT EXISTS {db}._migrate_log (
        tbl VARCHAR, part VARCHAR, rows BIGINT, qty HUGEINT, amount DECIMAL(38,2),
        done_at TIMESTAMPTZ DEFAULT now())""")
    return con


def _log(con, db: str, tbl: str, part: str, fp: tuple) -> None:
    con.execute(f"DELETE FROM {db}._migrate_log WHERE tbl=? AND part=?", [tbl, part])
    con.execute(f"INSERT INTO {db}._migrate_log (tbl, part, rows, qty, amount) VALUES (?,?,?,?,?)",
                [tbl, part, *fp])


def upload_small(con, db: str, name: str) -> None:
    t0 = time.time()
    src = _scan(_glob(name))
    con.execute(f"CREATE OR REPLACE TABLE {db}.{name} AS SELECT * FROM {src}")
    local = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    remote = con.execute(f"SELECT count(*) FROM {db}.{name}").fetchone()[0]
    if local != remote:
        raise RuntimeError(f"{name}: local {local} != remote {remote}")
    _log(con, db, name, "all", (local, None, None))
    print(f"  {name}: {remote} rows ({time.time() - t0:.0f}s)", flush=True)


FP = "count(*), sum(quantity)::HUGEINT, sum(amount)::DECIMAL(38,2)"


def upload_floorsheet(con, db: str, years: list[int] | None) -> None:
    fdir = config.CLEAN_DIR / "floorsheet"
    all_years = sorted(int(p.name.split("=")[1]) for p in fdir.glob("year=*"))
    first = _scan(str(fdir / f"year={all_years[0]}" / "*.parquet"))
    con.execute(f"CREATE TABLE IF NOT EXISTS {db}.floorsheet AS SELECT * FROM {first} LIMIT 0")
    for y in years or all_years:
        src = _scan(str(fdir / f"year={y}" / "*.parquet"))
        local = con.execute(f"SELECT {FP} FROM {src}").fetchone()
        logged = con.execute(f"SELECT rows, qty, amount FROM {db}._migrate_log "
                             "WHERE tbl='floorsheet' AND part=?", [str(y)]).fetchone()
        if logged == local:
            print(f"  floorsheet {y}: already done ({local[0]} rows)", flush=True)
            continue
        t0 = time.time()
        where = f"trade_date >= DATE '{y}-01-01' AND trade_date < DATE '{y + 1}-01-01'"
        con.execute(f"DELETE FROM {db}.floorsheet WHERE {where}")
        con.execute(f"INSERT INTO {db}.floorsheet SELECT * FROM {src}")
        remote = con.execute(f"SELECT {FP} FROM {db}.floorsheet WHERE {where}").fetchone()
        if remote != local:
            raise RuntimeError(f"floorsheet {y}: local {local} != remote {remote}")
        _log(con, db, "floorsheet", str(y), local)
        print(f"  floorsheet {y}: {local[0]} rows, amount {local[2]} ({time.time() - t0:.0f}s)",
              flush=True)


def create_views(con, db: str) -> None:
    """docs/symbol_views.sql with read_parquet('data/clean/<t>/...') -> <db>.<t>."""
    sql = (config.PROJECT_ROOT / "docs" / "symbol_views.sql").read_text()
    sql = re.sub(r"read_parquet\('data/clean/(\w+)/[^']*'\)", rf"{db}.\1", sql)
    for view in re.findall(r"CREATE OR REPLACE VIEW (\w+)", sql):
        sql = re.sub(rf"(?<![.\w]){view}\b", f"{db}.{view}", sql)
    con.execute(sql)
    print("  views: rename_map, floorsheet_current_symbols", flush=True)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.cloud")
    p.add_argument("--db", default="nepse")
    p.add_argument("--tables", help=f"comma list (default: {','.join(DEFAULT)}); "
                                    f"also {','.join(OHLCV)}")
    p.add_argument("--years", help="floorsheet years, e.g. 2014,2015 (default: all)")
    args = p.parse_args(argv)
    tables = [t.strip() for t in args.tables.split(",")] if args.tables else DEFAULT
    years = [int(y) for y in args.years.split(",")] if args.years else None

    con = connect(args.db)
    print(f"migrate -> md:{args.db}: {', '.join(tables)}", flush=True)
    for name in tables:
        if name == "floorsheet":
            upload_floorsheet(con, args.db, years)
        else:
            upload_small(con, args.db, name)
    if "floorsheet" in tables:
        create_views(con, args.db)
    print("migrate: done", flush=True)


if __name__ == "__main__":
    main()
