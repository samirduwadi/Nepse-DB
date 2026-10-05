"""Migrate clean Parquet tables to MotherDuck (roadmap step 5).

    python -m nepse.cloud [--tables a,b] [--db nepse]

Local DuckDB (1 GB, 2 threads) reads the Parquet files and inserts them into
the MotherDuck database. Tables are replaced whole and the row count is
compared against the local files. MotherDuck holds only small tables: the full
floorsheet lives on Backblaze B2 as monthly Parquet (see ``nepse.b2``) and is
never uploaded here.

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
    "sectors": "sectors/data.parquet",
    "dividends": "dividends/data.parquet",
    "corporate_actions": "corporate_actions/data.parquet",
    "fundamentals_quarterly": "fundamentals_quarterly/year=*/*.parquet",
    "brokers": "brokers/data.parquet",
    "symbol_history": "symbol_history/data.parquet",
    "floorsheet_daily_totals": "floorsheet_daily_totals/*.parquet",
    "nepse_holidays": "nepse_holidays/data.parquet",
    "market_summary_daily": "market_summary_daily/data.parquet",
    "indices_daily": "indices_daily/year=*/*.parquet",
    "share_issues": "share_issues/data.parquet",
    "mergers": "mergers/data.parquet",
    "proposed_dividends": "proposed_dividends/data.parquet",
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
DEFAULT = [*SMALL, "floorsheet_rejects"]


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


def create_views(con, db: str) -> None:
    """The rename_map statement of docs/symbol_views.sql, repointed to <db>.symbol_history.

    The floorsheet_current_symbols view is skipped: the floorsheet is not in MotherDuck.
    """
    sql = (config.PROJECT_ROOT / "docs" / "symbol_views.sql").read_text()
    sql = re.search(r"CREATE OR REPLACE VIEW rename_map AS.*?;", sql, re.S).group(0)
    sql = re.sub(r"read_parquet\('data/clean/(\w+)/[^']*'\)", rf"{db}.\1", sql)
    sql = sql.replace("VIEW rename_map", f"VIEW {db}.rename_map")
    con.execute(sql)
    print("  views: rename_map", flush=True)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.cloud")
    p.add_argument("--db", default="nepse")
    p.add_argument("--tables", help=f"comma list (default: {','.join(DEFAULT)}); "
                                    f"also {','.join(OHLCV)}")
    args = p.parse_args(argv)
    tables = [t.strip() for t in args.tables.split(",")] if args.tables else DEFAULT

    con = connect(args.db)
    print(f"migrate -> md:{args.db}: {', '.join(tables)}", flush=True)
    for name in tables:
        upload_small(con, args.db, name)
    if "symbol_history" in tables:
        create_views(con, args.db)
    print("migrate: done", flush=True)


if __name__ == "__main__":
    main()
