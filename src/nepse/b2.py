"""Floorsheet to Backblaze B2 as one Parquet file per month (roadmap step 5).

    python -m nepse.b2 [--years 2014,2015]

B2's free tier counts requests (~2,500 downloads and ~2,500 listings a day), so
the cloud copy is monthly (~150 files) rather than daily (2,773). Per month:
1. build ``data/cloud/floorsheet/year=Y/Y-MM.parquet`` from the clean day files,
   sorted by trade_date, symbol, contract_id (row-group pruning for readers),
   rebuilt only when a day file is newer than it;
2. check its count / sum(quantity) / sum(amount) equal the day files';
3. upload it to ``s3://<B2_BUCKET>/floorsheet/year=Y/Y-MM.parquet`` single-part,
   so the ETag is the file's MD5, and require the ETag to match the local MD5.
One bucket listing per run gives every remote ETag, so a rerun skips months
already uploaded unchanged. Keys come from ``.env`` (B2_KEY_ID, B2_APP_KEY,
B2_BUCKET, B2_ENDPOINT) and are never printed.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sys
import time
from pathlib import Path

import duckdb

from nepse import config

SRC = config.CLEAN_DIR / "floorsheet"
OUT = config.DATA_DIR / "cloud" / "floorsheet"
FP = "count(*), sum(quantity)::HUGEINT, sum(amount)::DECIMAL(38,2)"


def env() -> dict[str, str]:
    """Project ``.env`` values, overridden by the process environment."""
    vals: dict[str, str] = {}
    path = config.PROJECT_ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                vals[k.strip()] = v.strip().strip("'\"")
    vals.update({k: v for k, v in os.environ.items() if k.startswith(("B2_", "MOTHERDUCK_"))})
    return vals


def client():
    import boto3

    e = env()
    missing = [k for k in ("B2_KEY_ID", "B2_APP_KEY", "B2_BUCKET", "B2_ENDPOINT") if not e.get(k)]
    if missing:
        sys.exit(f"missing in .env: {', '.join(missing)}")
    host = e["B2_ENDPOINT"].removeprefix("https://").rstrip("/")
    s3 = boto3.client("s3", endpoint_url=f"https://{host}", region_name=host.split(".")[1],
                      aws_access_key_id=e["B2_KEY_ID"], aws_secret_access_key=e["B2_APP_KEY"])
    return s3, e["B2_BUCKET"]


def remote_etags(s3, bucket: str, prefix: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            out[obj["Key"]] = obj["ETag"].strip('"')
    return out


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def months(years: list[int] | None,
           only: set[tuple[int, int]] | None = None) -> list[tuple[int, int, list[Path]]]:
    """(year, month, day files) for every month with clean floorsheet data.

    ``only`` limits the result to those ``(year, month)`` pairs.
    """
    out = []
    for ydir in sorted(SRC.glob("year=*")):
        y = int(ydir.name.split("=")[1])
        if years and y not in years:
            continue
        for m in range(1, 13):
            files = sorted(ydir.glob(f"{y}-{m:02d}-*.parquet"))
            if files and (only is None or (y, m) in only):
                out.append((y, m, files))
    return out


def build_month(con, y: int, m: int, files: list[Path]) -> tuple[Path, tuple]:
    out = OUT / f"year={y}" / f"{y}-{m:02d}.parquet"
    scan = ("read_parquet([" + ",".join(f"'{f}'" for f in files) + "], "
            "hive_partitioning=false, union_by_name=true)")
    src_fp = con.execute(f"SELECT {FP} FROM {scan}").fetchone()
    stale = not out.exists() or out.stat().st_mtime < max(f.stat().st_mtime for f in files)
    if stale:
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(".tmp")
        con.execute(f"COPY (SELECT * FROM {scan} ORDER BY trade_date, symbol, contract_id) "
                    f"TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000)")
        tmp.replace(out)
    out_fp = con.execute(f"SELECT {FP} FROM read_parquet('{out}')").fetchone()
    if out_fp != src_fp:
        out.unlink()
        raise RuntimeError(f"{y}-{m:02d}: month file {out_fp} != day files {src_fp}")
    return out, src_fp


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.b2")
    p.add_argument("--years", help="e.g. 2014,2015 (default: all)")
    p.add_argument("--months", help="e.g. 2026-09,2026-10 (default: all months)")
    args = p.parse_args(argv)
    years = [int(y) for y in args.years.split(",")] if args.years else None
    only = ({(int(a), int(b)) for a, b in (m.split("-") for m in args.months.split(","))}
            if args.months else None)

    from boto3.s3.transfer import TransferConfig

    s3, bucket = client()
    single_part = TransferConfig(multipart_threshold=4 * 1024**3)  # ETag == MD5
    con = duckdb.connect()
    tmpdir = config.DATA_DIR / "cloud" / "_duckdb_tmp"
    con.execute(f"SET memory_limit='1GB'; SET threads=2; SET enable_progress_bar=false; "
                f"SET temp_directory='{tmpdir}'")
    etags = remote_etags(s3, bucket, "floorsheet/")
    todo = months(years, only)
    print(f"b2 floorsheet -> {bucket}: {len(todo)} month(s), {len(etags)} already remote", flush=True)
    for y, m, files in todo:
        t0 = time.time()
        path, fp = build_month(con, y, m, files)
        key = f"floorsheet/year={y}/{y}-{m:02d}.parquet"
        md5 = _md5(path)
        if etags.get(key) == md5:
            print(f"  {y}-{m:02d}: already uploaded ({fp[0]} rows)", flush=True)
            continue
        s3.upload_file(str(path), bucket, key, Config=single_part)
        etag = s3.head_object(Bucket=bucket, Key=key)["ETag"].strip('"')
        if etag != md5:
            raise RuntimeError(f"{key}: remote ETag {etag} != local MD5 {md5}")
        mb = path.stat().st_size / 1e6
        print(f"  {y}-{m:02d}: {fp[0]} rows, amount {fp[2]}, {mb:.1f} MB "
              f"({time.time() - t0:.0f}s)", flush=True)
    print("b2: done", flush=True)


if __name__ == "__main__":
    main()
