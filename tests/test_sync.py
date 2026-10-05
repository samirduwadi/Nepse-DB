"""Tests: B2 state sync (STEP6.1) against an in-memory fake S3. No network."""
from __future__ import annotations

import datetime as dt
import hashlib
from decimal import Decimal

import duckdb
import polars as pl
import pytest
from botocore.exceptions import ClientError

from nepse import b2, config, sync


class FakeS3:
    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.puts = 0

    def _get(self, key):
        if key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return self.objects[key]

    def get_object(self, Bucket, Key):
        import io
        return {"Body": io.BytesIO(self._get(Key))}

    def head_object(self, Bucket, Key):
        return {"ETag": '"%s"' % hashlib.md5(self._get(Key)).hexdigest()}

    def upload_file(self, path, Bucket, Key, Config=None):
        self.puts += 1
        self.objects[Key] = open(path, "rb").read()

    def put_object(self, Bucket, Key, Body):
        self.puts += 1
        self.objects[Key] = Body

    def download_file(self, Bucket, Key, path):
        open(path, "wb").write(self._get(Key))


def _write(data, rel, content=b"x"):
    p = data / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(content)


@pytest.fixture()
def data(tmp_path, monkeypatch):
    d = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_DIR", d)
    monkeypatch.setattr(config, "CLEAN_DIR", d / "clean")
    _write(d, "clean/ohlcv_daily/year=2026/data.parquet", b"ohlcv")
    _write(d, "clean/floorsheet/year=2026/2026-09-01.parquet", b"never")
    _write(d, "raw/sharehub/prices/A.parquet", b"p")
    _write(d, "raw/sharehub/floorsheet/2026-09-01.parquet", b"never")
    _write(d, "raw/sharehub/prices_manifest.parquet", b"m")
    _write(d, "raw/nepsealpha/prices_manifest.parquet", b"never")
    _write(d, "raw/nepalstock/css.wasm", b"w")
    return d


def test_covered_files(data):
    files = sync.covered_files(data)
    assert files["clean"] == ["clean/ohlcv_daily/year=2026/data.parquet"]
    assert files["raw"] == ["raw/nepalstock/css.wasm", "raw/sharehub/prices/A.parquet",
                            "raw/sharehub/prices_manifest.parquet"]


def test_init_roundtrip_and_skip(data, tmp_path):
    s3 = FakeS3()
    with pytest.raises(SystemExit):
        sync.sync_up(s3, "b")  # no remote VERSION and no --init
    assert sync.sync_up(s3, "b", init=True) == 1
    assert sync.read_state(data)["version"] == 1
    puts = s3.puts
    assert sync.sync_up(s3, "b") is None  # equal MD5: nothing uploaded
    assert s3.puts == puts
    with pytest.raises(SystemExit):
        sync.sync_up(s3, "b", init=True)  # remote exists
    dest = tmp_path / "restore"
    sync.sync_down(s3, "b", dest=dest)
    got = sorted(p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file())
    assert got == sorted(sync.covered_files(data)["clean"] + sync.covered_files(data)["raw"])
    assert (dest / "raw/sharehub/prices/A.parquet").read_bytes() == b"p"


def test_changed_bundle_only_uploaded_and_version_conflict(data):
    s3 = FakeS3()
    sync.sync_up(s3, "b", init=True)
    _write(data, "raw/sharehub/prices/A.parquet", b"p2")
    puts = s3.puts
    assert sync.sync_up(s3, "b") == 2
    assert s3.puts == puts + 2  # raw bundle + VERSION, not clean
    # someone else bumps the remote version: our base (2) is stale
    s3.put_object(Bucket="b", Key=sync.VERSION_KEY,
                  Body=b'{"version": 3, "files": {"clean": "x", "raw": "y"}}')
    _write(data, "raw/sharehub/prices/A.parquet", b"p3")
    with pytest.raises(SystemExit, match="sync-down first"):
        sync.sync_up(s3, "b")
    assert sync.sync_up(s3, "b", force=True) == 4


def test_sync_down_refuses_local_changes(data):
    s3 = FakeS3()
    sync.sync_up(s3, "b", init=True)
    assert sync.sync_down(s3, "b") == 1  # already current, nothing to do
    _write(data, "clean/ohlcv_daily/year=2026/data.parquet", b"local edit")
    with pytest.raises(SystemExit, match="changed since the last sync"):
        sync.sync_down(s3, "b")
    sync.sync_down(s3, "b", force=True)
    assert (data / "clean/ohlcv_daily/year=2026/data.parquet").read_bytes() == b"ohlcv"
    assert (data / "clean/floorsheet/year=2026/2026-09-01.parquet").read_bytes() == b"never"
    assert (data / "raw/nepsealpha/prices_manifest.parquet").read_bytes() == b"never"


def test_sync_down_replaces_and_removes(data, tmp_path):
    s3 = FakeS3()
    sync.sync_up(s3, "b", init=True)
    _write(data, "clean/ohlcv_daily/extra.parquet", b"stray")
    with pytest.raises(SystemExit):
        sync.sync_down(s3, "b")  # extra file counts as a local change
    sync.sync_down(s3, "b", force=True)
    assert not (data / "clean/ohlcv_daily/extra.parquet").exists()


def _day(day: dt.date, n: int) -> pl.DataFrame:
    return pl.DataFrame({
        "contract_id": [f"{day:%Y%m%d}{i:04d}" for i in range(n)],
        "trade_date": [day] * n,
        "symbol": ["AAA"] * n,
        "quantity": list(range(10, 10 + n)),
        "rate": pl.Series([Decimal("100.50")] * n, dtype=pl.Decimal(12, 2)),
        "amount": pl.Series([Decimal("1005.00")] * n, dtype=pl.Decimal(18, 2)),
    })


def test_month_split_roundtrip(data, tmp_path):
    (data / "clean/floorsheet/year=2026/2026-09-01.parquet").unlink()
    days = [dt.date(2026, 9, 1), dt.date(2026, 9, 2)]
    src = tmp_path / "orig"
    src.mkdir()
    files = []
    for i, d in enumerate(days):
        f = src / f"{d}.parquet"
        _day(d, 3 + i).write_parquet(f)
        files.append(f)
    out = tmp_path / "cloud"
    monkey_out = b2.OUT
    b2.OUT = out
    try:
        con = duckdb.connect()
        month, fp = b2.build_month(con, 2026, 9, files)
    finally:
        b2.OUT = monkey_out
    s3 = FakeS3()
    s3.objects["floorsheet/year=2026/2026-09.parquet"] = month.read_bytes()
    written = sync.split_month(s3, "b", "2026-09")
    assert written == ["2026-09-01", "2026-09-02"]
    for f in files:
        got = pl.read_parquet(data / "clean/floorsheet/year=2026" / f.name)
        assert got.schema == pl.read_parquet(f).schema
        assert got.sort("contract_id").equals(pl.read_parquet(f).sort("contract_id"))
    assert sync.split_month(s3, "b", "2026-09") == []  # skip existing
    # rebuild the month from the split day files: same fingerprint
    new = sorted((data / "clean/floorsheet/year=2026").glob("2026-09-*.parquet"))
    b2.OUT = tmp_path / "cloud2"
    try:
        _, fp2 = b2.build_month(con, 2026, 9, new)
    finally:
        b2.OUT = monkey_out
    assert fp2 == fp
