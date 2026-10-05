"""State sync with Backblaze B2 (roadmap step 6.1): B2 is the store of record.

    nepse sync-up [--init] [--force]
    nepse sync-down [--dest DIR] [--force]
    nepse sync-down --floorsheet-month YYYY-MM [--dest DIR] [--force]
    nepse nepsealpha-push

GitHub runners start empty, so the daily job restores its state from B2 and
writes it back. Two deterministic ``.tar.gz`` bundles (same files, same MD5)
plus a ``VERSION.json`` live under ``state/``:
- ``state/clean.tar.gz``: ``data/clean/`` except ``floorsheet/``;
- ``state/raw.tar.gz``: the raw price dirs, every ``*manifest*.parquet`` and
  ``nepalstock/css.wasm`` (raw floorsheet days and the merolagani_company,
  nepsealpha and yonepse dirs are refetched or local-only, so excluded).
Uploads are single-part (ETag == MD5) and verified; VERSION is written last.
``data/.state_version`` records the version, the bundle MD5s and an MD5 of every
covered file at the last sync, so ``sync-up`` refuses a stale base and
``sync-down`` refuses to overwrite local changes (``--force`` overrides both).
The floorsheet itself stays monthly (``nepse.b2``); ``--floorsheet-month``
splits one month file back into the per-day clean files.

NepseAlpha is blocked from GitHub (403), so the PC fetches it and
``nepsealpha-push`` uploads ``data/raw/nepsealpha/`` as ``state/nepsealpha.tar.gz``
(roadmap step 6.4). That object is separate from VERSION and from the two
bundles: sync-up and sync-down never touch it, so it cannot conflict with the
GitHub writer. The weekly job downloads it (``nepsealpha_restore``).
"""
from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import os
import shutil
import sys
import tarfile
import tempfile
import time
from pathlib import Path

from nepse import b2, config

VERSION_KEY = "state/VERSION.json"
BUNDLES = ("clean", "raw")
RAW_PREFIXES = ("sharehub/prices/", "nepsetrading/prices_adjusted/",
                "nepsetrading/prices_unadjusted/", "github_prices/")
RAW_EXCLUDED = ("merolagani_company", "nepsealpha", "yonepse")
STATE_FILE = ".state_version"
NEPSEALPHA_KEY = "state/nepsealpha.tar.gz"


def bundle_key(name: str) -> str:
    return f"state/{name}.tar.gz"


# --- covered files -----------------------------------------------------------

def _is_tmp(name: str) -> bool:
    return name.endswith(".tmp") or ".tmp." in name


def covered_files(data: Path) -> dict[str, list[str]]:
    """Sorted POSIX paths relative to ``data``, per bundle."""
    out: dict[str, list[str]] = {"clean": [], "raw": []}
    clean = data / "clean"
    for top in sorted(clean.iterdir()) if clean.is_dir() else []:
        if top.name == "floorsheet":
            continue
        if top.is_file():
            out["clean"].append(f"clean/{top.name}")
            continue
        for root, _, names in os.walk(top):
            out["clean"] += [Path(root, n).relative_to(data).as_posix()
                             for n in names if not _is_tmp(n)]
    raw = data / "raw"
    for prefix in RAW_PREFIXES:
        for root, _, names in os.walk(raw / prefix):
            out["raw"] += [Path(root, n).relative_to(data).as_posix()
                           for n in names if not _is_tmp(n)]
    if raw.is_dir():
        for src in sorted(raw.iterdir()):
            if src.is_dir() and src.name not in RAW_EXCLUDED:
                out["raw"] += [p.relative_to(data).as_posix()
                               for p in src.glob("*manifest*.parquet")]
    wasm = raw / "nepalstock" / "css.wasm"
    if wasm.is_file():
        out["raw"].append(wasm.relative_to(data).as_posix())
    out["raw"] = sorted(set(out["raw"]))
    out["clean"].sort()
    return out


def tree_md5s(data: Path, files: dict[str, list[str]]) -> dict[str, str]:
    return {rel: b2._md5(data / rel) for name in BUNDLES for rel in files[name]}


# --- bundles -------------------------------------------------------------------

def build_bundle(data: Path, rels: list[str], out: Path) -> str:
    """Deterministic ``.tar.gz`` (sorted, zeroed metadata); returns its MD5."""
    with out.open("wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as gz, \
            tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for rel in rels:
            info = tarfile.TarInfo(rel)
            src = data / rel
            info.size = src.stat().st_size
            info.mode = 0o644
            with src.open("rb") as f:
                tar.addfile(info, f)
    return b2._md5(out)


def extract_bundle(path: Path, dest: Path) -> list[str]:
    """Extract regular files only, refusing paths that escape ``dest``."""
    names = []
    with tarfile.open(path, "r:gz") as tar:
        for m in tar:
            target = (dest / m.name).resolve()
            if not m.isfile() or not target.is_relative_to(dest.resolve()):
                raise RuntimeError(f"{path.name}: unsafe member {m.name!r}")
            target.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(m) as src, target.open("wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
            names.append(m.name)
    return names


# --- remote helpers ----------------------------------------------------------

class Counted:
    """Wraps the boto3 client and counts the B2 requests made."""

    def __init__(self, s3):
        self._s3 = s3
        self.requests = 0

    def __getattr__(self, name):
        attr = getattr(self._s3, name)
        if not callable(attr):
            return attr

        def call(*a, **kw):
            self.requests += 1
            return attr(*a, **kw)
        return call


def _single_part():
    from boto3.s3.transfer import TransferConfig

    return TransferConfig(multipart_threshold=4 * 1024**3)  # ETag == MD5


def read_remote_version(s3, bucket: str) -> dict | None:
    from botocore.exceptions import ClientError

    try:
        body = s3.get_object(Bucket=bucket, Key=VERSION_KEY)["Body"].read()
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise
    return json.loads(body)


def read_state(data: Path) -> dict | None:
    path = data / STATE_FILE
    return json.loads(path.read_text()) if path.exists() else None


def write_state(data: Path, version: int, bundles: dict[str, str], tree: dict[str, str]) -> None:
    path = data / STATE_FILE
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"version": version, "bundles": bundles, "tree": tree}))
    tmp.replace(path)


# --- sync-up -------------------------------------------------------------------

def sync_up(s3, bucket: str, *, init: bool = False, force: bool = False,
            data: Path | None = None) -> int | None:
    """Upload changed bundles and bump VERSION; returns the new version (None if unchanged)."""
    data = data or config.DATA_DIR
    state = read_state(data)
    base = state["version"] if state else 0
    remote = read_remote_version(s3, bucket)
    if remote is None and not (init or force):
        raise SystemExit("sync-up: no remote VERSION; use --init for the first upload")
    if remote is not None and init and not force:
        raise SystemExit(f"sync-up: --init refused, remote VERSION {remote['version']} exists")
    if remote is not None and remote["version"] != base and not force:
        raise SystemExit(f"sync-up: remote version {remote['version']} != local base {base}; "
                         "run sync-down first (or --force)")
    files = covered_files(data)
    tree = tree_md5s(data, files)
    remote_md5 = (remote or {}).get("files", {})
    md5s: dict[str, str] = {}
    sizes: dict[str, int] = {}
    uploaded = 0
    with tempfile.TemporaryDirectory(prefix="nepse_sync_") as tmp:
        for name in BUNDLES:
            path = Path(tmp) / f"{name}.tar.gz"
            md5s[name] = build_bundle(data, files[name], path)
            sizes[name] = path.stat().st_size
            if remote_md5.get(name) == md5s[name]:
                print(f"  {name}: unchanged ({len(files[name])} files), skipped", flush=True)
                continue
            t0 = time.time()
            key = bundle_key(name)
            s3.upload_file(str(path), bucket, key, Config=_single_part())
            etag = s3.head_object(Bucket=bucket, Key=key)["ETag"].strip('"')
            if etag != md5s[name]:
                raise RuntimeError(f"{key}: remote ETag {etag} != local MD5 {md5s[name]}")
            uploaded += 1
            print(f"  {name}: {len(files[name])} files, {sizes[name] / 1e6:.1f} MB "
                  f"({time.time() - t0:.0f}s)", flush=True)
    if not uploaded and remote is not None:
        print("sync-up: nothing changed", flush=True)
        write_state(data, remote["version"], md5s, tree)
        return None
    version = (remote["version"] if remote else base) + 1
    doc = {"version": version, "updated_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
           "writer": "gha" if os.environ.get("GITHUB_ACTIONS") else "pc", "files": md5s}
    s3.put_object(Bucket=bucket, Key=VERSION_KEY, Body=json.dumps(doc).encode())
    write_state(data, version, md5s, tree)
    print(f"sync-up: version {version}", flush=True)
    return version


# --- sync-down -----------------------------------------------------------------

def sync_down(s3, bucket: str, *, dest: Path | None = None, force: bool = False,
              data: Path | None = None) -> int:
    """Restore the bundles into ``data`` (or ``dest``); returns the remote version."""
    data = data or config.DATA_DIR
    remote = read_remote_version(s3, bucket)
    if remote is None:
        raise SystemExit("sync-down: no remote VERSION")
    root = dest or data
    state = None
    local_tree: dict[str, str] = {}
    local = {name: [] for name in BUNDLES}
    if dest is None:
        state = read_state(data)
        local = covered_files(data)
        local_tree = tree_md5s(data, local)
        if state is None and any(local.values()) and not force:
            raise SystemExit("sync-down: local state has no .state_version; "
                             "refusing to overwrite (use --force)")
        if state is not None:
            changed = sorted(r for r in set(local_tree) | set(state["tree"])
                             if local_tree.get(r) != state["tree"].get(r))
            if changed and not force:
                raise SystemExit(f"sync-down: {len(changed)} local file(s) changed since the last "
                                 f"sync (e.g. {changed[0]}); refusing (use --force)")
            if not changed and state["version"] == remote["version"] and not force:
                print(f"sync-down: already at version {remote['version']}", flush=True)
                return remote["version"]
    root.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".sync_", dir=root))
    try:
        new_files: dict[str, list[str]] = {}
        for name in BUNDLES:
            path = stage / f"{name}.tar.gz"
            s3.download_file(bucket, bundle_key(name), str(path))
            md5 = b2._md5(path)
            if md5 != remote["files"][name]:
                raise RuntimeError(f"{bundle_key(name)}: MD5 {md5} != VERSION {remote['files'][name]}")
            new_files[name] = extract_bundle(path, stage / "x")
            path.unlink()
            print(f"  {name}: {len(new_files[name])} files", flush=True)
        tree: dict[str, str] = {}
        for rel in (r for name in BUNDLES for r in new_files[name]):
            if dest is None:
                tree[rel] = b2._md5(stage / "x" / rel)
            target = root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(stage / "x" / rel, target)
        if dest is None:
            for rel in (r for name in BUNDLES for r in local[name]):
                if rel not in tree:  # covered locally but gone from the new state
                    (data / rel).unlink()
            write_state(data, remote["version"], remote["files"], tree)
    finally:
        shutil.rmtree(stage, ignore_errors=True)
    print(f"sync-down: version {remote['version']}", flush=True)
    return remote["version"]


def split_month(s3, bucket: str, month: str, *, dest: Path | None = None,
                force: bool = False) -> list[str]:
    """Download ``floorsheet/year=Y/Y-MM.parquet`` and write the per-day clean files."""
    import polars as pl

    from nepse import storage

    y, m = (int(p) for p in month.split("-"))
    key = f"floorsheet/year={y}/{y}-{m:02d}.parquet"
    clean = dest / "clean" if dest else config.CLEAN_DIR
    written: list[str] = []
    with tempfile.TemporaryDirectory(prefix="nepse_month_") as tmp:
        path = Path(tmp) / "month.parquet"
        s3.download_file(bucket, key, str(path))
        lf = pl.scan_parquet(path)
        days = lf.select(pl.col("trade_date").unique().sort()).collect()["trade_date"].to_list()
        for day in days:
            out = clean / "floorsheet" / f"year={day.year}" / f"{day}.parquet"
            if out.exists() and not force:
                continue
            storage._atomic_write(lf.filter(pl.col("trade_date") == day).collect(), out)
            written.append(str(day))
    print(f"sync-down {month}: {len(days)} day(s) in month file, wrote {len(written)}", flush=True)
    return written


# --- nepsealpha (PC-fetched, read by the weekly job) -------------------------------

def nepsealpha_files(data: Path) -> list[str]:
    """Sorted POSIX paths (relative to ``data``) of the NepseAlpha raw files."""
    out = []
    for root, _, names in os.walk(data / "raw" / "nepsealpha"):
        out += [Path(root, n).relative_to(data).as_posix() for n in names if not _is_tmp(n)]
    return sorted(out)


def nepsealpha_push(s3, bucket: str, *, data: Path | None = None) -> bool:
    """Upload the NepseAlpha raw dir; False when the remote MD5 is already equal."""
    from botocore.exceptions import ClientError

    data = data or config.DATA_DIR
    rels = nepsealpha_files(data)
    if not rels:
        raise SystemExit("nepsealpha-push: no files under raw/nepsealpha")
    with tempfile.TemporaryDirectory(prefix="nepse_sync_") as tmp:
        path = Path(tmp) / "nepsealpha.tar.gz"
        md5 = build_bundle(data, rels, path)
        try:
            remote = s3.head_object(Bucket=bucket, Key=NEPSEALPHA_KEY)["ETag"].strip('"')
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") not in ("404", "NoSuchKey", "NotFound"):
                raise
            remote = None
        if remote == md5:
            print(f"nepsealpha-push: unchanged ({len(rels)} files), skipped", flush=True)
            return False
        s3.upload_file(str(path), bucket, NEPSEALPHA_KEY, Config=_single_part())
        etag = s3.head_object(Bucket=bucket, Key=NEPSEALPHA_KEY)["ETag"].strip('"')
        if etag != md5:
            raise RuntimeError(f"{NEPSEALPHA_KEY}: remote ETag {etag} != local MD5 {md5}")
        print(f"nepsealpha-push: {len(rels)} files, {path.stat().st_size / 1e6:.1f} MB", flush=True)
    return True


def nepsealpha_restore(s3, bucket: str, *, data: Path | None = None) -> int | None:
    """Extract ``state/nepsealpha.tar.gz`` into ``raw/nepsealpha``; None if absent."""
    from botocore.exceptions import ClientError

    data = data or config.DATA_DIR
    data.mkdir(parents=True, exist_ok=True)  # the staging dir shares its filesystem
    with tempfile.TemporaryDirectory(prefix=".nepsealpha_", dir=data) as tmp:
        path = Path(tmp) / "nepsealpha.tar.gz"
        try:
            s3.download_file(bucket, NEPSEALPHA_KEY, str(path))
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") not in ("404", "NoSuchKey", "NotFound"):
                raise
            print("nepsealpha: no object on B2, skipped", flush=True)
            return None
        names = extract_bundle(path, Path(tmp) / "x")
        for rel in names:
            target = data / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(Path(tmp) / "x" / rel, target)
    print(f"nepsealpha: restored {len(names)} files", flush=True)
    return len(names)


def run(cmd: str, args) -> None:
    s3, bucket = b2.client()
    s3 = Counted(s3)
    if cmd == "nepsealpha-push":
        nepsealpha_push(s3, bucket)
    elif cmd == "sync-up":
        sync_up(s3, bucket, init=args.init, force=args.force)
    elif args.floorsheet_month:
        split_month(s3, bucket, args.floorsheet_month,
                    dest=Path(args.dest) if args.dest else None, force=args.force)
    else:
        sync_down(s3, bucket, dest=Path(args.dest) if args.dest else None, force=args.force)
    print(f"b2 requests: {s3.requests}", file=sys.stderr, flush=True)
