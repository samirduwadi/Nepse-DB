"""yonepse static-JSON downloader (raw fundamentals; STEP6A).

Pulls the static yonepse data files from GitHub at a **pinned commit SHA**
and stores them untouched under ``data/raw/yonepse/<YYYY-MM-DD>/<file>.json``,
so every run keeps a dated snapshot history. Raw only: never touches
``data/clean/`` or ingest_log.

    uv run python -m nepse.sources.yonepse

Also owns the shared symbol universe: every active yonepse profile symbol
plus every distinct symbol in our floorsheet.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "2")

import httpx  # noqa: E402
import polars as pl  # noqa: E402

from nepse import config  # noqa: E402
from nepse.sources import _prices_common as pc  # noqa: E402

REPO = "Shubhamnpk/yonepse"
API = "https://api.github.com/repos/Shubhamnpk/yonepse"
RAW = "https://raw.githubusercontent.com/Shubhamnpk/yonepse"
SOURCE = "yonepse"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"

# The fundamentals corpus (STEP6A) plus the IPO files and the security master
# (symbols incl. delisted/merged) found in the repo tree. No rights file.
FILES = [
    "data/company/financials.json",
    "data/company/profiles.json",
    "data/company/metadata.json",
    "data/company/run_metadata.json",
    "data/dividend/history.json",
    "data/dividend/meta.json",
    "data/ipo/old.json",
    "data/ipo/upcoming.json",
    "data/other/securities.json",
]

MANIFEST_SCHEMA = pc.manifest_schema({"commit_sha": pl.String})


def _client() -> httpx.Client:
    return httpx.Client(timeout=120.0, follow_redirects=True,
                        headers={"User-Agent": UA, "accept": "application/json"})


def head_sha(client: httpx.Client, ref: str = "main") -> str:
    resp = client.get(f"{API}/commits/{ref}", timeout=60.0)
    resp.raise_for_status()
    return resp.json()["sha"]


def raw_url(path: str, sha: str) -> str:
    return f"{RAW}/{sha}/{path}"


def snapshot_dir(fetch_date: str) -> Path:
    return Path(config.RAW_DIR) / SOURCE / fetch_date


def local_name(path: str) -> str:
    """Flatten data/company/financials.json -> company__financials.json."""
    return path.split("data/", 1)[-1].replace("/", "__")


def store_file(fetch_date: str, name: str, body: bytes) -> str:
    d = snapshot_dir(fetch_date)
    d.mkdir(parents=True, exist_ok=True)
    path = d / name
    tmp = str(path) + ".tmp"
    with open(tmp, "wb") as fh:
        fh.write(body)
    os.replace(tmp, path)
    return str(path)


def active_profile_symbols(path: Path) -> set[str]:
    """Symbols with status 'A' from a stored profiles.json (id/symbol rows)."""
    try:
        payload = json.loads(path.read_text())
    except Exception:  # noqa: BLE001
        return set()
    return profile_symbols(payload)


def profile_symbols(payload) -> set[str]:
    """Active ('A') symbols from profiles.json.

    Handles both upstream shapes: list-of-dicts (current) and the older
    ``{columns, rows}`` table form (kept for older snapshots).
    """
    if isinstance(payload, list):
        return {r["symbol"] for r in payload
                if isinstance(r, dict) and r.get("status") == "A" and r.get("symbol")}
    cols = payload.get("columns", [])
    if "symbol" not in cols or "status" not in cols:
        return set()
    si, ti = cols.index("symbol"), cols.index("status")
    return {r[si] for r in payload.get("rows", []) if r[ti] == "A"}


def dividend_rows(payload, profile_payload=None) -> list[dict]:
    """Dividend/bonus records joined to symbols.

    The live ``history.json`` keys records by **index into its own
    ``symbols`` list** (verified 2026-09-24), not by profiles.id; a symbol
    string or a profiles.id is also accepted for older snapshots.
    """
    lookup: dict[object, str] = {}
    if isinstance(payload, dict):
        names = payload.get("symbols")
        if isinstance(names, list):
            lookup = {i: s for i, s in enumerate(names)}
        id2sym = profile_id_map(profile_payload)
    else:
        id2sym = profile_id_map(profile_payload)
    out = []
    if isinstance(payload, dict) and "records" in payload:
        dcols = payload["columns"]
        for rec in payload["records"]:
            row = dict(zip(dcols, rec))
            key = row.get("symbol")
            row["symbol"] = lookup.get(key) or id2sym.get(key) or key
            out.append(row)
    elif isinstance(payload, list):
        out = list(payload)
    return out


def profile_id_map(profile_payload) -> dict[object, str]:
    if isinstance(profile_payload, list):
        return {r.get("id"): r.get("symbol") for r in profile_payload
                if isinstance(r, dict)}
    if isinstance(profile_payload, dict):
        cols = profile_payload.get("columns", [])
        if "id" in cols and "symbol" in cols:
            ii, si = cols.index("id"), cols.index("symbol")
            return {r[ii]: r[si] for r in profile_payload.get("rows", [])}
    return {}


def bonus_events(rows: list[dict], min_bonus: float = 0.0) -> list[dict]:
    """Dividend rows carrying a bonus % above ``min_bonus`` (with book close)."""
    out = []
    for r in rows:
        try:
            b = float(r.get("bonus") or 0)
        except (TypeError, ValueError):
            continue
        if b > min_bonus:
            out.append(r)
    return sorted(out, key=lambda x: str(x.get("bookclose") or x.get("announce") or ""))


def symbol_universe(fetch_date: str | None = None) -> list[str]:
    """Active yonepse symbols + every distinct floorsheet symbol (read-only)."""
    syms = set(pc.floorsheet_symbols())
    fd = fetch_date or dt.date.today().isoformat()
    snap = snapshot_dir(fd) / "company__profiles.json"
    if snap.exists():
        syms |= active_profile_symbols(snap)
    return sorted(syms)


def run(fetch_date: str | None = None, sha: str | None = None,
        client_factory=_client) -> dict:
    fd = fetch_date or dt.date.today().isoformat()
    client = client_factory()
    sha_used = sha
    results = {"done": 0, "empty": 0, "failed": 0}
    try:
        if sha_used is None:
            sha_used = head_sha(client)
        print(f"yonepse: sha={sha_used} date={fd}", flush=True)
        for path in FILES:
            name = local_name(path)
            try:
                resp = client.get(raw_url(path, sha_used), timeout=120.0)
                if resp.status_code == 404:
                    results["empty"] += 1
                    status, err, rows = "empty", None, 0
                else:
                    resp.raise_for_status()
                    rows = store_file(fd, name, resp.content)
                    status, err = "done", None
                    results["done"] += 1
                    print(f"  {path}: {len(resp.content)} bytes -> {rows}", flush=True)
            except Exception as exc:  # noqa: BLE001
                status, err = "failed", f"{type(exc).__name__}: {exc}"
                results["failed"] += 1
                print(f"  {path}: FAILED ({err})", flush=True)
            pc.append_manifest(
                SOURCE,
                {"symbol": name, "rows": 0, "first_date": None, "last_date": None,
                 "status": status, "error": err, "commit_sha": sha_used,
                 "fetched_at": pc.utcnow()},
                MANIFEST_SCHEMA)
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass
    print(f"yonepse done: {results}", flush=True)
    return {"stats": results, "sha": sha_used, "date": fd}


if __name__ == "__main__":
    p = argparse.ArgumentParser(prog="nepse.sources.yonepse")
    p.add_argument("--date", default=None, help="snapshot date (default: today)")
    p.add_argument("--sha", default=None, help="pin a commit SHA (default: main HEAD)")
    a = p.parse_args()
    run(a.date, a.sha)
