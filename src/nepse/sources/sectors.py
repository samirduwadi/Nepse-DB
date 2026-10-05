"""sectors table + symbol->sector map from nepalstock (STEP7B).

Table ``data/clean/sectors/data.parquet``: one row per official sector
(nepalstock id 37..52) plus the four extra trading classes that nepalstock
has no sector row for (mutual fund, debenture, promoter share, preference
share), which get stable ids >= 900. Only mutual fund has a sub-index
(MUTUAL); the other three have no sub-index.

Raw cache under ``data/raw/nepalstock/`` (refetched each run except the
per-security profiles, which are fetched once and reused):

- ``sector.json``, ``company_list.json``, ``index_sharehub.json``
- ``security/<id>.json`` pulled via ``/api/nots/security/{id}`` only for
  symbols missing from ``/api/nots/company/list`` (about 290 ids, 1 s apart)

``symbol_sector_id_map()`` reads the raw caches (no network) so
``fundamentals_clean`` can fill ``companies.sector_id`` in CI too.

    uv run python -m nepse.sources.sectors
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import time
from pathlib import Path

import httpx
import polars as pl

from nepse import config, storage
from nepse.sources.holidays import NepalstockClient

TABLE_DIRNAME = "sectors"
DELAY = 1.0
SH_INDEX_URL = "https://sharehubnepal.com/data/api/v1/index"
_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")

SECTORS_SCHEMA: dict[str, pl.DataType] = {
    "sector_id": pl.Int64,
    "name": pl.String,
    "regulator": pl.String,
    "is_issuer_sector": pl.Boolean,
    "sub_index_name": pl.String,
    "nepse_index_id": pl.Int64,
    "sharehub_index_id": pl.Int64,
    "ingested_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

# Official issuer sectors: nepalstock id, name (as in /api/nots/sector),
# regulator, sub-index name, nepalstock index id, sharehub index id.
ISSUER_SECTORS = [
    (37, "Commercial Banks", "BANKING", 51, 5),
    (38, "Manufacturing And Processing", "MANUFACTURE", 56, 10),
    (39, "Hotels And Tourism", "HOTELS", 52, 6),
    (40, "Others", "OTHERS", 53, 7),
    (41, "Hydro Power", "HYDROPOWER", 54, 8),
    (42, "Tradings", "TRADING", 61, 13),
    (43, "Non Life Insurance", "NONLIFEINSU", 59, 11),
    (44, "Development Banks", "DEVBANK", 55, 9),
    (45, "Finance", "FINANCE", 60, 12),
    (49, "Microfinance", "MICROFINANCE", 64, 14),
    (50, "Life Insurance", "LIFEINSU", 65, 15),
    (52, "Investment", "INVESTMENT", 67, 17),
]

# Extra trading classes without an issuer sector row: stable ids >= 900.
EXTRA_CLASSES = [
    (900, "Mutual Fund", "MUTUAL", 66, 16),
    (901, "Corporate Debenture", None, None, None),
    (902, "Promoter Share", None, None, None),
    (903, "Preference Share", None, None, None),
]

# Our messy companies.sector values -> official sector id (per STEP7A survey).
OUR_SECTOR_TO_ID = {
    "Commercial Banks": 37,
    "Development Bank Limited": 44,
    "Development Banks": 44,
    "Finance": 45,
    "Hotels And Tourism": 39,
    "Hydro Power": 41,
    "Investment": 52,
    "Life Insurance": 50,
    "Manufacturing And Processing": 38,
    "Microfinance": 49,
    "Non-Life Insurance": 43,
    "Others": 40,
    "Tradings": 42,
}

_CLASS_BY_SECTOR_TEXT = {
    "Mutual Fund": "mutual_fund",
    "Corporate Debenture": "debenture",
    "CORPDEBEN": "debenture",
    "Promotor Share": "promoter_share",
    "PROMOTSHARE": "promoter_share",
    "Preferred Stock": "preference_share",
}
_CLASS_BY_INSTRUMENT = {
    "mutual funds": "mutual_fund",
    "non-convertible debentures": "debenture",
    "preference shares": "preference_share",
}

SECURITY_CLASSES = ("equity", "promoter_share", "mutual_fund", "debenture",
                    "preference_share")


def table_path() -> Path:
    return Path(config.CLEAN_DIR) / TABLE_DIRNAME / "data.parquet"


def raw_dir() -> Path:
    return Path(config.RAW_DIR) / "nepalstock"


def security_class(sector: str | None, instrument_type: str | None) -> str:
    """Map our raw sector text / instrument_type to the five classes."""
    cls = _CLASS_BY_SECTOR_TEXT.get((sector or "").strip())
    if cls:
        return cls
    cls = _CLASS_BY_INSTRUMENT.get((instrument_type or "").strip().lower())
    return cls or "equity"


def read_table() -> pl.DataFrame:
    path = table_path()
    if not path.exists():
        return pl.DataFrame(schema=SECTORS_SCHEMA)
    return pl.read_parquet(path)


# ------------------------------------------------------------- raw cache

def _cache(name: str) -> Path:
    return raw_dir() / name


def _read_json(path: Path):
    if path.exists():
        return json.loads(path.read_text())
    return None


def fetch(client: NepalstockClient | None = None,
          cache_dir: Path | None = None) -> dict:
    """Refresh the raw caches; cached per-security profiles are kept.

    Returns stats. Writes ``sector.json``, ``company_list.json``,
    ``index_sharehub.json`` and ``security/<id>.json`` under
    ``data/raw/nepalstock/``.
    """
    cache_dir = cache_dir or raw_dir()
    cache_dir.mkdir(parents=True, exist_ok=True)
    own = client is None
    client = client or NepalstockClient()
    try:
        sector_payload = client.get_json("/api/nots/sector")
        (cache_dir / "sector.json").write_text(json.dumps(sector_payload))
        companies = client.get_json("/api/nots/company/list")
        (cache_dir / "company_list.json").write_text(json.dumps(companies))
        security_all = client.get_json("/api/nots/security", {"nonDelisted": "false"})
        (cache_dir / "security_all.json").write_text(json.dumps(security_all))

        covered = {r.get("symbol") for r in companies if isinstance(r, dict)}
        wanted = _security_fetch_queue(covered, security_all)
        sec_dir = cache_dir / "security"
        sec_dir.mkdir(exist_ok=True)
        fetched, reused, failed = 0, 0, 0
        for sid in sorted(wanted):
            path = sec_dir / f"{sid}.json"
            if path.exists():
                reused += 1
                continue
            try:
                payload = client.get_json(f"/api/nots/security/{sid}")
                path.write_text(json.dumps(payload))
                fetched += 1
            except Exception as exc:  # a missing id must not abort the fill
                failed += 1
                print(f"security/{sid}: {type(exc).__name__}: {exc}", flush=True)
        index = _fetch_sharehub_index()
        (cache_dir / "index_sharehub.json").write_text(json.dumps(index))
        return {"sector_rows": len(_sector_rows_of(sector_payload)),
                "company_list": len(companies), "security_fetched": fetched,
                "security_reused": reused, "security_failed": failed,
                "sharehub_indices": len(index)}
    finally:
        if own:
            client.close()


def _security_fetch_queue(company_list_symbols: set[str],
                          security_all) -> list[int]:
    """ids we must ask ``/security/{id}`` about: non-equity classes whose
    issuer sector is not already in ``company/list`` (mostly promoter rows)."""
    rows = security_all if isinstance(security_all, list) else []
    by_symbol: dict[str, list[dict]] = {}
    for r in rows:
        if isinstance(r, dict) and r.get("symbol"):
            by_symbol.setdefault(r["symbol"], []).append(r)
    wanted: set[int] = set()
    path = Path(config.CLEAN_DIR) / "companies" / "data.parquet"
    if path.exists():
        df = pl.read_parquet(
            path, columns=["symbol", "sector", "instrument_type",
                           "nepse_security_id"])
        for r in df.iter_rows(named=True):
            if security_class(r["sector"], r["instrument_type"]) == "equity":
                continue  # issuer sector == our mapped text sector (survey)
            if r["symbol"] in company_list_symbols:
                continue  # company/list carries the issuer sector
            sid = r["nepse_security_id"]
            if sid is None and by_symbol.get(r["symbol"]):
                sid = by_symbol[r["symbol"]][0].get("id")
            if sid is not None:
                wanted.add(int(sid))
    return sorted(wanted)


def _fetch_sharehub_index() -> list[dict]:
    out: list[dict] = []
    try:
        http = httpx.Client(timeout=30.0, headers={"User-Agent": _UA})
        try:
            for page in (1, 2):
                http.headers.update({"User-Agent": _UA})
                r = http.get(SH_INDEX_URL, params={"page": str(page)})
                r.raise_for_status()
                content = r.json()["data"]["content"]
                out.extend(content)
                if len(out) >= r.json()["data"].get("totalItems", 0):
                    break
                time.sleep(DELAY)
        finally:
            http.close()
    except Exception as exc:  # the static fallback table covers us
        print(f"sharehub index list failed (using static ids): {exc}", flush=True)
        return []
    return out


# ------------------------------------------------------- symbol -> sector

def _sector_rows_of(payload) -> list[dict]:
    if isinstance(payload, dict):
        rows = payload.get("sectors") or []
    else:
        rows = payload or []
    return [r for r in rows if isinstance(r, dict)]


def sector_name_to_id() -> dict[str, int]:
    rows = _sector_rows_of(_read_json(_cache("sector.json")) or {"sectors": []})
    return {r["sectorDescription"]: int(r["id"]) for r in rows
            if r.get("sectorDescription") and r.get("id") is not None}


def symbol_sector_name_map(cache_dir: Path | None = None) -> dict[str, str]:
    """symbol -> nepalstock sector name (issuer sector), from the caches."""
    cache_dir = cache_dir or raw_dir()
    out: dict[str, str] = {}
    for p in _read_json(cache_dir / "company_list.json") or []:
        if isinstance(p, dict) and p.get("symbol") and p.get("sectorName"):
            out[p["symbol"]] = p["sectorName"]
    sec_dir = cache_dir / "security"
    if sec_dir.exists():
        for f in sorted(sec_dir.glob("*.json")):
            try:
                payload = json.loads(f.read_text())
            except json.JSONDecodeError:
                continue
            data = payload.get("securityData") if isinstance(payload, dict) else None
            if isinstance(data, dict) and data.get("symbol") and data.get("sector"):
                out.setdefault(data["symbol"], data["sector"])
    return out


def symbol_sector_id_map(cache_dir: Path | None = None) -> dict[str, int]:
    names = sector_name_to_id()
    return {sym: names[name] for sym, name in symbol_sector_name_map(cache_dir).items()
            if name in names}


def sector_id_of(symbol: str, sector_text: str | None,
                 sym_map: dict[str, int]) -> int | None:
    """nepalstock issuer sector id for a symbol; falls back to our text map."""
    got = sym_map.get(symbol)
    if got is not None:
        return got
    return OUR_SECTOR_TO_ID.get((sector_text or "").strip())


# -------------------------------------------------------------- table

def build_sectors(now: dt.datetime | None = None) -> pl.DataFrame:
    now = now or dt.datetime.now(dt.timezone.utc)
    by_npe_id = _sharehub_by_nepse_id(raw_dir() / "index_sharehub.json")
    rows = []
    for sid, name, sub, npe_id, sh_id in ISSUER_SECTORS:
        sh = by_npe_id.get(npe_id)
        rows.append({"sector_id": sid, "name": name, "regulator": None,
                     "is_issuer_sector": True, "sub_index_name": sub,
                     "nepse_index_id": npe_id,
                     "sharehub_index_id": (sh or {}).get("id", sh_id),
                     "ingested_at": now})
    for sid, name, sub, npe_id, sh_id in EXTRA_CLASSES:
        sh = by_npe_id.get(npe_id) if npe_id is not None else None
        rows.append({"sector_id": sid, "name": name, "regulator": None,
                     "is_issuer_sector": False, "sub_index_name": sub,
                     "nepse_index_id": npe_id,
                     "sharehub_index_id": (sh or {}).get("id", sh_id),
                     "ingested_at": now})
    by_id = sector_name_to_id()
    for r in rows:
        cache_id = by_id.get(r["name"])
        if cache_id is not None:
            assert cache_id == r["sector_id"], (cache_id, r)
    for r in rows:
        cache_reg = _regulator_of(r["name"])
        if cache_reg is not None:
            r["regulator"] = cache_reg
    return pl.DataFrame(rows, schema=SECTORS_SCHEMA).sort("sector_id")


def _regulator_of(name: str) -> str | None:
    for r in _sector_rows_of(_read_json(_cache("sector.json")) or {}):
        if r.get("sectorDescription") == name:
            return r.get("regulatoryBody")
    return None


def _sharehub_by_nepse_id(path: Path) -> dict[int, dict]:
    out: dict[int, dict] = {}
    for r in _read_json(path) or []:
        if isinstance(r, dict) and r.get("nepseIndexId") is not None:
            out[int(r["nepseIndexId"])] = r
    return out


def run() -> dict:
    stats = fetch()
    df = build_sectors()
    storage._atomic_write(df, table_path())
    stats["rows"] = df.height
    return stats


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="nepse.sources.sectors")
    p.add_argument("--no-fetch", action="store_true",
                   help="rebuild the table from the caches only")
    args = p.parse_args(argv)
    stats = fetch() if not args.no_fetch else {}
    df = build_sectors()
    storage._atomic_write(df, table_path())
    print(json.dumps({**stats, "rows": df.height}, indent=1))


if __name__ == "__main__":
    main()
