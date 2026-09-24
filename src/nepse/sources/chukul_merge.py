"""Chukul + viking303 floorsheet merge (STEP4D).

Range 2022-01-25 -> 2023-12-31. One day per unit of work, resumable:

- Only days whose Chukul manifest status is ``done`` or ``empty``.
- Union on contract_id: Chukul wins value mismatches, viking-only IDs are
  kept (e.g. the 57 NBF3 trades on 2022-01-25 Chukul missed).
- Clean day written atomically with ``source='chukul+viking303'`` (or
  ``chukul`` when viking had nothing). Validation matches the other sources;
  rejects go to ``data/rejects/``.
- Log: rows_expected = Merolagani N, rows_fetched = merged rows, done when
  rows >= N. Days already merged are skipped unless Chukul was re-downloaded
  since (manifest fetched_at > log fetched_at).

Only the main process appends ingest_log; pool workers never write the log.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl

from nepse import config, ingest_log, schema, storage
from nepse.sources import chukul
from nepse.sources.merolagani_counts import expected_for
from nepse.sources.merolagani_floorsheet import COMPARE_COLS
from nepse.sources.viking import _clean_num

MERGED_SOURCE = "chukul+viking303"
CHUKUL_SOURCE = "chukul"
MERGED_SOURCES = (MERGED_SOURCE, CHUKUL_SOURCE)

CHUKUL_START = "2022-01-25"
CHUKUL_END = "2023-12-31"


def to_canonical(raw: pl.DataFrame, day: dt.date, ingested_at: dt.datetime) -> pl.DataFrame:
    """Map source-shaped Chukul rows to canonical floorsheet.

    Buyer/seller are broker-id strings (same as viking/Merolagani); trade
    time is null (Chukul has none). Quantity stays Float64 pre-validation so
    fractional quantities are rejected, never rounded.
    """
    return raw.with_columns(
        _clean_num(pl.col("transaction")).alias("contract_id"),
        pl.lit(day).alias("trade_date"),
        pl.lit(None, dtype=pl.Time).alias("trade_time"),
        pl.col("symbol").cast(pl.String).str.strip_chars().str.to_uppercase().alias("symbol"),
        _clean_num(pl.col("buyer")).cast(pl.Int16, strict=False).alias("buyer_broker"),
        _clean_num(pl.col("seller")).cast(pl.Int16, strict=False).alias("seller_broker"),
        pl.col("quantity").cast(pl.Float64, strict=False).alias("quantity"),
        pl.col("rate").cast(pl.Decimal(12, 2), strict=False).alias("rate"),
        pl.col("amount").cast(pl.Decimal(18, 2), strict=False).alias("amount"),
        pl.lit(CHUKUL_SOURCE).alias("source"),
        pl.lit(ingested_at).alias("ingested_at"),
    ).select(schema.FLOORSHEET_COLUMNS)


def merge_days(
    viking_ok: pl.DataFrame, ch_day: pl.DataFrame, ingested_at: dt.datetime
) -> tuple[pl.DataFrame, int, int]:
    """Union viking-clean and Chukul-canonical rows on contract_id.

    Chukul wins value mismatches. Returns (merged, mismatch count,
    viking-only count kept).
    """
    vids = set(viking_ok.get_column("contract_id").to_list()) if not viking_ok.is_empty() else set()
    cids = set(ch_day.get_column("contract_id").to_list()) if not ch_day.is_empty() else set()
    new_ch = ch_day.filter(~pl.col("contract_id").is_in(vids)) if vids else ch_day
    viking_only = viking_ok.filter(~pl.col("contract_id").is_in(cids)) if cids else viking_ok
    overlap = ch_day.filter(pl.col("contract_id").is_in(vids)) if vids else ch_day.clear()
    vover = viking_ok.filter(pl.col("contract_id").is_in(cids)) if cids else viking_ok.clear()
    mismatches = 0
    if not overlap.is_empty() and not vover.is_empty():
        both = vover.select(["contract_id"] + COMPARE_COLS).join(
            overlap.select(["contract_id"] + COMPARE_COLS),
            on="contract_id",
            suffix="_ch",
        )
        for col in COMPARE_COLS:
            both = both.with_columns(
                (
                    (pl.col(col) != pl.col(f"{col}_ch"))
                    | (pl.col(col).is_null() != pl.col(f"{col}_ch").is_null())
                ).alias(f"_d_{col}")
            )
        mismatches = both.filter(
            pl.any_horizontal([pl.col(f"_d_{c}") for c in COMPARE_COLS])
        ).height
    source = MERGED_SOURCE if not viking_ok.is_empty() else CHUKUL_SOURCE
    # Chukul wins: every Chukul row is kept, plus viking-only IDs.
    merged = pl.concat(
        [
            viking_only.with_columns(pl.col("quantity").cast(pl.Float64)),
            ch_day.with_columns(pl.col("quantity").cast(pl.Float64)),
        ],
        how="diagonal",
    )
    if merged.is_empty():
        merged = schema.EMPTY_FLOORSHEET.clone()
    merged = merged.with_columns(
        pl.lit(source).alias("source"), pl.lit(ingested_at).alias("ingested_at")
    ).select(schema.FLOORSHEET_COLUMNS)
    return merged, mismatches, viking_only.height


def read_chukul_raw(day: dt.date) -> pl.DataFrame | None:
    """One Chukul raw day file, or None when not yet downloaded."""
    path = Path(config.RAW_DIR) / chukul.SOURCE / chukul.TABLE / f"{day.isoformat()}.parquet"
    return pl.read_parquet(path) if path.exists() else None


def merge_candidates(from_date: str | None = None, to_date: str | None = None) -> list[dict]:
    """Manifest done/empty days in range needing a merge (resumable).

    Skips days already merged unless Chukul was re-downloaded since the merge
    (manifest fetched_at newer than the merge log row).
    """
    manifest = chukul.read_manifest()
    if manifest.is_empty():
        return []
    manifest = manifest.filter(pl.col("status").is_in(["done", "empty"]))
    if from_date:
        manifest = manifest.filter(pl.col("date") >= from_date)
    if to_date:
        manifest = manifest.filter(pl.col("date") <= to_date)
    if manifest.is_empty():
        return []
    logged: dict[str, dict] = {}
    for src in MERGED_SOURCES:
        for key, row in ingest_log.latest_by_key(src, "floorsheet").items():
            if key not in logged or row["fetched_at"] > logged[key]["fetched_at"]:
                logged[key] = row
    counts = expected_for()
    out = []
    for row in manifest.sort("date").to_dicts():
        key = row["date"]
        prev = logged.get(key)
        if prev is not None and row["fetched_at"] <= prev["fetched_at"]:
            continue  # already merged, chukul unchanged since
        day = dt.date.fromisoformat(key)
        out.append(
            {
                "key": key,
                "day": day,
                "manifest_status": row["status"],
                "manifest_fetched_at": row["fetched_at"],
                "n_expected": counts.get(day),
            }
        )
    return out


def merge_one(
    key: str,
    n_expected: int | None,
    manifest_status: str,
    ingested_at: dt.datetime,
    clean_dir: str | None = None,
    rejects_dir: str | None = None,
) -> dict:
    """Merge ONE day. Never touches ingest_log; returns a result dict."""
    if clean_dir is not None:
        config.CLEAN_DIR = Path(clean_dir)
    if rejects_dir is not None:
        config.REJECTS_DIR = Path(rejects_dir)
    try:
        pl.thread_pool_size(config.POLARS_MAX_THREADS)
    except Exception:  # pragma: no cover
        pass
    day = dt.date.fromisoformat(key)
    try:
        raw = read_chukul_raw(day)
        raw_n = raw.height if raw is not None else 0
        vpath = storage.clean_day_path("floorsheet", day.year, key)
        vok = pl.read_parquet(vpath) if vpath.exists() else schema.EMPTY_FLOORSHEET.clone()
        if raw is None or raw_n == 0:
            # Chukul empty (or file missing): keep viking, or nothing.
            if vok.is_empty():
                return {"key": key, "failed": False, "skipped": True, "reason": "both empty",
                        "n_ok": 0, "n_bad": 0, "n_exp": n_expected, "mism": 0,
                        "viking_only": 0, "source": None, "error": None}
            return {"key": key, "failed": False, "skipped": False,
                    "reason": "chukul empty, kept viking303",
                    "n_ok": vok.height, "n_bad": 0, "n_exp": n_expected, "mism": 0,
                    "viking_only": vok.height, "source": MERGED_SOURCE,
                    "error": "chukul empty, kept viking303"}
        ch_day = to_canonical(raw, day, ingested_at)
        merged, mism, viking_only = merge_days(vok, ch_day, ingested_at)
        ok, bad = schema.validate_floorsheet(merged, day, check_id_date=True)
        storage.write_rejects(bad, "floorsheet", key)
        storage.write_clean_day(ok, "floorsheet", day.year, key, pk=["contract_id"])
        source = MERGED_SOURCE if not vok.is_empty() else CHUKUL_SOURCE
        return {"key": key, "failed": False, "skipped": False, "reason": None,
                "n_ok": ok.height, "n_bad": bad.height, "n_exp": n_expected,
                "mism": mism, "viking_only": viking_only, "source": source,
                "error": None}
    except Exception as exc:  # noqa: BLE001 - one bad day must not kill the run
        return {"key": key, "failed": True, "skipped": False, "reason": None,
                "n_ok": 0, "n_bad": 0, "n_exp": n_expected, "mism": 0,
                "viking_only": 0, "source": None,
                "error": f"{type(exc).__name__}: {exc}"}
