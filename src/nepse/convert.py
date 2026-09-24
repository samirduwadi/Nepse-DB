"""One-file-at-a-time floorsheet conversion (STEP4H).

Per day: cast broker columns to VARCHAR, recover dealer rows rejected under
the old Int16 rule from local raws, and resolve symbols as traded through
symbol_history. Atomic per-file writes; re-running skips days already in the
new format with nothing to recover (idempotent, resumable).
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl

from nepse import config, schema, storage, symbols
from nepse.sources import chukul
from nepse.sources import sharehub as sharehub_mod
from nepse.sources import viking
from nepse.sources.chukul_merge import to_canonical as chukul_to_canonical
from nepse.sources.merolagani_floorsheet import raw_path as ml_raw_path
from nepse.sources.merolagani_floorsheet import to_canonical as ml_to_canonical
from nepse.sources.merge_raw import _sharehub_canonical


def _is_text_brokers(df: pl.DataFrame) -> bool:
    return df.schema.get("buyer_broker") == pl.String and df.schema.get("seller_broker") == pl.String


def dealer_missing_ids(key: str, present: set[str]) -> set[str]:
    """Contract ids rejected as null broker and still absent from clean."""
    rpath = config.REJECTS_DIR / "floorsheet" / f"{key}.parquet"
    if not rpath.exists():
        return set()
    rej = pl.read_parquet(rpath)
    if rej.is_empty() or "reason" not in rej.columns:
        return set()
    return set(
        rej.filter(pl.col("reason") == "null broker")
        .get_column("contract_id")
        .to_list()
    ) - present


def recover_rows(key: str, day: dt.date, wanted: set[str], ingested_at: dt.datetime) -> pl.DataFrame:
    """Dealer rows for ``wanted`` ids from every local raw; empty when none."""
    if not wanted:
        return schema.EMPTY_FLOORSHEET.clone()
    cands: list[pl.DataFrame] = []
    members = viking.day_members(config.VIKING_ZIP) if config.VIKING_ZIP.exists() else {}
    if key in members and (config.VIKING_START <= key <= config.VIKING_END
                           or key in config.VIKING_EXTRA_DAYS):
        _, vday = viking.load_viking_day(config.VIKING_ZIP, members[key], key, ingested_at)
        cands.append(vday)
    mlp = ml_raw_path(day)
    if mlp.exists():
        cands.append(ml_to_canonical(pl.read_parquet(mlp), day, ingested_at))
    cpath = Path(config.RAW_DIR) / chukul.SOURCE / chukul.TABLE / f"{key}.parquet"
    if cpath.exists():
        craw = pl.read_parquet(cpath)
        if not craw.is_empty():
            cands.append(chukul_to_canonical(craw, day, ingested_at))
    spath = Path(config.RAW_DIR) / sharehub_mod.SOURCE / sharehub_mod.TABLE / f"{key}.parquet"
    if spath.exists():
        sraw = pl.read_parquet(spath)
        if not sraw.is_empty():
            cands.append(_sharehub_canonical(spath, ingested_at))
    out = schema.EMPTY_FLOORSHEET.clone().with_columns(
        pl.col("quantity").cast(pl.Float64),
        pl.col("trade_time").cast(pl.Time),
    )
    for cand in cands:
        hit = cand.filter(pl.col("contract_id").is_in(wanted))
        if not hit.is_empty():
            hit = hit.with_columns(pl.col("quantity").cast(pl.Float64))
            out = pl.concat([out, hit], how="diagonal").unique(
                subset=["contract_id"], keep="first")
    if out.is_empty():
        return out
    return out.unique(subset=["contract_id"], keep="first")


def convert_day(
    key: str,
    ingested_at: dt.datetime,
    clean_dir: str | None = None,
    rejects_dir: str | None = None,
) -> dict:
    """Convert ONE clean day file. Never touches ingest_log."""
    if clean_dir is not None:
        config.CLEAN_DIR = Path(clean_dir)
    if rejects_dir is not None:
        config.REJECTS_DIR = Path(rejects_dir)
    try:
        pl.thread_pool_size(config.POLARS_MAX_THREADS)
    except Exception:  # pragma: no cover
        pass
    day = dt.date.fromisoformat(key)
    vpath = storage.clean_day_path("floorsheet", day.year, key)
    if not vpath.exists():
        return {"key": key, "converted": False, "reason": "no clean file",
                "dealer_added": 0, "symbols_fixed": 0}
    try:
        base = pl.read_parquet(vpath)
        if base.is_empty():
            return {"key": key, "converted": False, "reason": "empty file",
                    "dealer_added": 0, "symbols_fixed": 0}
        present = set(base.get_column("contract_id").to_list())
        missing = dealer_missing_ids(key, present)
        if _is_text_brokers(base) and not missing:
            return {"key": key, "converted": False, "reason": "already converted",
                    "dealer_added": 0, "symbols_fixed": 0}
        base = base.with_columns(
            schema.normalize_broker(pl.col("buyer_broker")).alias("buyer_broker"),
            schema.normalize_broker(pl.col("seller_broker")).alias("seller_broker"),
            pl.col("quantity").cast(pl.Float64).alias("quantity"),
            pl.col("trade_time").cast(pl.Time).alias("trade_time"),
            pl.col("rate").cast(pl.Decimal(12, 2)).alias("rate"),
            pl.col("amount").cast(pl.Decimal(18, 2)).alias("amount"),
        )
        added = recover_rows(key, day, missing, ingested_at)
        acc = pl.concat([base, added], how="diagonal").unique(
            subset=["contract_id"], keep="first") if not added.is_empty() else base
        before_syms = acc.get_column("symbol").to_list()
        acc = symbols.resolve_as_traded(acc)
        symbols_fixed = sum(1 for a, b in zip(before_syms, acc.get_column("symbol").to_list()) if a != b)
        acc = acc.select(schema.FLOORSHEET_COLUMNS)  # validate() casts to schema
        ok, bad = schema.validate_floorsheet(acc, day, check_id_date=True)
        _merge_rejects(key, ok, bad)
        storage.write_clean_day(ok, "floorsheet", day.year, key, pk=["contract_id"])
        landed = (set(added.get_column("contract_id").to_list()) & set(
            ok.get_column("contract_id").to_list())) if not added.is_empty() else set()
        return {"key": key, "converted": True, "reason": None,
                "dealer_added": len(landed), "symbols_fixed": symbols_fixed}
    except Exception as exc:  # noqa: BLE001 - one bad day must not kill the run
        return {"key": key, "converted": False, "reason": f"{type(exc).__name__}: {exc}",
                "dealer_added": 0, "symbols_fixed": 0}


def _merge_rejects(key: str, ok: pl.DataFrame, bad: pl.DataFrame) -> None:
    """Keep old rejects except rows now recovered; append newly bad rows."""
    rpath = config.REJECTS_DIR / "floorsheet" / f"{key}.parquet"
    kept = None
    if rpath.exists():
        old = pl.read_parquet(rpath)
        have = set(ok.get_column("contract_id").to_list()) if not ok.is_empty() else set()
        rebad = set(bad.get_column("contract_id").to_list()) if not bad.is_empty() else set()
        kept = old.filter(~pl.col("contract_id").is_in(have | rebad))
        if (kept is not None and not kept.is_empty()
                and {"buyer_broker", "seller_broker"} <= set(kept.columns)):
            kept = kept.with_columns(
                schema.normalize_broker(pl.col("buyer_broker")).alias("buyer_broker"),
                schema.normalize_broker(pl.col("seller_broker")).alias("seller_broker"),
                pl.col("quantity").cast(pl.Float64).alias("quantity"),
            )
    if bad.is_empty():
        if kept is not None:
            storage._atomic_write(kept, rpath)
        return
    merged = pl.concat([k for k in [kept, bad] if k is not None and not k.is_empty()],
                       how="diagonal")
    storage._atomic_write(merged, rpath)


def convert_brokers(ingested_at: dt.datetime) -> bool:
    """Cast brokers/broker_id to VARCHAR. Returns True when rewritten."""
    from nepse import storage as _storage

    p = config.CLEAN_DIR / "brokers" / "data.parquet"
    if not p.exists():
        return False
    df = pl.read_parquet(p)
    if df.schema.get("broker_id") == pl.String:
        return False
    df = df.with_columns(schema.normalize_broker(pl.col("broker_id")).alias("broker_id"))
    df = df.select(["broker_id", "name", "active", "ingested_at"]).cast(  # type: ignore[arg-type]
        schema.BROKERS_SCHEMA)
    _storage._atomic_write(df, p)
    return True
