"""2024 replace-not-union merge (STEP4K).

HF 2024 clean days use HF's own ids as contract_id, not NEPSE's, so a union
on contract_id would double-count. Per day, instead, pick the candidate with
real 16-digit IDs that is complete: ShareHub, then nepsetrading, else keep HF.
A winner must first contain HF's full (symbol, buyer, seller, qty, rate,
amount) multiset. Dealer-broker and symbol-as-traded rules match 4H.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl

from nepse import config, ingest_log, schema, storage, symbols
from nepse.sources import sharehub as sharehub_mod
from nepse.sources.merge_raw import _sharehub_canonical

NT_SOURCE = "nepsetrading"
NT_TABLE = "floorsheet"
SH_SOURCE = sharehub_mod.SOURCE

VALUE_COLS = ["symbol", "buyer_broker", "seller_broker", "quantity", "rate", "amount"]

KEPT_NOTE = "kept hf"
REPLACED_NOTE = "replaced hf_urekmazino69"
OWNER_NOTE = "owner: HF value-duplicates"


def nt_manifest() -> pl.DataFrame:
    path = Path(config.RAW_DIR) / NT_SOURCE / "manifest.parquet"
    if not path.exists():
        return pl.DataFrame(schema=sharehub_mod.MANIFEST_SCHEMA)
    return pl.read_parquet(path)


def to_canonical_nt(day: dt.date, ingested_at: dt.datetime) -> pl.DataFrame | None:
    """Nepsetrading raw (real NEPSE ids + time) to canonical floorsheet."""
    path = Path(config.RAW_DIR) / NT_SOURCE / NT_TABLE / f"{day.isoformat()}.parquet"
    if not path.exists():
        return None
    raw = pl.read_parquet(path)
    if raw.is_empty():
        return schema.EMPTY_FLOORSHEET.clone()
    return raw.with_columns(
        pl.col("contract").cast(pl.String).alias("contract_id"),
        pl.lit(day).alias("trade_date"),
        # ts wall clock kept as local trade_time (same convention as AKT8).
        pl.col("ts").dt.replace_time_zone(None).dt.time().alias("trade_time"),
        pl.col("symbol").cast(pl.String).str.strip_chars().str.to_uppercase().alias("symbol"),
        schema.normalize_broker(pl.col("buyer")).alias("buyer_broker"),
        schema.normalize_broker(pl.col("seller")).alias("seller_broker"),
        pl.col("qty").cast(pl.Float64).alias("quantity"),
        pl.col("rate").cast(pl.Decimal(12, 2), strict=False).alias("rate"),
        pl.col("amt").cast(pl.Decimal(18, 2), strict=False).alias("amount"),
        pl.lit(NT_SOURCE).alias("source"),
        pl.lit(ingested_at).alias("ingested_at"),
    ).select(schema.FLOORSHEET_COLUMNS)


def _manifest_row(manifest: pl.DataFrame, key: str) -> dict | None:
    if manifest.is_empty():
        return None
    rows = manifest.filter(pl.col("date") == key).to_dicts()
    return rows[0] if rows else None


def content_check(winner: pl.DataFrame, hf: pl.DataFrame) -> tuple[bool, int, int]:
    """True when HF's value multiset is fully contained in the winner.

    Returns (contained, hf_distinct_tuples, missing_rows).
    """
    if hf.is_empty():
        return True, 0, 0
    h = hf.group_by(VALUE_COLS).len()
    w = winner.group_by(VALUE_COLS).len() if not winner.is_empty() else h.clear()
    both = h.join(w, on=VALUE_COLS, how="left", suffix="_w").with_columns(
        pl.col("len_w").fill_null(0))
    missing = both.select(((pl.col("len") - pl.col("len_w")).clip(0)).sum()).item()
    return missing == 0, h.height, int(missing)


def latest_decision(key: str) -> dict | None:
    """Latest replace-2024 decision log row for a day, if any."""
    log = ingest_log.read_all()
    if log.is_empty():
        return None
    sub = log.filter(
        (pl.col("table_name") == "floorsheet")
        & (pl.col("partition_key") == key)
        & (pl.col("error").str.starts_with(KEPT_NOTE) | pl.col("error").str.starts_with(REPLACED_NOTE))
    )
    if sub.is_empty():
        return None
    return sub.sort("fetched_at").to_dicts()[-1]


def candidates(
    from_date: str | None = None,
    to_date: str | None = None,
    force: set[str] | None = None,
) -> list[dict]:
    """2024 HF days needing a decision (resumable via decision log).

    ``force`` dates are always included (owner override of a kept decision).
    """
    sh_manifest = sharehub_mod.read_manifest()
    nt_manifest_df = nt_manifest()
    dates: set[str] = set()
    for m in (sh_manifest, nt_manifest_df):
        if not m.is_empty():
            sub = m.filter(pl.col("status") == "done")
            if from_date:
                sub = sub.filter(pl.col("date") >= from_date)
            if to_date:
                sub = sub.filter(pl.col("date") <= to_date)
            dates.update(sub.get_column("date").to_list())
    # Plus HF clean days in range (for keep decisions on short winners).
    for f in sorted((config.CLEAN_DIR / "floorsheet").glob("year=2024/*.parquet")):
        if from_date and f.stem < from_date:
            continue
        if to_date and f.stem > to_date:
            continue
        dates.add(f.stem)
    out = []
    for key in sorted(dates):
        if not key.startswith("2024-"):
            continue
        day = dt.date.fromisoformat(key)
        vpath = storage.clean_day_path("floorsheet", 2024, key)
        if not vpath.exists():
            continue
        label = pl.scan_parquet(vpath).select("source").collect().get_column("source").unique().to_list()
        if any(s in (SH_SOURCE, NT_SOURCE) for s in label):
            prev = latest_decision(key)
            sh_row = _manifest_row(sh_manifest, key)
            nt_row = _manifest_row(nt_manifest_df, key)
            newest = max([r["fetched_at"] for r in (sh_row, nt_row) if r],
                         default=None)
            if prev is not None and (newest is None or prev["fetched_at"] >= newest):
                continue  # already replaced, nothing new
        else:
            prev = latest_decision(key)
            if prev is not None and prev["error"].startswith(KEPT_NOTE):
                sh_row = _manifest_row(sh_manifest, key)
                nt_row = _manifest_row(nt_manifest_df, key)
                newest = max([r["fetched_at"] for r in (sh_row, nt_row) if r],
                             default=None)
                if newest is None or prev["fetched_at"] >= newest:
                    if not (force and key in force):
                        continue  # kept before, nothing new
        out.append({"key": key, "day": day})
    return out


def replace_one(
    key: str,
    ingested_at: dt.datetime,
    clean_dir: str | None = None,
    rejects_dir: str | None = None,
    force: bool = False,
) -> dict:
    """Decide and maybe replace ONE 2024 day. Never touches ingest_log.

    ``force`` bypasses the content check (owner override for HF data issues);
    the completeness gate (winner rows >= HF rows) still applies.
    """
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
        vpath = storage.clean_day_path("floorsheet", 2024, key)
        hf = pl.read_parquet(vpath)
        label = hf.get_column("source").unique().to_list()
        if any(s in (SH_SOURCE, NT_SOURCE) for s in label):
            return {"key": key, "replaced": False, "skipped": True,
                    "reason": "already real IDs", "source": None, "n_ok": hf.height,
                    "n_exp": hf.height, "error": None}
        if label != ["hf_urekmazino69"]:
            # Viking-covered rounded days (real Merolagani ids): leave alone.
            return {"key": key, "replaced": False, "skipped": True,
                    "reason": f"not HF ({label})", "source": None, "n_ok": hf.height,
                    "n_exp": hf.height, "error": None}
        hf_n = hf.height
        sh_row = _manifest_row(sharehub_mod.read_manifest(), key)
        nt_row = _manifest_row(nt_manifest(), key)
        winner: str | None = None
        if sh_row is not None and sh_row["status"] == "done" and sh_row["rows"] >= hf_n:
            winner = SH_SOURCE
        elif nt_row is not None and nt_row["status"] == "done" and nt_row["rows"] >= hf_n:
            winner = NT_SOURCE
        if winner is None:
            reason = _short_reason(key, sh_row, nt_row, hf_n)
            return {"key": key, "replaced": False, "skipped": False,
                    "reason": reason, "source": "hf_urekmazino69",
                    "n_ok": hf_n, "n_exp": hf_n,
                    "error": f"{KEPT_NOTE}: {reason}"}
        if winner == SH_SOURCE:
            spath = Path(config.RAW_DIR) / SH_SOURCE / "floorsheet" / f"{key}.parquet"
            cand = _sharehub_canonical(spath, ingested_at)
        else:
            cand = to_canonical_nt(day, ingested_at)
        cand = symbols.resolve_as_traded(cand)
        ok, bad = schema.validate_floorsheet(cand, day, check_id_date=False)
        contained, n_tuples, missing = content_check(ok, hf)
        if not contained and not force:
            reason = (f"{winner} fails content check: {missing} HF rows missing "
                      f"({n_tuples} HF tuples vs winner {ok.height}/{hf_n})")
            return {"key": key, "replaced": False, "skipped": False,
                    "reason": reason, "source": "hf_urekmazino69",
                    "n_ok": hf_n, "n_exp": hf_n, "error": f"{KEPT_NOTE}: {reason}"}
        note = REPLACED_NOTE if not force else f"{REPLACED_NOTE}; {OWNER_NOTE}"
        storage.write_rejects(bad, "floorsheet", key)
        labeled = ok.with_columns(pl.lit(winner).alias("source"))
        storage.write_clean_day(labeled, "floorsheet", 2024, key, pk=["contract_id"])
        return {"key": key, "replaced": True, "skipped": False, "reason": None,
                "source": winner, "n_ok": ok.height, "n_exp": hf_n,
                "error": note}
    except Exception as exc:  # noqa: BLE001 - one bad day must not kill the run
        return {"key": key, "replaced": False, "skipped": False,
                "reason": f"{type(exc).__name__}: {exc}", "source": None,
                "n_ok": 0, "n_exp": None,
                "error": f"{type(exc).__name__}: {exc}"}


def _short_reason(key: str, sh_row: dict | None, nt_row: dict | None, hf_n: int) -> str:
    parts = []
    for name, row in (("sharehub", sh_row), ("nepsetrading", nt_row)):
        if row is None:
            parts.append(f"{name} missing")
        elif row["status"] != "done":
            parts.append(f"{name} {row['status']}")
        else:
            parts.append(f"{name} short {row['rows']}/{hf_n}")
    return "; ".join(parts)
