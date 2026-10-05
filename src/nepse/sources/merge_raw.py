"""Multi-source floorsheet merge (STEP4G): union raw sources on contract_id.

Per day, layers the current clean day (viking / merolagani / chukul already
merged) with each requested raw source whose manifest says ``done``/``empty``.
Higher-priority layers overwrite lower ones on overlap; lower layers only add
IDs the day doesn't have yet (so a chukul re-download never clobbers sharehub
values). Mismatches are counted per field.

Value priority: akt8 = sharehub > nepsetrading > chukul > merolagani > viking. The ``source``
label is the sorted contributors joined with ``+``.
``nepse merge-chukul`` is an alias for ``merge-raw --sources chukul``.

Only the main process appends ingest_log; pool workers never write the log.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl

from nepse import config, ingest_log, schema, storage
from nepse.sources import chukul
from nepse.sources import nepsetrading as nt_mod
from nepse.sources import sharehub as sharehub_mod
from nepse.sources.archives import load_akt8_day
from nepse.sources.chukul_merge import to_canonical as chukul_to_canonical
from nepse.sources.merolagani_counts import expected_for
from nepse.sources.merolagani_floorsheet import COMPARE_COLS

# Lower number = lower priority (overwritten by higher on overlap).
PRIORITY: dict[str, int] = {
    "viking303": 2,
    "merolagani": 3,
    "chukul": 4,
    "nepsetrading": 5,
    "sharehub": 6,
    "akt8_tradedata": 6,
}

MERGE_SOURCES = ("chukul", "sharehub", "nepsetrading")


def _manifest_module(source: str):  # noqa: ANN202
    """Raw downloader module (manifest owner) of a merge source."""
    return {"chukul": chukul, "sharehub": sharehub_mod, "nepsetrading": nt_mod}[source]


def _sharehub_canonical(path: Path, ingested_at: dt.datetime) -> pl.DataFrame:
    """ShareHub raw is AKT8-shaped: reuse the AKT8 normalization, relabeled."""
    _, day, _brokers = load_akt8_day(path, ingested_at)
    return day.with_columns(pl.lit(sharehub_mod.SOURCE).alias("source"))


def canonicalize(source: str, day: dt.date, ingested_at: dt.datetime) -> pl.DataFrame | None:
    """Canonical rows for one raw source's day file; None when not downloaded."""
    if source == "chukul":
        path = Path(config.RAW_DIR) / chukul.SOURCE / chukul.TABLE / f"{day.isoformat()}.parquet"
        if not path.exists():
            return None
        return chukul_to_canonical(pl.read_parquet(path), day, ingested_at)
    if source == "sharehub":
        path = Path(config.RAW_DIR) / sharehub_mod.SOURCE / sharehub_mod.TABLE / f"{day.isoformat()}.parquet"
        if not path.exists():
            return None
        return _sharehub_canonical(path, ingested_at)
    if source == "nepsetrading":
        from nepse.sources.replace_2024 import to_canonical_nt  # lazy: it imports this module

        return to_canonical_nt(day, ingested_at)
    raise ValueError(f"unknown merge source: {source}")


def manifest_row(source: str, key: str) -> dict | None:
    """Manifest row for one day, or None when the source never fetched it."""
    manifest = _manifest_module(source).read_manifest()
    if manifest.is_empty():
        return None
    rows = manifest.filter(pl.col("date") == key).to_dicts()
    return rows[0] if rows else None


def _contributors(base: pl.DataFrame) -> set[str]:
    if base.is_empty() or "source" not in base.columns:
        return set()
    out: set[str] = set()
    for label in base.get_column("source").unique().to_list():
        if label:
            out.update(str(label).split("+"))
    return out


def last_merge_time(key: str) -> dt.datetime | None:
    """Latest merge-log fetched_at for a day (labels with '+' or raw merge sources)."""
    log = ingest_log.read_all()
    if log.is_empty():
        return None
    sub = log.filter(
        (pl.col("table_name") == "floorsheet")
        & (pl.col("partition_key") == key)
        & (pl.col("source").str.contains(r"\+") | pl.col("source").is_in(list(MERGE_SOURCES)))
    )
    if sub.is_empty():
        return None
    return sub.get_column("fetched_at").max()


def _comparable(df: pl.DataFrame) -> pl.DataFrame:
    """Cast compare columns to common dtypes (old clean files store Int brokers)."""
    if df.is_empty():
        return df
    return df.with_columns(
        pl.col("buyer_broker").cast(pl.String),
        pl.col("seller_broker").cast(pl.String),
        pl.col("quantity").cast(pl.Float64),
    )


def _field_mismatches(acc: pl.DataFrame, new: pl.DataFrame) -> dict[str, int]:
    out = {c: 0 for c in COMPARE_COLS}
    if acc.is_empty() or new.is_empty():
        return out
    acc, new = _comparable(acc), _comparable(new)
    a_ids = set(acc.get_column("contract_id").to_list())
    n_ids = set(new.get_column("contract_id").to_list())
    overlap = a_ids & n_ids
    if not overlap:
        return out
    a = acc.filter(pl.col("contract_id").is_in(overlap)).select(["contract_id"] + COMPARE_COLS)
    b = new.filter(pl.col("contract_id").is_in(overlap)).select(["contract_id"] + COMPARE_COLS)
    both = a.join(b, on="contract_id", suffix="_new")
    for col in COMPARE_COLS:
        out[col] = both.filter(
            (pl.col(col) != pl.col(f"{col}_new"))
            | (pl.col(col).is_null() != pl.col(f"{col}_new").is_null())
        ).height
    return out


def _as_float_qty(df: pl.DataFrame) -> pl.DataFrame:
    if df.is_empty():
        return df
    return df.with_columns(pl.col("quantity").cast(pl.Float64))


def merge_candidates(
    sources: list[str], from_date: str | None = None, to_date: str | None = None
) -> list[dict]:
    """Days where at least one requested source has fresh done/empty manifest.

    A source is fresh when it never contributed to the day, or its manifest
    fetched_at is newer than the day's last merge log row.
    """
    manifests: dict[str, pl.DataFrame] = {}
    for src in sources:
        m = _manifest_module(src).read_manifest()
        if not m.is_empty():
            m = m.filter(pl.col("status").is_in(["done", "empty"]))
            if from_date:
                m = m.filter(pl.col("date") >= from_date)
            if to_date:
                m = m.filter(pl.col("date") <= to_date)
            manifests[src] = m
    dates = sorted({d for m in manifests.values() for d in m.get_column("date").to_list()})
    counts = expected_for()
    out = []
    for key in dates:
        day = dt.date.fromisoformat(key)
        vpath = storage.clean_day_path("floorsheet", day.year, key)
        base = pl.read_parquet(vpath) if vpath.exists() else schema.EMPTY_FLOORSHEET.clone()
        contributors = _contributors(base)
        merged_at = last_merge_time(key)
        fresh: dict[str, dict] = {}
        for src in sources:
            mrow = manifests.get(src)
            if mrow is None:
                continue
            hit = mrow.filter(pl.col("date") == key).to_dicts()
            if not hit:
                continue
            hit = hit[0]
            if src in contributors and merged_at is not None and hit["fetched_at"] <= merged_at:
                continue
            fresh[src] = hit
        if not fresh:
            continue
        out.append({"key": key, "day": day, "fresh": fresh,
                    "n_expected": counts.get(day), "contributors": sorted(contributors)})
    return out


def merge_one(
    key: str,
    fresh: dict[str, dict],
    n_expected: int | None,
    ingested_at: dt.datetime,
    clean_dir: str | None = None,
    rejects_dir: str | None = None,
) -> dict:
    """Merge ONE day from its fresh raw sources. Never touches ingest_log."""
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
        vpath = storage.clean_day_path("floorsheet", day.year, key)
        base = pl.read_parquet(vpath) if vpath.exists() else schema.EMPTY_FLOORSHEET.clone()
        contributors = _contributors(base)
        day_max = max([PRIORITY.get(s, 0) for s in contributors], default=0)
        acc = _as_float_qty(base)
        if not acc.is_empty():
            # Old clean files store Int brokers; merges work in text.
            acc = acc.with_columns(
                pl.col("buyer_broker").cast(pl.String),
                pl.col("seller_broker").cast(pl.String),
            )
        mism: dict[str, int] = {c: 0 for c in COMPARE_COLS}
        added: dict[str, int] = {}
        notes: list[str] = []
        for src in sorted(fresh, key=lambda s: PRIORITY.get(s, 0)):
            canon = canonicalize(src, day, ingested_at)
            n_raw = canon.height if canon is not None else 0
            if canon is None or n_raw == 0:
                if acc.is_empty():
                    continue  # both empty (so far): nothing to keep
                contributors.add(src)
                day_max = max(day_max, PRIORITY.get(src, 0))
                notes.append(f"{src} empty, kept others")
                added[src] = 0
                continue
            canon = _as_float_qty(canon)
            acc_ids = set(acc.get_column("contract_id").to_list()) if not acc.is_empty() else set()
            canon_ids = set(canon.get_column("contract_id").to_list())
            if PRIORITY.get(src, 0) >= day_max:
                for col, n in _field_mismatches(acc, canon).items():
                    mism[col] += n
                keep = acc.filter(~pl.col("contract_id").is_in(canon_ids)) if not acc.is_empty() else None
                if keep is None or keep.is_empty():
                    acc = canon
                else:
                    acc = pl.concat([keep, canon], how="diagonal")
                added[src] = len(canon_ids - acc_ids)
            else:
                # Lower than what's already in the day: add new IDs only,
                # never clobber higher-priority values.
                extra = canon.filter(~pl.col("contract_id").is_in(acc_ids)) if acc_ids else canon
                added[src] = extra.height
                if not extra.is_empty():
                    acc = pl.concat([acc, extra], how="diagonal")
                notes.append(f"{src} applied add-only (higher sources present)")
            contributors.add(src)
            day_max = max(day_max, PRIORITY.get(src, 0))
        if acc.is_empty():
            return {"key": key, "failed": False, "skipped": True, "reason": "both empty",
                    "n_ok": 0, "n_bad": 0, "n_exp": n_expected, "mism": mism,
                    "added": added, "source": None, "error": None}
        label = "+".join(sorted(contributors))
        acc = acc.with_columns(
            pl.lit(label).alias("source"), pl.lit(ingested_at).alias("ingested_at")
        ).select(schema.FLOORSHEET_COLUMNS)
        from nepse import symbols as sym_history

        acc = sym_history.resolve_as_traded(acc)
        ok, bad = schema.validate_floorsheet(acc, day, check_id_date=True)
        storage.write_rejects(bad, "floorsheet", key)
        storage.write_clean_day(ok, "floorsheet", day.year, key, pk=["contract_id"])
        return {"key": key, "failed": False, "skipped": False,
                "reason": "; ".join(notes) if notes else None,
                "n_ok": ok.height, "n_bad": bad.height, "n_exp": n_expected,
                "mism": mism, "added": added, "source": label,
                "error": "; ".join(notes) if notes else None}
    except Exception as exc:  # noqa: BLE001 - one bad day must not kill the run
        return {"key": key, "failed": True, "skipped": False, "reason": None,
                "n_ok": 0, "n_bad": 0, "n_exp": n_expected,
                "mism": {c: 0 for c in COMPARE_COLS}, "added": {},
                "source": None, "error": f"{type(exc).__name__}: {exc}"}
