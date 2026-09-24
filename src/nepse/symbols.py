"""symbol_history: rename/merge lookup for symbols as traded (STEP4H).

The floorsheet keeps the symbol a stock traded under on that date. Newer
sources sometimes report today's symbol for old trades (NIB shown as NIMB),
so merges and conversions resolve every row through this table:
old symbol on/after effective_date -> new; new symbol before -> old.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl

from nepse import config, schema, storage

TABLE = "symbol_history"
HISTORY_SOURCE = "floorsheet"


def path() -> Path:
    return config.CLEAN_DIR / TABLE / "data.parquet"


def empty() -> pl.DataFrame:
    return pl.DataFrame(schema=schema.SYMBOL_HISTORY_SCHEMA)


def load() -> pl.DataFrame:
    """All history rows, or an empty frame when not yet built."""
    p = path()
    if not p.exists():
        return empty()
    return pl.read_parquet(p)


def write(history: pl.DataFrame) -> str:
    """Atomically replace the history table (tiny by construction)."""
    history = history.select(schema.SYMBOL_HISTORY_COLUMNS).cast(  # type: ignore[arg-type]
        schema.SYMBOL_HISTORY_SCHEMA
    )
    p = path()
    p.parent.mkdir(parents=True, exist_ok=True)
    storage._atomic_write(history, p)
    return str(p)


def resolve_as_traded(day: pl.DataFrame, history: pl.DataFrame | None = None) -> pl.DataFrame:
    """Rewrite symbols to the name valid on each row's trade_date.

    Idempotent: resolving twice changes nothing the second time.
    """
    history = load() if history is None else history
    if history.is_empty() or day.is_empty():
        return day
    out = day
    for entry in history.sort("effective_date").to_dicts():
        old, new, eff = entry["old_symbol"], entry["new_symbol"], entry["effective_date"]
        out = out.with_columns(
            pl.when((pl.col("symbol") == old) & (pl.col("trade_date") >= eff))
            .then(pl.lit(new))
            .when((pl.col("symbol") == new) & (pl.col("trade_date") < eff))
            .then(pl.lit(old))
            .otherwise(pl.col("symbol"))
            .alias("symbol")
        )
    return out


def seed_nib_nimb(ingested_at: dt.datetime | None = None) -> pl.DataFrame:
    """Seed entry from the data: first trade date all sources agree on NIMB.

    Viking keeps historical symbols, chukul always reports NIMB, so the
    effective date is the first date viking shows NIMB with no NIB present.
    """
    import io
    import zipfile

    from nepse.sources import viking

    zf = zipfile.ZipFile(config.VIKING_ZIP)
    members = viking.day_members(config.VIKING_ZIP)
    first: dt.date | None = None
    for key in sorted(members):
        if not ("2022-01-01" <= key <= "2023-12-31"):
            continue
        with zf.open(members[key]) as fh:
            raw = pl.read_csv(
                io.BytesIO(fh.read()), columns=["Symbol"],
                null_values=["", "nan", "NaN", "null"],
            )
        syms = {str(s).strip().upper() for s in raw.get_column("Symbol").to_list() if s}
        if "NIB" in syms:
            first = None  # old symbol still trading; keep looking
        elif "NIMB" in syms and first is None:
            first = dt.date.fromisoformat(key)
    if first is None:
        raise ValueError("no all-NIMB date found in viking data")
    return pl.DataFrame(
        {
            "old_symbol": ["NIB"],
            "new_symbol": ["NIMB"],
            "effective_date": [first],
            "event_type": ["rename"],
            "ratio": [None],
            "source": [HISTORY_SOURCE],
            "ingested_at": [ingested_at or schema.utcnow()],
        }
    ).cast(schema.SYMBOL_HISTORY_SCHEMA)  # type: ignore[arg-type]
