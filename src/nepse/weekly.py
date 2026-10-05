"""``nepse weekly``: the Saturday fundamentals job (roadmap step 6.4).

    nepse weekly [--no-restore] [--no-publish] [--ml-symbols SYM ...]

1. restore the state from B2 (``sync-down``) plus ``state/nepsealpha.tar.gz``
   (NepseAlpha is blocked from GitHub, so the PC fetches it and pushes it with
   ``nepse nepsealpha-push``);
2. raw refresh: a fresh yonepse snapshot and merolagani_company (symbols not
   fetched since 6 days ago; a runner has none, so it fetches them all). Any
   failed symbol is an error and nothing is published, since ``fundamentals_clean``
   would otherwise publish a degraded table; then ``sectors`` and the
   sharesansar tables (``share_issues``, ``mergers``, ``proposed_dividends``,
   plus the rights book-close top-up), all non-fatal;
3. ``fundamentals_clean --table all``, then the adjust stages (``verify`` jumps
   -> exit 1, no publish);
4. publish: ``sync-up`` and MotherDuck (``nepse.cloud --tables ...``);
5. report: row counts before -> after, to stdout, ``$GITHUB_STEP_SUMMARY`` and ntfy.

Exit 0 = OK, 1 = a verification failure, 2 = an error. ``--ml-symbols`` limits
the merolagani fetch (testing only; it implies ``--no-publish``).
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import traceback
from pathlib import Path

import polars as pl

from nepse import cloud, daily

REFRESH_DAYS = 6
ML_WORKERS = 4
ML_RATE = 4.0
# ShareHub announcement requests the weekly run may spend on book-close dates.
BOOK_CLOSE_BUDGET = 25
PUBLISH_TABLES = ("companies", "sectors", "dividends", "corporate_actions",
                  "fundamentals_quarterly", "adjustment_factors", "ohlcv_adjusted",
                  "share_issues", "mergers", "proposed_dividends")
log = daily.log


class Report(daily.Report):
    """Row counts per table plus the outcome."""

    def __init__(self) -> None:
        super().__init__()
        self.verify_failed = False

    @property
    def code(self) -> int:
        if self.error:
            return daily.EXIT_ERROR
        return daily.EXIT_VERIFY if self.verify_failed else daily.EXIT_OK


def table_counts(tables: tuple[str, ...] = PUBLISH_TABLES) -> dict[str, int]:
    """Row count of each table's clean Parquet files (0 when absent)."""
    return {name: _count(name) for name in tables}


def _count(name: str) -> int:
    import glob

    files = glob.glob(cloud._glob(name))
    if not files:
        return 0
    return int(pl.scan_parquet(files).select(pl.len()).collect().item())


def ntfy_message(rep: Report) -> tuple[str, str, bool]:
    """``(title, message, high_priority)``; never carries data or secrets."""
    bad = rep.verify_failed or rep.error is not None
    if rep.error:
        msg = f"error: {rep.error}"
    elif rep.verify_failed:
        msg = "adjust verify found jumps; nothing published"
    else:
        msg = "; ".join(rep.lines) or "done"
    return ("NEPSE weekly FAILED" if bad else "NEPSE weekly OK"), msg, bad


# ------------------------------------------------------------------- steps

def restore() -> None:
    from nepse import b2, sync

    s3, bucket = b2.client()
    s3 = sync.Counted(s3)
    sync.sync_down(s3, bucket)
    sync.nepsealpha_restore(s3, bucket)


def refresh_raw(today: dt.date, ml_symbols: list[str] | None, rep: Report) -> None:
    """yonepse snapshot, then merolagani_company; failures set ``rep.error``."""
    from nepse.sources import merolagani_company as mlc
    from nepse.sources import yonepse

    out = yonepse.run()
    if out["stats"].get("failed"):
        rep.error = f"yonepse: {out['stats']['failed']} file(s) failed"
        return
    symbols = ml_symbols or yonepse.symbol_universe(out["date"])
    since = today - dt.timedelta(days=REFRESH_DAYS)
    for _ in range(3):  # exit 75 = RSS guard; the manifest makes it resumable
        res = mlc.run_all(symbols, ML_WORKERS, ML_RATE, refresh_before=since)
        if res.get("exit_code") != 75:
            break
    bad = res["stats"].get("failed", 0) + res["stats"].get("partial", 0)
    if bad or res.get("exit_code"):
        rep.error = f"merolagani_company: {bad} symbol(s) failed or partial"


def refresh_sectors(rep: Report) -> None:
    """Refresh the sectors table first; keep the old table on any failure."""
    from nepse.sources import sectors as secs

    try:
        secs.run()
        rep.lines.append("sectors: refreshed")
    except Exception as exc:  # noqa: BLE001 - non-fatal
        log(f"sectors refresh failed, keeping old table: {exc}")
        rep.lines.append(f"sectors: refresh FAILED (kept old table): {exc}")


def refresh_sharesansar(rep: Report) -> None:
    """Refresh share_issues / mergers / proposed_dividends; non-fatal.

    Also tops up the rights book-close dates from the cached ShareHub
    announcements (one request per new symbol, at most 25 per run so a run
    stays short).
    """
    from nepse.sources import sharesansar as ss

    try:
        stats = ss.run(fetch=True)
        rep.lines.append("sharesansar: " + ", ".join(
            f"{k} {v}" for k, v in stats.items()))
    except Exception as exc:  # noqa: BLE001 - non-fatal
        log(f"sharesansar refresh failed, keeping old tables: {exc}")
        rep.lines.append(f"sharesansar: refresh FAILED (kept old tables): {exc}")
        return
    try:
        bc = ss.fill_rights_book_close(budget=BOOK_CLOSE_BUDGET)
        rep.lines.append(f"rights book close: matched {bc['matched']}, "
                         f"unmatched {bc['unmatched']}")
    except Exception as exc:  # noqa: BLE001 - non-fatal
        log(f"rights book close failed: {exc}")
        rep.lines.append(f"rights book close: FAILED (kept old dates): {exc}")


def build_clean() -> None:
    from nepse.sources import fundamentals_clean

    fundamentals_clean.main(["--table", "all"])


def publish(tables: list[str]) -> None:
    from nepse import sync

    sync.run("sync-up", argparse.Namespace(init=False, force=False))
    cloud.main(["--tables", ",".join(tables)])


# --------------------------------------------------------------------- run

def _run(args: argparse.Namespace, rep: Report) -> None:
    no_publish = args.no_publish or args.ml_symbols is not None
    if not args.no_restore:
        restore()
    before = table_counts()
    refresh_raw(daily.today_npt(), args.ml_symbols, rep)
    if rep.error:
        return
    refresh_sectors(rep)
    refresh_sharesansar(rep)
    build_clean()
    if not daily.run_adjust(rep, []):
        rep.verify_failed = True
        rep.lines.append("ADJUST VERIFY FAILED")
        return
    after = table_counts()
    rep.lines += [f"{t}: {before[t]} -> {after[t]}" for t in PUBLISH_TABLES]
    if no_publish:
        log("publish skipped (--no-publish)")
        return
    publish(list(PUBLISH_TABLES))


def write_summary(rep: Report) -> None:
    body = rep.lines + ([f"error: {rep.error}"] if rep.error else [])
    log("\n".join(body))
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("### NEPSE weekly\n\n" + "\n".join(f"- {line}" for line in body) + "\n")


def run(args: argparse.Namespace) -> int:
    rep = Report()
    try:
        _run(args, rep)
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - reported, exit 2
        rep.error = f"{type(exc).__name__}: {exc}"
        traceback.print_exc(file=sys.stderr)
    write_summary(rep)
    title, message, high = ntfy_message(rep)
    daily.notify(title, message, high)
    return rep.code
