"""``nepse daily``: the one command the GitHub job runs (roadmap step 6.2).

    nepse daily [--day YYYY-MM-DD] [--no-publish] [--no-restore] [--dry-run]

1. restore the state from B2 (``sync-down``; the calendar needs ``ingest_log``
   and ``nepse_holidays`` from the state bundle), refresh this year's holidays
   (nepalstock, else sharehub) and work out the pending trading days;
2. restore the pending days' floorsheet months (``sync-down --floorsheet-month``);
3. re-fetch every source's reported totals for those days (replacing old rows);
4. per day: ShareHub floorsheet -> ``merge-raw``; nepsetrading as the fallback.
   A day is **accepted** only if the clean day's rows, quantity and amount
   equal at least two sources' reported totals; otherwise it is rolled back,
   stays pending and the exit code is 1;
5. prices for the accepted days' symbols, the incremental OHLCV build and the
   adjust stages (``verify`` jumps -> exit 1);
6. publish: B2 month files, ``sync-up``, MotherDuck small tables;
7. report: one line per day, ``$GITHUB_STEP_SUMMARY`` and an optional ntfy push.

Exit 0 = OK or nothing to do, 1 = a verification failure, 2 = an error.
``--dry-run`` only reads (no restore, no holiday refresh): it prints the days
that would be processed.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import traceback
from decimal import Decimal
from pathlib import Path

import httpx
import polars as pl

from nepse import calendar, config, ingest_log, schema, storage

NPT = dt.timezone(dt.timedelta(hours=5, minutes=45))
# A day that failed verification is rolled back (no done log row), so it is
# retried as long as it is within this many days before the latest done day.
LOOKBACK_DAYS = 10
AMOUNT_TOL = Decimal("0.01")
MIN_SOURCES = 2
TOTAL_SOURCES = ("sharehub", "nepsetrading", "nepalstock")
SH_RATE = 10.0
NT_RATE = 8.0
EXIT_OK, EXIT_VERIFY, EXIT_ERROR = 0, 1, 2
PUBLISH_TABLES = ("floorsheet_daily_totals", "nepse_holidays", "ohlcv_daily",
                  "ohlcv_adjusted", "adjustment_factors", "ohlcv_floorsheet",
                  "ohlcv_disagreements", "ohlcv_adjusted_ref", "indices_daily",
                  "market_summary_daily")
NTFY_URL = "https://ntfy.sh"


def log(msg: str) -> None:
    print(msg, flush=True)


# ------------------------------------------------------------- pure helpers

def today_npt(now: dt.datetime | None = None) -> dt.date:
    """Today's date in Nepal time (the runner's clock is UTC)."""
    return (now or dt.datetime.now(dt.UTC)).astimezone(NPT).date()


def done_days(log_df: pl.DataFrame) -> set[dt.date]:
    """Days with a ``done`` floorsheet row in ingest_log."""
    if log_df.is_empty():
        return set()
    keys = log_df.filter(
        (pl.col("table_name") == "floorsheet") & (pl.col("status") == "done")
    ).get_column("partition_key").unique().to_list()
    out: set[dt.date] = set()
    for key in keys:
        try:
            out.add(dt.date.fromisoformat(key))
        except (TypeError, ValueError):
            continue
    return out


def pending_days(today: dt.date, done: set[dt.date], holiday_map: dict[dt.date, str],
                 include_today: bool) -> list[dt.date]:
    """Expected trading days after the last done day (a few before it, to retry
    a rolled-back day) that have no ``done`` row. Today only if ``include_today``."""
    last = max(done) if done else None
    start = config.CALENDAR_VALID_FROM
    if last is not None:
        start = max(start, last - dt.timedelta(days=LOOKBACK_DAYS))
    end = today if include_today else today - dt.timedelta(days=1)
    if end < start:
        return []
    return [d for d in calendar.expected_trading_days(start, end, holiday_map)
            if d not in done]


def totals_match(fp: tuple[int, int, Decimal], totals: tuple[int, int, Decimal]) -> bool:
    """Exact trade count and quantity; amount within 0.01."""
    return (fp[0] == totals[0] and fp[1] == totals[1]
            and abs(Decimal(fp[2]) - Decimal(totals[2])) <= AMOUNT_TOL)


def accept_day(fp: tuple[int, int, Decimal],
               totals: dict[str, tuple[int, int, Decimal]]) -> tuple[bool, list[str]]:
    """Accept only if the clean day equals >= 2 sources' reported totals."""
    matched = sorted(s for s, t in totals.items() if totals_match(fp, t))
    return len(matched) >= MIN_SOURCES, matched


def ntfy_message(accepted: list[dt.date], failed: list[dt.date], error: str | None
                 ) -> tuple[str, str, bool]:
    """``(title, message, high_priority)``; never carries data or secrets."""
    bad = bool(failed) or error is not None
    parts = []
    if accepted:
        parts.append(f"{len(accepted)} day(s) published: "
                     + ", ".join(d.isoformat() for d in accepted))
    if failed:
        parts.append(f"{len(failed)} day(s) failed verification: "
                     + ", ".join(d.isoformat() for d in failed))
    if error:
        parts.append(f"error: {error}")
    if not parts:
        parts.append("nothing to do")
    return ("NEPSE daily FAILED" if bad else "NEPSE daily OK"), "; ".join(parts), bad


def notify(title: str, message: str, high: bool, topic: str | None = None,
           post=httpx.post) -> bool:  # noqa: ANN001
    """POST to ntfy.sh when ``NTFY_TOPIC`` is set. Returns True when sent."""
    topic = topic or os.environ.get("NTFY_TOPIC")
    if not topic:
        return False
    headers = {"Title": title}
    if high:
        headers["Priority"] = "high"
    try:
        post(f"{NTFY_URL}/{topic}", content=message.encode(), headers=headers, timeout=15.0)
    except Exception as exc:  # noqa: BLE001 - an alert failure never fails the job
        log(f"ntfy: not sent ({type(exc).__name__})")
        return False
    return True


# ---------------------------------------------------------- clean day state

def clean_path(day: dt.date) -> Path:
    return storage.clean_day_path("floorsheet", day.year, day.isoformat())


def fingerprint(day: dt.date) -> tuple[int, int, Decimal] | None:
    """(rows, sum(quantity), sum(amount)) of the clean day file; None if absent."""
    path = clean_path(day)
    if not path.exists():
        return None
    df = pl.read_parquet(path, columns=["quantity", "amount"])
    if df.is_empty():
        return 0, 0, Decimal("0")
    return (df.height, int(df["quantity"].sum()), Decimal(str(df["amount"].sum())))


def stored_totals(day: dt.date) -> dict[str, tuple[int, int, Decimal]]:
    """Each source's reported (trades, quantity, amount) for the day."""
    from nepse.sources import daily_totals as dtot

    out: dict[str, tuple[int, int, Decimal]] = {}
    for source in TOTAL_SOURCES:
        df = dtot.read_existing(source)
        if df.is_empty():
            continue
        row = df.filter(pl.col("trade_date") == day)
        if row.height:
            r = row.row(0, named=True)
            out[source] = (int(r["trades"]), int(r["quantity"]), Decimal(r["amount"]))
    return out


def drop_log_since(day: dt.date, since: dt.datetime) -> None:
    """Remove this run's ingest_log rows for the day (the rolled-back merge)."""
    key = day.isoformat()
    for path in sorted((config.CLEAN_DIR / ingest_log.TABLE).glob("year=*/*.parquet")):
        df = pl.read_parquet(path)
        keep = df.filter(~((pl.col("table_name") == "floorsheet")
                           & (pl.col("partition_key") == key)
                           & (pl.col("fetched_at") >= since)))
        if keep.height != df.height:
            storage._atomic_write(keep, path)


def _drop_manifest_day(mod, key: str) -> None:  # noqa: ANN001
    """Forget a raw day's manifest row so the downloader fetches it again."""
    cur = mod.read_manifest()
    if not cur.is_empty() and key in cur.get_column("date").to_list():
        storage._atomic_write(cur.filter(pl.col("date") != key), mod._manifest_path())


# ------------------------------------------------------------------- steps

class Report:
    """Collects the per-day lines and the outcome."""

    def __init__(self) -> None:
        self.lines: list[str] = []
        self.accepted: list[dt.date] = []
        self.failed: list[dt.date] = []
        self.error: str | None = None
        self.warnings: list[str] = []

    def day_ok(self, day: dt.date, fp: tuple[int, int, Decimal], matched: list[str]) -> None:
        self.accepted.append(day)
        self.lines.append(f"{day} OK rows={fp[0]} amount={fp[2]} sources={'+'.join(matched)}")

    def day_failed(self, day: dt.date, why: str) -> None:
        self.failed.append(day)
        self.lines.append(f"{day} FAILED {why}")

    def warn(self, msg: str) -> None:
        self.warnings.append(msg)
        log(f"WARNING: {msg}")

    @property
    def code(self) -> int:
        if self.error:
            return EXIT_ERROR
        return EXIT_VERIFY if self.failed else EXIT_OK


def restore_state() -> None:
    from nepse import b2, sync

    s3, bucket = b2.client()
    sync.sync_down(sync.Counted(s3), bucket)


def restore_months(days: list[dt.date]) -> None:
    from botocore.exceptions import ClientError

    from nepse import b2, sync

    s3, bucket = b2.client()
    s3 = sync.Counted(s3)
    for month in sorted({f"{d.year}-{d.month:02d}" for d in days}):
        try:
            sync.split_month(s3, bucket, month)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") not in ("404", "NoSuchKey"):
                raise
            log(f"sync-down {month}: no month file on B2 yet (first day of the month)")


def refresh_holidays(year: int) -> None:
    from nepse.sources import holidays as h

    for source in h.SOURCES:  # ("nepalstock", "sharehub"): nepalstock first
        st = h.run([year], [source])[source]
        if st["ok"]:
            log(f"holidays {source} {year}: {st['rows'].get(year, 0)} rows")
            return
        log(f"holidays {source} {year}: failed ({'; '.join(st['errors'])})")
    raise RuntimeError(f"holidays {year}: every source failed")


def refresh_totals(days: list[dt.date], today: dt.date,
                   summary: tuple[int, int, Decimal] | None, rep: Report) -> None:
    """Delete and re-fetch the sharehub / nepsetrading totals; store nepalstock's."""
    from nepse.sources import daily_totals as dtot

    for source in ("sharehub", "nepsetrading"):
        removed = dtot.remove_dates(source, days)
        log(f"totals {source}: removed {removed} old row(s), re-fetching {len(days)} day(s)")
        for day in days:
            try:
                dtot.run_range(source, day.isoformat(), day.isoformat(), 1, 0.0)
            except (Exception, SystemExit) as exc:  # noqa: BLE001
                rep.warn(f"totals {source} {day}: {type(exc).__name__}: {exc}")
    if summary is not None and today in days:
        dtot.flush_batch("nepalstock", [(today, *summary)])
        log(f"totals nepalstock: {today} trades={summary[0]} qty={summary[1]} amount={summary[2]}")


def _fetch_raw(source: str, day: dt.date) -> bool:
    """Download one raw floorsheet day; True when its manifest says done."""
    from nepse.sources import nepsetrading, sharehub

    mod, rate = (sharehub, SH_RATE) if source == "sharehub" else (nepsetrading, NT_RATE)
    key = day.isoformat()
    _drop_manifest_day(mod, key)
    out = mod.run_range(key, key, 1, rate, page_workers=4, order="date",
                        include_complete=True)
    if out.get("stopped"):
        log(f"{source}: stopped ({out['stopped']})")
    return key in mod.manifest_done_dates()


def _merge(sources: str, day: dt.date) -> None:
    from nepse import cli

    cli.cmd_merge_raw(argparse.Namespace(
        sources=sources, from_date=day.isoformat(), to_date=day.isoformat(), workers=1))


def process_day(day: dt.date, rep: Report) -> bool:
    """Floorsheet for one day with ShareHub, then nepsetrading; True if accepted."""
    path = clean_path(day)
    backup = path.read_bytes() if path.exists() else None
    started = schema.utcnow()
    why = "no source produced the day"
    for source in ("sharehub", "nepsetrading"):
        try:
            if not _fetch_raw(source, day):
                log(f"{day} {source}: raw not done")
                continue
            _merge(source, day)
        except (Exception, SystemExit) as exc:  # noqa: BLE001 - try the next source
            log(f"{day} {source}: {type(exc).__name__}: {exc}")
            why = f"{source} error: {type(exc).__name__}"
            continue
        fp = fingerprint(day)
        if fp is None:
            continue
        ok, matched = accept_day(fp, stored_totals(day))
        if ok:
            rep.day_ok(day, fp, matched)
            return True
        have = stored_totals(day)
        why = (f"rows={fp[0]} qty={fp[1]} amount={fp[2]} matched {len(matched)} of "
               f"{len(have)} reported totals ({', '.join(sorted(have)) or 'none'})")
        log(f"{day} after {source}: not accepted ({why})")
    # Roll back so the day stays pending (and published state is untouched).
    drop_log_since(day, started)
    if backup is None:
        path.unlink(missing_ok=True)
    else:
        path.write_bytes(backup)
    rep.day_failed(day, why)
    return False


def update_indices(days: list[dt.date], rep: Report) -> None:
    """Top up ``indices_daily`` for the accepted days (one sharehub call per day).

    Never fatal: the indices are a summary of the day we already accepted, so a
    failure here is a warning only (STEP7C).
    """
    from nepse.sources import indices as ix

    try:
        out = ix.topup([d.isoformat() for d in days])
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - a warning, not a failure
        rep.warn(f"indices: {type(exc).__name__}: {exc}")
        return
    log(f"indices: {out['days']}/{len(days)} day(s), {out['rows']} row(s), "
        f"fallback={out['fallback']} failed={out['failed']}")
    for msg in out["errors"]:
        rep.warn(f"indices: {msg}")
    if out["failed"]:
        rep.warn(f"indices: {out['failed']} day(s) not stored")


def add_new_brokers(days: list[dt.date]) -> list[str]:
    """Add broker ids seen in the ShareHub raw days but absent from ``brokers``."""
    from nepse import cli
    from nepse.sources import archives
    from nepse.sources import sharehub as sh

    path = config.CLEAN_DIR / "brokers" / "data.parquet"
    if not path.exists():
        return []
    cur = pl.read_parquet(path)
    known = set(cur.get_column("broker_id").to_list())
    votes: list[tuple[str, str, int]] = []
    now = schema.utcnow()
    for day in days:
        raw = Path(config.RAW_DIR) / sh.SOURCE / sh.TABLE / f"{day.isoformat()}.parquet"
        if raw.exists():
            votes.extend(cli._broker_counts(archives.load_akt8_day(raw, now)[2]))
    best: dict[str, tuple[str, int]] = {}
    for bid, name, n in votes:
        if bid not in known and n > best.get(bid, ("", 0))[1]:
            best[bid] = (name, n)
    if not best:
        return []
    new = pl.DataFrame({"broker_id": list(best), "name": [v[0] for v in best.values()],
                        "active": [True] * len(best), "ingested_at": [now] * len(best)}
                       ).cast(schema.BROKERS_SCHEMA)  # type: ignore[arg-type]
    storage._atomic_write(pl.concat([cur, new], how="diagonal"), path)
    return sorted(best)


def day_symbols(days: list[dt.date]) -> list[str]:
    syms: set[str] = set()
    for day in days:
        df = pl.read_parquet(clean_path(day), columns=["symbol"])
        syms.update(df.get_column("symbol").unique().to_list())
    return sorted(syms)


def refresh_prices(symbols: list[str], today: dt.date, rep: Report) -> None:
    """ShareHub and nepsetrading prices for the traded symbols (stale ones only)."""
    from nepse.sources import nepsetrading_prices as ntp
    from nepse.sources import sharehub_prices as shp

    for name, run, rate in (("sharehub_prices", shp.run_all, shp.DEFAULT_RATE),
                            ("nepsetrading_prices", ntp.run_all, ntp.DEFAULT_RATE)):
        for _ in range(3):  # exit 75 = RSS guard; the manifest makes it resumable
            out = run(symbols, 2, rate, 10, 2500.0, refresh_before=today)
            if out.get("exit_code") != 75:
                break
        failed = out["stats"].get("failed", 0) + out["stats"].get("partial", 0)
        if failed or out.get("exit_code"):
            rep.warn(f"{name}: {failed} symbol(s) failed or partial")
            rep.error = rep.error or f"{name} errors"


def build_ohlcv(days: list[dt.date], symbols: list[str]) -> None:
    from nepse import ohlcv as ohl

    ingested_at = schema.utcnow()
    symbols = ohl.with_history_partners(symbols)
    stats = ohl.update_floorsheet_days(days, ingested_at)
    log(f"ohlcv_floorsheet: {stats['days']} day(s) -> {stats['rows']} rows replaced")
    counts = ohl.build_symbols(symbols, ingested_at)
    for y in sorted(counts):
        log(f"  daily {y}: {counts[y]} rows")
    n_adj = ohl.build_adjusted_ref(symbols, ingested_at, partial=True)
    log(f"adjusted_ref: {n_adj} rows (for {len(symbols)} symbols)")
    for y in sorted({d.year for d in days}):
        st = ohl.fix_open_year(y)
        log(f"  fix-open {y}: {st['rows']} rows, floorsheet={st['fixed_floorsheet']} "
            f"invalid={st['invalid']}")


def run_adjust(rep: Report, days: list[dt.date]) -> bool:
    """factors -> adjusted -> verify. False when verify finds jumps."""
    from nepse.sources import adjust

    adjust._CLOSES = None  # the close cache must see the rebuilt ohlcv_daily
    factors = adjust.build_factors(progress_every=0)
    adjust.write_factors(factors)
    adjust.build_ohlcv_adjusted(adjust.read_factors())
    jumps = adjust.verify()["jumps"]
    if jumps:
        for j in jumps:
            rep.warn(f"adjust verify jump: {j}")
        for day in days:
            rep.lines.append(f"{day} ADJUST VERIFY FAILED ({len(jumps)} jump(s))")
        return False
    return True


def publish(days: list[dt.date], tables: list[str]) -> None:
    from nepse import b2, cloud, sync

    months = sorted({f"{d.year}-{d.month:02d}" for d in days})
    b2.main(["--months", ",".join(months)])
    ingest_log.compact()
    sync.run("sync-up", argparse.Namespace(init=False, force=False))
    cloud.main(["--tables", ",".join(tables)])


# --------------------------------------------------------------------- run

def store_today_summary(today: dt.date, payload: object | None,
                        accepted: list[dt.date], rep: Report) -> None:
    """Upsert today's official market-summary row, only when today is accepted."""
    if payload is None or today not in accepted:
        return
    from nepse.sources import market_summary as ms

    try:
        ms.write_snapshot(today, payload)
        log(f"market_summary_daily: stored {today}")
    except Exception as exc:  # noqa: BLE001 - a warning, not a stop
        rep.warn(f"market_summary_daily {today}: {type(exc).__name__}: {exc}")


def _plan(args: argparse.Namespace, rep: Report
          ) -> tuple[dt.date, list[dt.date],
                     tuple[int, int, Decimal] | None, object | None]:
    """Refresh the calendar; return today, pending days, summary, raw payload."""
    from nepse.sources.holidays import NepalstockClient

    today = today_npt()
    if not args.dry_run:
        refresh_holidays(today.year)
    summary = None
    payload = None
    final = False
    client = NepalstockClient()
    try:
        try:
            status = calendar.market_status(client)
            payload = client.get_json("/api/nots/market-summary/")
            summary = calendar.parse_market_summary(payload)
            final = calendar.session_final(today, status) and summary[0] > 0
            log(f"market status {status[0]} as of {status[1]}; "
                f"summary trades={summary[0]} -> today final: {final}")
        except Exception as exc:  # noqa: BLE001 - today is simply not final yet
            rep.warn(f"nepalstock market status/summary: {type(exc).__name__}: {exc}")
    finally:
        client.close()
    if args.day:
        return today, [dt.date.fromisoformat(args.day)], summary, payload
    done = done_days(ingest_log.read_all())
    return today, pending_days(today, done, calendar.holidays(), final), summary, payload


def _run(args: argparse.Namespace, rep: Report) -> None:
    if not (args.no_restore or args.dry_run):
        restore_state()
    today, days, summary, payload = _plan(args, rep)
    log("pending: " + (", ".join(d.isoformat() for d in days) or "none"))
    if args.dry_run or not days:
        return
    if not args.no_restore:
        restore_months(days)
    refresh_totals(days, today, summary, rep)
    accepted = [d for d in days if process_day(d, rep)]
    store_today_summary(today, payload, accepted, rep)
    if not accepted:
        return
    update_indices(accepted, rep)
    added = add_new_brokers(accepted)
    if added:
        log(f"brokers: added {added}")
    from nepse import convert

    for day in accepted:
        convert.convert_day(day.isoformat(), schema.utcnow())
    symbols = day_symbols(accepted)
    log(f"symbols traded on the accepted day(s): {len(symbols)}")
    refresh_prices(symbols, today, rep)
    build_ohlcv(accepted, symbols)
    clean = run_adjust(rep, accepted)
    if args.no_publish:
        log("publish skipped (--no-publish)")
        return
    if not clean:
        rep.failed.extend(d for d in accepted if d not in rep.failed)
        log("publish skipped: adjust verify found jumps")
        return
    tables = list(PUBLISH_TABLES) + (["brokers"] if added else [])
    publish(accepted, tables)


def write_summary(rep: Report) -> None:
    """One line per day plus the totals, to stdout and ``$GITHUB_STEP_SUMMARY``."""
    body = rep.lines + [f"WARNING: {w}" for w in rep.warnings] + [
        f"total: {len(rep.accepted)} accepted, {len(rep.failed)} failed"
        + (f", error: {rep.error}" if rep.error else "")]
    log("\n".join(body))
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("### NEPSE daily\n\n" + "\n".join(f"- {line}" for line in body) + "\n")


def run(args: argparse.Namespace) -> int:
    rep = Report()
    try:
        _run(args, rep)
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - reported, exit 2
        rep.error = f"{type(exc).__name__}: {exc}"
        traceback.print_exc(file=sys.stderr)
    if args.dry_run:
        return rep.code
    write_summary(rep)
    if rep.accepted or rep.failed or rep.error:
        title, message, high = ntfy_message(rep.accepted, rep.failed, rep.error)
        notify(title, message, high)
    return rep.code
