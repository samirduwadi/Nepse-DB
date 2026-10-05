"""CLI: ``nepse load-archives`` and ``nepse status``.

Memory rules (STEP0_FIX; the WSL VM has 7.7 GB RAM): one clean file per day
(``clean/floorsheet/year=<Y>/<date>.parquet``), a per-day pipeline
(read -> normalize -> validate -> write day file -> log), nothing accumulates
across days, ``POLARS_MAX_THREADS=2`` per worker, and a process pool
(``--workers``, default 2, max 4). Only the main process appends ingest_log;
workers never write the log.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import multiprocessing as mp
import os
from pathlib import Path

from nepse import config

os.environ.setdefault("POLARS_MAX_THREADS", str(config.POLARS_MAX_THREADS))

import polars as pl  # noqa: E402

from nepse import ingest_log, schema, storage  # noqa: E402
from nepse.sources import (  # noqa: E402
    archives,
    merolagani_counts,
    merolagani_floorsheet,
    viking,
)

try:
    pl.thread_pool_size(config.POLARS_MAX_THREADS)
except Exception:  # pragma: no cover - old polars without the knob
    pass


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="nepse")
    sub = p.add_subparsers(dest="cmd", required=True)
    la = sub.add_parser("load-archives", help="Load HF/AKT8/viking floorsheet archives")
    la.add_argument("--source", choices=["hf", "akt8", "viking"], required=True)
    la.add_argument("--from", dest="from_date", default=None, help="Start date YYYY-MM-DD")
    la.add_argument("--to", dest="to_date", default=None, help="End date YYYY-MM-DD")
    la.add_argument("--hf-dir", default=None)
    la.add_argument("--akt8-dir", default=None)
    la.add_argument("--viking-zip", default=None)
    la.add_argument("--reload", action="store_true", help="Reprocess already-logged days")
    la.add_argument(
        "--workers",
        type=int,
        default=config.DEFAULT_WORKERS,
        help=f"Process-pool workers, 1-{config.MAX_WORKERS} (default {config.DEFAULT_WORKERS})",
    )
    fc = sub.add_parser("fetch-counts", help="Fetch Merolagani reported totals per day")
    fc.add_argument("--source", choices=["merolagani"], required=True)
    fc.add_argument("--from", dest="from_date", default=None, help="Start date YYYY-MM-DD")
    fc.add_argument("--to", dest="to_date", default=None, help="End date YYYY-MM-DD")
    fc.add_argument("--viking-zip", default=None)
    fc.add_argument(
        "--workers", type=int, default=4,
        help="Fetch threads, 1-8 (default 4); each waits >=1.0 s between requests",
    )
    ff = sub.add_parser("fetch-floorsheet", help="Re-fetch truncated days from Merolagani")
    ff.add_argument("--source", choices=["merolagani"], required=True)
    ff.add_argument("--days-from-gap", type=float, required=True,
                    help="Refetch viking days with gap%% >= this (e.g. 2.0)")
    ff.add_argument("--exclude", action="append", default=[],
                    help="Skip range A:B (YYYY-MM-DD:YYYY-MM-DD); repeatable")
    ff.add_argument("--reload", action="store_true", help="Reprocess already-logged days")
    ff.add_argument("--workers", type=int, default=8,
                    help="Day threads, 1-16 (default 8); pages within a day are sequential")
    mc = sub.add_parser("merge-chukul", help="Merge Chukul raw days into clean floorsheet")
    mc.add_argument("--from", dest="from_date", default=None, help="Start date YYYY-MM-DD")
    mc.add_argument("--to", dest="to_date", default=None, help="End date YYYY-MM-DD")
    mc.add_argument(
        "--workers",
        type=int,
        default=config.DEFAULT_WORKERS,
        help=f"Process-pool workers, 1-{config.MAX_WORKERS} (default {config.DEFAULT_WORKERS})",
    )
    mr = sub.add_parser("merge-raw", help="Merge raw floorsheet sources into clean days")
    mr.add_argument("--sources", default="chukul,sharehub",
                    help="Comma-separated raw sources (default chukul,sharehub)")
    mr.add_argument("--from", dest="from_date", default=None, help="Start date YYYY-MM-DD")
    mr.add_argument("--to", dest="to_date", default=None, help="End date YYYY-MM-DD")
    mr.add_argument(
        "--workers",
        type=int,
        default=config.DEFAULT_WORKERS,
        help=f"Process-pool workers, 1-{config.MAX_WORKERS} (default {config.DEFAULT_WORKERS})",
    )
    sub.add_parser("compact-log", help="Merge ingest_log part files into one file per year")
    cf = sub.add_parser("convert-floorsheet", help="Convert clean days to VARCHAR brokers + as-traded symbols")
    cf.add_argument("--from", dest="from_date", default=None, help="Start date YYYY-MM-DD")
    cf.add_argument("--to", dest="to_date", default=None, help="End date YYYY-MM-DD")
    cf.add_argument("--exclude", action="append", default=[],
                    help="Skip range A:B (YYYY-MM-DD:YYYY-MM-DD); repeatable")
    cf.add_argument(
        "--workers",
        type=int,
        default=config.DEFAULT_WORKERS,
        help=f"Process-pool workers, 1-{config.MAX_WORKERS} (default {config.DEFAULT_WORKERS})",
    )
    sub.add_parser("seed-history", help="Build symbol_history from source agreement")
    rp = sub.add_parser("replace-2024", help="Replace HF 2024 days with real-ID sources")
    rp.add_argument("--from", dest="from_date", default=None, help="Start date YYYY-MM-DD")
    rp.add_argument("--to", dest="to_date", default=None, help="End date YYYY-MM-DD")
    rp.add_argument("--force", action="append", default=[],
                    help="Bypass content check for DATE (YYYY-MM-DD, owner override); repeatable")
    bo = sub.add_parser("build-ohlcv", help="Build floorsheet OHLCV + merged ohlcv_daily")
    bo.add_argument("--symbols", default=None, help="Comma-separated symbols (default: all)")
    bo.add_argument("--years", default=None, help="Comma-separated years (default: all)")
    fo = sub.add_parser("fix-open", help="Backfill open_fixed columns in ohlcv_daily")
    fo.add_argument("--years", default=None, help="Comma-separated years (default: all)")
    rp.add_argument(
        "--workers",
        type=int,
        default=config.DEFAULT_WORKERS,
        help=f"Process-pool workers, 1-{config.MAX_WORKERS} (default {config.DEFAULT_WORKERS})",
    )
    ho = sub.add_parser("holidays", help="Fetch NEPSE holidays into nepse_holidays")
    ho.add_argument("--years", default=None,
                    help="YYYY or YYYY-YYYY (default: current and next year)")
    ho.add_argument("--source", choices=["nepalstock", "sharehub", "all"], default="all")
    cc = sub.add_parser("calendar-check", help="Compare expected trading days with floorsheet data")
    cc.add_argument("--from", dest="from_date", default="2025-01-01", help="YYYY-MM-DD")
    cc.add_argument("--to", dest="to_date", default=None, help="YYYY-MM-DD (default today)")
    su = sub.add_parser("sync-up", help="Upload the state bundles to B2 (version-checked)")
    su.add_argument("--init", action="store_true", help="First upload (no remote VERSION yet)")
    su.add_argument("--force", action="store_true", help="Ignore the version check")
    sd = sub.add_parser("sync-down", help="Restore the state bundles (or a floorsheet month) from B2")
    sd.add_argument("--dest", default=None, help="Extract under this root instead of data/")
    sd.add_argument("--force", action="store_true",
                    help="Overwrite local changes / existing day files")
    sd.add_argument("--floorsheet-month", default=None, metavar="YYYY-MM",
                    help="Split that B2 month file into per-day clean files")
    sub.add_parser("nepsealpha-push", help="Upload data/raw/nepsealpha to B2 (state/nepsealpha.tar.gz)")
    wk = sub.add_parser("weekly", help="Weekly fundamentals refresh: raw -> clean -> adjust -> publish")
    wk.add_argument("--no-publish", action="store_true", help="Skip sync-up / MotherDuck")
    wk.add_argument("--no-restore", action="store_true", help="Skip the B2 state restore")
    wk.add_argument("--ml-symbols", nargs="*", default=None, metavar="SYM",
                    help="Testing: fetch only these merolagani symbols (implies --no-publish)")
    da = sub.add_parser("daily", help="Daily update: pending days -> floorsheet, prices, OHLCV, publish")
    da.add_argument("--day", default=None, metavar="YYYY-MM-DD",
                    help="Process only this day (forced, even if already done)")
    da.add_argument("--no-publish", action="store_true", help="Skip B2 / sync-up / MotherDuck")
    da.add_argument("--no-restore", action="store_true", help="Skip the B2 state and month restore")
    da.add_argument("--dry-run", action="store_true",
                    help="Print the pending days and exit (no restore, no writes)")
    sub.add_parser("status", help="Show ingest log + clean row counts")
    return p.parse_args(argv)


def _day_files(source: str, hf_dir: Path, akt8_dir: Path) -> list[tuple[str, Path]]:
    """Sorted (date_key, path) for the source's load window."""
    out: list[tuple[str, Path]] = []
    if source == "hf":
        for path in sorted(hf_dir.glob("*.csv.gz")):
            key = path.name[: -len(".csv.gz")]
            if config.HF_START <= key <= config.HF_END:
                out.append((key, path))
    elif source == "akt8":
        for path in sorted(akt8_dir.glob("*/*.parquet")):
            key = path.stem
            if key >= config.AKT8_START:
                out.append((key, path))
    return out


def _viking_files(zip_path: Path) -> list[tuple[str, str]]:
    """Sorted (date_key, member) for the viking load window + HF-skipped days."""
    members = viking.day_members(zip_path)
    out = [
        (key, member)
        for key, member in sorted(members.items())
        if config.VIKING_START <= key <= config.VIKING_END or key in config.VIKING_EXTRA_DAYS
    ]
    return out


def _broker_counts(pairs: pl.DataFrame) -> list[tuple[str, str, int]]:
    """Cleaned (broker_id, name, row_count) for one day; tiny by construction."""
    if pairs.is_empty():
        return []
    clean = pairs.with_columns(
        schema.normalize_broker(pl.col("broker_id")).alias("broker_id"),
        pl.col("name").cast(pl.String).str.strip_chars(),
    ).filter(pl.col("broker_id").is_not_null() & (pl.col("broker_id") != "")
             & (pl.col("name").is_not_null()))
    clean = clean.filter(pl.col("name") != "")
    if clean.is_empty():
        return []
    counts = clean.group_by(["broker_id", "name"]).len()
    return [(b, n, c) for b, n, c in counts.iter_rows()]


def _process_day(job: tuple[str, str, str, str, str, str, str | None]) -> dict:
    """Load, validate and write ONE day. Never touches ingest_log.

    Returns a small dict; the main process writes the log row from it, so a
    day is logged ``done`` only after its file exists on disk.
    """
    source, path_str, key, ingested_at_iso, clean_dir, rejects_dir, extra = job
    # Explicit dirs: 'spawn' workers re-import this module, so in-process
    # monkeypatches of config (tests) would otherwise not reach them.
    config.CLEAN_DIR = Path(clean_dir)
    config.REJECTS_DIR = Path(rejects_dir)
    try:
        pl.thread_pool_size(config.POLARS_MAX_THREADS)
    except Exception:  # pragma: no cover
        pass
    ingested_at = dt.datetime.fromisoformat(ingested_at_iso)
    try:
        if source == "hf":
            expected, day, strategy = archives.load_hf_day(path_str, ingested_at)
            broker_counts: list[tuple[str, str, int]] = []
            check_id_date = False
        elif source == "viking":
            expected, day = viking.load_viking_day(path_str, extra, key, ingested_at)
            strategy = None
            broker_counts = []
            check_id_date = True
        else:
            expected, day, brokers = archives.load_akt8_day(path_str, ingested_at)
            strategy = None
            broker_counts = _broker_counts(brokers)
            check_id_date = False
        file_date = dt.date.fromisoformat(key)
        ok, bad = schema.validate_floorsheet(day, file_date, check_id_date=check_id_date)
        storage.write_rejects(bad, "floorsheet", key)
        storage.write_clean_day(ok, "floorsheet", file_date.year, key, pk=["contract_id"])
        return {
            "key": key,
            "failed": False,
            "expected": expected,
            "n_ok": ok.height,
            "n_bad": bad.height,
            "strategy": strategy,
            "brokers": broker_counts,
            "error": None,
        }
    except Exception as exc:  # noqa: BLE001 - one bad day must not kill the run
        return {
            "key": key,
            "failed": True,
            "expected": None,
            "n_ok": 0,
            "n_bad": 0,
            "strategy": None,
            "brokers": [],
            "error": f"{type(exc).__name__}: {exc}",
        }


def cmd_load_archives(args: argparse.Namespace) -> None:
    if not 1 <= args.workers <= config.MAX_WORKERS:
        raise SystemExit(f"--workers must be 1-{config.MAX_WORKERS}")
    hf_dir = Path(args.hf_dir or os.environ.get("NEPSE_HF_DIR", config.HF_DIR))
    akt8_dir = Path(args.akt8_dir or os.environ.get("NEPSE_AKT8_DIR", config.AKT8_DIR))
    if args.source == "hf":
        source_name = archives.HF_SOURCE
    elif args.source == "akt8":
        source_name = archives.AKT8_SOURCE
    else:
        source_name = viking.VIKING_SOURCE
    if args.source == "viking":
        zip_path = Path(args.viking_zip or os.environ.get("NEPSE_VIKING_ZIP", config.VIKING_ZIP))
        members = dict(_viking_files(zip_path))
        files = [(k, zip_path) for k in members]
    else:
        members = {}
        files = _day_files(args.source, hf_dir, akt8_dir)
    if args.from_date:
        files = [(k, p) for k, p in files if k >= args.from_date]
    if args.to_date:
        files = [(k, p) for k, p in files if k <= args.to_date]

    ingested_at = schema.utcnow()
    # HF days with rounded rates are never loaded; they are logged failed here.
    rounded: list[tuple[str, int]] = []
    if args.source == "hf":
        keep: list[tuple[str, Path]] = []
        for key, path in files:
            if key in config.HF_ROUNDED_DAYS:
                rounded.append((key, _count_hf_rows(path)))
            else:
                keep.append((key, path))
        files = keep

    if args.source == "viking":
        # Never overwrite a day already loaded from a complete source: a
        # `done` row from hf/akt8 wins over viking, even with --reload.
        complete = ingest_log.done_keys_from_others(source_name, "floorsheet")
        skipped = [k for k, _ in files if k in complete]
        files = [(k, p) for k, p in files if k not in complete]
        for key in skipped:
            print(f"  {key}: skipped (already loaded from a complete source)")
        counts = merolagani_counts.expected_for()
    else:
        counts = {}

    logged = set() if args.reload else ingest_log.logged_keys(source_name, "floorsheet")
    files = [(k, p) for k, p in files if k not in logged]
    if args.reload:
        ingest_log.remove_keys(
            source_name, "floorsheet", [k for k, _ in files] + [k for k, _ in rounded]
        )
    print(f"{args.source}: {len(files)} day(s) to load (workers={args.workers})")

    for key, expected in rounded:
        ingest_log.append(
            source_name, "floorsheet", key, "failed",
            rows_fetched=0, rows_expected=expected,
            error=config.HF_ROUNDED_REASON, fetched_at=ingested_at,
        )
        print(f"  {key}: skipped ({config.HF_ROUNDED_REASON})")

    jobs = [
        (args.source, str(p), k, ingested_at.isoformat(),
         str(config.CLEAN_DIR), str(config.REJECTS_DIR),
         members.get(k) if args.source == "viking" else None)
        for k, p in files
    ]
    if args.workers == 1:
        results = [_process_day(job) for job in jobs]
    else:
        # 'spawn', never 'fork': forking after polars' thread pool exists
        # deadlocks the workers (futex wait, 0% CPU). Spawn re-imports this
        # module, so POLARS_MAX_THREADS (set above, before the polars import)
        # is already in the worker env when polars is imported there.
        ctx = mp.get_context("spawn")
        with concurrent.futures.ProcessPoolExecutor(
            max_workers=args.workers, mp_context=ctx
        ) as pool:
            results = list(pool.map(_process_day, jobs))

    broker_votes: list[tuple[str, str, int]] = []
    strategies: dict[str, int] = {}
    for res in results:
        if res["failed"]:
            ingest_log.append(
                source_name, "floorsheet", res["key"], "failed",
                rows_fetched=0, rows_expected=res["expected"],
                error=res["error"], fetched_at=ingested_at,
            )
            print(f"  {res['key']}: FAILED ({res['error']})")
            continue
        if args.source == "viking":
            # rows_expected = Merolagani's reported N from the counts cache.
            exp = counts.get(dt.date.fromisoformat(res["key"]))
            if exp is None:
                status = "partial"
                exp_error = merolagani_counts.cached_error(dt.date.fromisoformat(res["key"])) or "N unavailable"
            else:
                status, exp_error = ingest_log.status_for(res["n_ok"], exp), None
        else:
            exp, status, exp_error = res["expected"], ingest_log.status_for(res["n_ok"], res["expected"]), None
        ingest_log.append(
            source_name, "floorsheet", res["key"], status,
            rows_fetched=res["n_ok"], rows_expected=exp,
            error=exp_error, fetched_at=ingested_at,
        )
        if res["strategy"] is not None:
            strategies[res["strategy"]] = strategies.get(res["strategy"], 0) + 1
        broker_votes.extend(res["brokers"])
        print(f"  {res['key']}: {res['expected']} rows -> {res['n_ok']} clean, {res['n_bad']} rejects")

    if broker_votes:
        _merge_brokers(broker_votes, ingested_at)
    if strategies:
        print(f"  HF contract-id strategy: {strategies}")
    ingest_log.flush()


def _count_hf_rows(path: Path) -> int:
    import gzip

    with gzip.open(path, "rb") as fh:
        return pl.read_csv(fh, columns=["id"]).height


def _merge_brokers(votes: list[tuple[str, str, int]], ingested_at: dt.datetime) -> None:
    """Canonical broker name per id = most frequent name; merge with existing."""
    totals = (
        pl.DataFrame({"broker_id": [b for b, _, _ in votes],
                      "name": [n for _, n, _ in votes],
                      "n": [c for _, _, c in votes]})
        .group_by(["broker_id", "name"])
        .agg(pl.col("n").sum().alias("n"))
        .sort(["broker_id", "n"], descending=[False, True])
        .unique(subset=["broker_id"], keep="first")
        .select("broker_id", "name")
        .with_columns(pl.lit(True).alias("active"), pl.lit(ingested_at).alias("ingested_at"))
        .select(["broker_id", "name", "active", "ingested_at"])
        .cast(schema.BROKERS_SCHEMA)  # type: ignore[arg-type]
    )
    path = config.CLEAN_DIR / "brokers" / "data.parquet"
    if path.exists():
        totals = pl.concat([pl.read_parquet(path), totals], how="diagonal").unique(
            subset=["broker_id"], keep="last"
        )
    storage._atomic_write(totals, path)
    print(f"  brokers: {totals.height} ids")


def cmd_status() -> None:
    log = ingest_log.read_all()
    if log.is_empty():
        print("ingest_log: empty")
    else:
        print(
            log.group_by(["source", "table_name", "status"])
            .len()
            .sort(["source", "table_name", "status"])
            .__str__()
        )
    for table_dir in sorted(config.CLEAN_DIR.iterdir()) if config.CLEAN_DIR.exists() else []:
        if table_dir.name == "ingest_log":
            continue
        files = sorted(table_dir.glob("year=*/*.parquet"))
        if not files and (table_dir / "data.parquet").exists():
            files = [table_dir / "data.parquet"]
        rows = 0
        for f in files:
            rows += pl.scan_parquet(f).select(pl.len()).collect().item()
        print(f"{table_dir.name}: {rows} rows in {len(files)} file(s)")


def cmd_fetch_counts(args: argparse.Namespace) -> None:
    """Fetch Merolagani reported totals for viking days missing from the cache."""
    workers = args.workers
    if not 1 <= workers <= 8:
        raise SystemExit("--workers must be 1-8")
    zip_path = Path(args.viking_zip or os.environ.get("NEPSE_VIKING_ZIP", config.VIKING_ZIP))
    days = [dt.date.fromisoformat(k) for k, _ in _viking_files(zip_path)]
    if args.from_date:
        days = [d for d in days if d.isoformat() >= args.from_date]
    if args.to_date:
        days = [d for d in days if d.isoformat() <= args.to_date]
    stats = merolagani_counts.fetch_counts(sorted(days), workers=workers)
    print(f"fetch-counts: ok={stats['ok']} failed={stats['failed']}")


def _parse_exclude(spec: str) -> tuple[str, str]:
    start, end = spec.split(":")
    return start.strip(), end.strip()


def merolagani_refetch_scope(
    days_from_gap: float, excludes: list[tuple[str, str]]
) -> list[tuple[str, int]]:
    """Viking days with gap% >= threshold, outside excludes. No log filtering."""
    counts = merolagani_counts.expected_for()
    vlog = ingest_log.read_all().filter(pl.col("source") == viking.VIKING_SOURCE)
    fetched = dict(zip(vlog.get_column("partition_key").to_list(),
                       vlog.get_column("rows_fetched").to_list()))
    scope: list[tuple[str, int]] = []
    for key, n_fetched in fetched.items():
        n_exp = counts.get(dt.date.fromisoformat(key))
        if n_exp is None or n_fetched is None or n_exp == 0:
            continue
        if (n_exp - n_fetched) / n_exp < days_from_gap / 100:
            continue
        if any(s <= key <= e for s, e in excludes):
            continue
        scope.append((key, n_exp))
    scope.sort()
    return scope


def merolagani_failed_keys() -> set[str]:
    """Keys whose latest merolagani log entry is failed (must be retried)."""
    log = ingest_log.read_all()
    if log.is_empty():
        return set()
    ml = (
        log.filter((pl.col("source") == "merolagani") & (pl.col("table_name") == "floorsheet"))
        .sort("fetched_at")
        .unique(subset=["partition_key"], keep="last")
    )
    return set(ml.filter(pl.col("status") == "failed").get_column("partition_key").to_list())


def merolagani_pending(
    scope: list[tuple[str, int]], reload: bool
) -> list[tuple[str, int]]:
    """Drop already-logged days, except failed attempts (always retried)."""
    logged = set() if reload else ingest_log.logged_keys("merolagani", "floorsheet")
    if not reload:
        # Failed attempts are never terminal: retry them.
        logged -= merolagani_failed_keys()
    return [(k, n) for k, n in scope if k not in logged]


def cmd_fetch_floorsheet(args: argparse.Namespace) -> None:
    """Re-fetch high-gap viking days page-by-page, merge with viking rows."""
    import threading

    import httpx

    workers = args.workers
    if not 1 <= workers <= 16:
        raise SystemExit("--workers must be 1-16")
    excludes = [_parse_exclude(e) for e in args.exclude]
    scope = merolagani_pending(merolagani_refetch_scope(args.days_from_gap, excludes), args.reload)
    if args.reload:
        ingest_log.remove_keys("merolagani", "floorsheet", [k for k, _ in scope])
    print(f"merolagani refetch: {len(scope)} day(s), gap >= {args.days_from_gap}% (workers={workers})")
    if not scope:
        return

    ingested_at = schema.utcnow()
    local = threading.local()
    clients: list[httpx.Client] = []
    clients_lock = threading.Lock()

    def get_client() -> httpx.Client:
        client = getattr(local, "client", None)
        if client is None:
            client = local.client = httpx.Client(
                headers={"User-Agent": "Mozilla/5.0"}, follow_redirects=True
            )
            with clients_lock:
                clients.append(client)
        return client

    def work(job: tuple[str, int]) -> dict:
        key, n_cached = job
        day = dt.date.fromisoformat(key)
        try:
            raw = merolagani_floorsheet.read_raw(day)
            if raw is None:
                # Raw is written only after iterating all Total pages, so an
                # existing file is complete; any shortfall vs N is ghost rows
                # the site never returns (re-fetching cannot close it).
                n_live, pages = merolagani_floorsheet.fetch_day_pages(day, get_client())
                raw = pl.read_parquet(merolagani_floorsheet.write_raw(day, pages, ingested_at))
                n_exp = n_live
            else:
                n_exp = n_cached
            vpath = storage.clean_day_path("floorsheet", day.year, key)
            vok = pl.read_parquet(vpath) if vpath.exists() else schema.EMPTY_FLOORSHEET.clone()
            ml_day = merolagani_floorsheet.to_canonical(raw, day, ingested_at)
            merged, mism = merolagani_floorsheet.merge_days(vok, ml_day, ingested_at)
            ok, bad = schema.validate_floorsheet(merged, day, check_id_date=True)
            storage.write_rejects(bad, "floorsheet", key)
            storage.write_clean_day(ok, "floorsheet", day.year, key, pk=["contract_id"])
            return {"key": key, "failed": False, "n_ok": ok.height, "n_bad": bad.height,
                    "n_exp": n_exp, "mism": mism, "error": None}
        except Exception as exc:  # noqa: BLE001 - one bad day must not kill the run
            return {"key": key, "failed": True, "n_ok": 0, "n_bad": 0,
                    "n_exp": n_cached, "mism": 0, "error": f"{type(exc).__name__}: {exc}"}

    stats = {"ok": 0, "failed": 0}
    mism_total = 0
    streak = 0
    completed = 0
    cap = workers
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            pending = iter(scope)
            futures: dict[concurrent.futures.Future, tuple[str, int]] = {}

            def pump() -> None:
                while len(futures) < cap:
                    try:
                        job = next(pending)
                    except StopIteration:
                        return
                    futures[pool.submit(work, job)] = job

            pump()
            while futures:
                for fut in concurrent.futures.as_completed(list(futures)):
                    futures.pop(fut)
                    res = fut.result()
                    completed += 1
                    if res["failed"]:
                        stats["failed"] += 1
                        streak += 1
                        ingest_log.append(
                            "merolagani", "floorsheet", res["key"], "failed",
                            rows_fetched=0, rows_expected=res["n_exp"],
                            error=res["error"], fetched_at=ingested_at,
                        )
                        print(f"  {res['key']}: FAILED ({res['error']})", flush=True)
                        if merolagani_counts.is_throttle_error(res["error"]) and cap > 1:
                            cap = max(1, cap // 2)
                            print(f"  throttled; halving workers to {cap}", flush=True)
                    else:
                        stats["ok"] += 1
                        streak = 0
                        mism_total += res["mism"]
                        ingest_log.append(
                            "merolagani", "floorsheet", res["key"],
                            ingest_log.status_for(res["n_ok"], res["n_exp"]),
                            rows_fetched=res["n_ok"], rows_expected=res["n_exp"],
                            fetched_at=ingested_at,
                        )
                        print(f"  {res['key']}: N={res['n_exp']} -> "
                              f"{res['n_ok']} merged, {res['n_bad']} rejects, "
                              f"{res['mism']} mismatches", flush=True)
                    if (completed == 5 and stats["ok"] == 0) or streak >= 10:
                        raise RuntimeError(
                            f"circuit breaker: {stats['failed']} failures; aborting"
                        )
                    pump()
    finally:
        ingest_log.flush()
        for client in clients:
            client.close()
    print(f"refetch done: ok={stats['ok']} failed={stats['failed']} "
          f"value_mismatches={mism_total}")


def _merge_raw_day(job: tuple[str, list[str], dict, int | None, str, str, str]) -> dict:
    """Merge ONE day in a pool worker. Never touches ingest_log."""
    from nepse.sources import merge_raw as mr

    key, sources, fresh, n_exp, ingested_at_iso, clean_dir, rejects_dir = job
    return mr.merge_one(
        key, fresh, n_exp, dt.datetime.fromisoformat(ingested_at_iso),
        clean_dir=clean_dir, rejects_dir=rejects_dir,
    )


def cmd_merge_raw(args: argparse.Namespace) -> None:
    """Union raw floorsheet sources with current clean days on contract_id."""
    from nepse.sources import merge_raw as mr

    sources = [s.strip() for s in args.sources.split(",") if s.strip()]
    unknown = [s for s in sources if s not in mr.MERGE_SOURCES]
    if not sources or unknown:
        raise SystemExit(f"--sources must be a subset of {list(mr.MERGE_SOURCES)}")
    if not 1 <= args.workers <= config.MAX_WORKERS:
        raise SystemExit(f"--workers must be 1-{config.MAX_WORKERS}")
    scope = mr.merge_candidates(sources, args.from_date, args.to_date)
    print(f"merge-raw [{','.join(sources)}]: {len(scope)} day(s) (workers={args.workers})")
    if not scope:
        return
    ingested_at = schema.utcnow()
    jobs = [
        (c["key"], sources, c["fresh"], c["n_expected"], ingested_at.isoformat(),
         str(config.CLEAN_DIR), str(config.REJECTS_DIR))
        for c in scope
    ]
    if args.workers == 1:
        results = [_merge_raw_day(job) for job in jobs]
    else:
        # 'spawn', never 'fork': see cmd_load_archives.
        ctx = mp.get_context("spawn")
        with concurrent.futures.ProcessPoolExecutor(
            max_workers=args.workers, mp_context=ctx
        ) as pool:
            results = list(pool.map(_merge_raw_day, jobs))
    try:
        stats = {"merged": 0, "skipped": 0, "failed": 0}
        mism_total: dict[str, int] = {}
        for res in results:
            if res["failed"]:
                stats["failed"] += 1
                ingest_log.append(
                    "+".join(sources), "floorsheet", res["key"], "failed",
                    rows_fetched=0, rows_expected=res["n_exp"],
                    error=res["error"], fetched_at=ingested_at,
                )
                print(f"  {res['key']}: FAILED ({res['error']})", flush=True)
                continue
            if res["skipped"]:
                stats["skipped"] += 1
                print(f"  {res['key']}: skipped ({res['reason']})", flush=True)
                continue
            stats["merged"] += 1
            for col, n in res["mism"].items():
                mism_total[col] = mism_total.get(col, 0) + n
            ingest_log.append(
                res["source"], "floorsheet", res["key"],
                ingest_log.status_for_at_least(res["n_ok"], res["n_exp"]),
                rows_fetched=res["n_ok"], rows_expected=res["n_exp"],
                error=res["error"], fetched_at=ingested_at,
            )
            print(f"  {res['key']}: N={res['n_exp']} -> "
                  f"{res['n_ok']} rows [{res['source']}], {res['n_bad']} rejects, "
                  f"mism={res['mism']} added={res['added']}", flush=True)
        print(f"merge done: {stats} mismatches_by_field={mism_total}")
    finally:
        ingest_log.flush()


def cmd_convert_floorsheet(args: argparse.Namespace) -> None:
    """One file at a time: VARCHAR brokers, dealer recovery, as-traded symbols."""
    from nepse import convert as conv

    if not 1 <= args.workers <= config.MAX_WORKERS:
        raise SystemExit(f"--workers must be 1-{config.MAX_WORKERS}")
    excludes = [_parse_exclude(e) for e in args.exclude]
    files = sorted((config.CLEAN_DIR / "floorsheet").glob("year=*/*.parquet"))
    scope = []
    for f in files:
        key = f.stem
        if args.from_date and key < args.from_date:
            continue
        if args.to_date and key > args.to_date:
            continue
        if any(s <= key <= e for s, e in excludes):
            continue
        scope.append(key)
    print(f"convert: {len(scope)} day file(s) (workers={args.workers})")
    if not scope:
        return
    if convert_brokers_table():
        print("  brokers table: converted to VARCHAR")
    ingested_at = schema.utcnow()
    jobs = [(k, ingested_at.isoformat(), str(config.CLEAN_DIR), str(config.REJECTS_DIR))
            for k in scope]
    if args.workers == 1:
        results = [_convert_day(job) for job in jobs]
    else:
        ctx = mp.get_context("spawn")
        with concurrent.futures.ProcessPoolExecutor(
            max_workers=args.workers, mp_context=ctx
        ) as pool:
            results = list(pool.map(_convert_day, jobs))
    stats = {"converted": 0, "skipped": 0}
    dealer_total = 0
    symbols_total = 0
    for res in results:
        if res["converted"]:
            stats["converted"] += 1
            dealer_total += res["dealer_added"]
            symbols_total += res["symbols_fixed"]
        else:
            stats["skipped"] += 1
            if res["reason"] not in ("already converted", "no clean file", "empty file"):
                print(f"  {res['key']}: {res['reason']}", flush=True)
    print(f"convert done: {stats} dealer_rows_recovered={dealer_total} "
          f"symbols_fixed={symbols_total}")


def _convert_day(job: tuple[str, str, str, str]) -> dict:
    """Convert ONE day in a pool worker. Never touches ingest_log."""
    from nepse import convert as conv

    key, ingested_at_iso, clean_dir, rejects_dir = job
    return conv.convert_day(
        key, dt.datetime.fromisoformat(ingested_at_iso),
        clean_dir=clean_dir, rejects_dir=rejects_dir,
    )


def convert_brokers_table() -> bool:
    from nepse import convert as conv

    return conv.convert_brokers(schema.utcnow())


def cmd_replace_2024(args: argparse.Namespace) -> None:
    """Replace-not-union for 2024: real-ID winner or keep HF."""
    from nepse.sources import replace_2024 as r24

    if not 1 <= args.workers <= config.MAX_WORKERS:
        raise SystemExit(f"--workers must be 1-{config.MAX_WORKERS}")
    forced = set(args.force or [])
    scope = r24.candidates(args.from_date, args.to_date, force=forced)
    print(f"replace-2024: {len(scope)} day(s) (workers={args.workers})")
    if not scope:
        return
    ingested_at = schema.utcnow()
    jobs = [(c["key"], c["key"] in forced, ingested_at.isoformat(),
             str(config.CLEAN_DIR), str(config.REJECTS_DIR)) for c in scope]
    if args.workers == 1:
        results = [_replace_2024_day(job) for job in jobs]
    else:
        ctx = mp.get_context("spawn")
        with concurrent.futures.ProcessPoolExecutor(
            max_workers=args.workers, mp_context=ctx
        ) as pool:
            results = list(pool.map(_replace_2024_day, jobs))
    try:
        stats = {"replaced": 0, "kept": 0, "skipped": 0, "failed": 0}
        by_source: dict[str, int] = {}
        for res in results:
            if res["skipped"]:
                stats["skipped"] += 1
                continue
            if res["source"] is None:
                stats["failed"] += 1
                ingest_log.append(
                    "replace-2024", "floorsheet", res["key"], "failed",
                    rows_fetched=0, rows_expected=res["n_exp"],
                    error=res["error"], fetched_at=ingested_at,
                )
                print(f"  {res['key']}: FAILED ({res['error']})", flush=True)
                continue
            if res["replaced"]:
                stats["replaced"] += 1
                by_source[res["source"]] = by_source.get(res["source"], 0) + 1
            else:
                stats["kept"] += 1
            ingest_log.append(
                res["source"], "floorsheet", res["key"],
                ingest_log.status_for_at_least(res["n_ok"], res["n_exp"]),
                rows_fetched=res["n_ok"], rows_expected=res["n_exp"],
                error=res["error"], fetched_at=ingested_at,
            )
            print(f"  {res['key']}: {res['source']} n={res['n_ok']} "
                  f"({res['reason'] or res['error']})", flush=True)
        print(f"replace done: {stats} by_source={by_source}")
    finally:
        ingest_log.flush()


def _replace_2024_day(job: tuple[str, bool, str, str, str]) -> dict:
    """Decide ONE day in a pool worker. Never touches ingest_log."""
    from nepse.sources import replace_2024 as r24

    key, force, ingested_at_iso, clean_dir, rejects_dir = job
    return r24.replace_one(
        key, dt.datetime.fromisoformat(ingested_at_iso),
        clean_dir=clean_dir, rejects_dir=rejects_dir, force=force,
    )


def cmd_build_ohlcv(args: argparse.Namespace) -> None:
    """Floorsheet-derived OHLCV per year, then priority merge per symbol."""
    from nepse import ohlcv as ohl

    years = ([int(y) for y in args.years.split(",") if y.strip()] if args.years else None)
    symbols_list = ([s.strip().upper() for s in args.symbols.split(",") if s.strip()]
                    if args.symbols else None)
    ingested_at = schema.utcnow()
    if years is None:
        fdir = config.CLEAN_DIR / "floorsheet"
        years = sorted(int(p.name.split("=")[1]) for p in fdir.glob("year=*")) if fdir.exists() else []
    for y in years:
        stats = ohl.build_floorsheet_year(y, ingested_at)
        print(f"  floorsheet {y}: {stats['days']} days -> {stats['rows']} rows", flush=True)
    if symbols_list is None:
        symbols_list = ohl.all_price_symbols()
    print(f"ohlcv: {len(symbols_list)} symbol(s)", flush=True)
    counts = ohl.build_symbols(symbols_list, ingested_at)
    for y in sorted(counts):
        print(f"  daily {y}: {counts[y]} rows", flush=True)
    n_adj = ohl.build_adjusted_ref(symbols_list, ingested_at)
    print(f"adjusted_ref: {n_adj} rows")


def cmd_fix_open(args: argparse.Namespace) -> None:
    from nepse import ohlcv as ohl

    if args.years:
        years = [int(y) for y in args.years.split(",") if y.strip()]
    else:
        ddir = config.CLEAN_DIR / "ohlcv_daily"
        years = sorted(int(p.name.split("=")[1]) for p in ddir.glob("year=*")) if ddir.exists() else []
    for y in years:
        stats = ohl.fix_open_year(y)
        print(f"  fix-open {y}: {stats['rows']} rows, "
              f"floorsheet={stats['fixed_floorsheet']} invalid={stats['invalid']}", flush=True)


def cmd_seed_history() -> None:
    from nepse import symbols as sym

    entry = sym.seed_nib_nimb()
    sym.write(entry)
    print(f"  symbol_history: {entry.to_dicts()}")


def cmd_compact_log() -> None:
    out = ingest_log.compact()
    if not out:
        print("ingest_log: nothing to compact")
    for year, n in sorted(out.items()):
        print(f"  {year}: {n} rows")


def _parse_years(spec: str | None) -> list[int]:
    if not spec:
        y = dt.date.today().year
        return [y, y + 1]
    a, _, b = spec.partition("-")
    return list(range(int(a), int(b or a) + 1))


def cmd_holidays(args: argparse.Namespace) -> None:
    from nepse.sources import holidays as h

    sources = list(h.SOURCES) if args.source == "all" else [args.source]
    stats = h.run(_parse_years(args.years), sources)
    for source, st in stats.items():
        print(f"holidays {source}: ok={st['ok']} failed={st['failed']} "
              f"inactive_skipped={st['inactive']}")
        for year, n in sorted(st["rows"].items()):
            print(f"  {year}: {n} rows")
        for err in st["errors"]:
            print(f"  FAILED {err}")
    if all(st["ok"] == 0 and st["failed"] > 0 for st in stats.values()):
        raise SystemExit(1)


def cmd_calendar_check(args: argparse.Namespace) -> None:
    from nepse import calendar

    start = dt.date.fromisoformat(args.from_date)
    end = dt.date.fromisoformat(args.to_date) if args.to_date else dt.date.today()
    expected = calendar.expected_trading_days(start, end)
    missing, unexpected = calendar.missing_days(start, end)
    print(f"calendar-check {start} .. {end}")
    print(f"  expected={len(expected)} missing={len(missing)} unexpected={len(unexpected)}")
    for d in missing:
        print(f"  missing    {d}")
    for d in unexpected:
        print(f"  unexpected {d}")


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    if args.cmd == "load-archives":
        cmd_load_archives(args)
    elif args.cmd == "fetch-counts":
        cmd_fetch_counts(args)
    elif args.cmd == "fetch-floorsheet":
        cmd_fetch_floorsheet(args)
    elif args.cmd == "merge-chukul":
        args.sources = "chukul"  # alias for merge-raw --sources chukul
        cmd_merge_raw(args)
    elif args.cmd == "merge-raw":
        cmd_merge_raw(args)
    elif args.cmd == "compact-log":
        cmd_compact_log()
    elif args.cmd == "convert-floorsheet":
        cmd_convert_floorsheet(args)
    elif args.cmd == "seed-history":
        cmd_seed_history()
    elif args.cmd == "replace-2024":
        cmd_replace_2024(args)
    elif args.cmd == "build-ohlcv":
        cmd_build_ohlcv(args)
    elif args.cmd == "fix-open":
        cmd_fix_open(args)
    elif args.cmd == "holidays":
        cmd_holidays(args)
    elif args.cmd == "calendar-check":
        cmd_calendar_check(args)
    elif args.cmd in ("sync-up", "sync-down", "nepsealpha-push"):
        from nepse import sync

        sync.run(args.cmd, args)
    elif args.cmd == "weekly":
        from nepse import weekly

        code = weekly.run(args)
        if code:
            raise SystemExit(code)
    elif args.cmd == "daily":
        from nepse import daily

        code = daily.run(args)
        if code:
            raise SystemExit(code)
    elif args.cmd == "status":
        cmd_status()


if __name__ == "__main__":
    main()
