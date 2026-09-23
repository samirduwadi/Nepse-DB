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
from nepse.sources import archives, merolagani_counts, viking  # noqa: E402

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


def _broker_counts(pairs: pl.DataFrame) -> list[tuple[int, str, int]]:
    """Cleaned (broker_id, name, row_count) for one day; tiny by construction."""
    if pairs.is_empty():
        return []
    clean = pairs.with_columns(
        pl.col("broker_id").cast(pl.String).str.strip_chars().cast(pl.Int16, strict=False),
        pl.col("name").cast(pl.String).str.strip_chars(),
    ).filter(pl.col("broker_id").is_not_null() & (pl.col("name").is_not_null()))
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
            broker_counts: list[tuple[int, str, int]] = []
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

    broker_votes: list[tuple[int, str, int]] = []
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


def _count_hf_rows(path: Path) -> int:
    import gzip

    with gzip.open(path, "rb") as fh:
        return pl.read_csv(fh, columns=["id"]).height


def _merge_brokers(votes: list[tuple[int, str, int]], ingested_at: dt.datetime) -> None:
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


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    if args.cmd == "load-archives":
        cmd_load_archives(args)
    elif args.cmd == "fetch-counts":
        cmd_fetch_counts(args)
    elif args.cmd == "status":
        cmd_status()


if __name__ == "__main__":
    main()
