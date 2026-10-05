"""Project paths and constants.

Archive locations are configurable: CLI flag > env var > ``archives/`` default.
Nothing outside ``src/nepse`` hardcodes a machine-specific path.
"""
from __future__ import annotations

import datetime as dt
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = Path(os.environ.get("NEPSE_DATA_DIR", PROJECT_ROOT / "data"))
RAW_DIR = DATA_DIR / "raw"
CLEAN_DIR = DATA_DIR / "clean"
REJECTS_DIR = DATA_DIR / "rejects"

HF_DIR = Path(os.environ.get("NEPSE_HF_DIR", PROJECT_ROOT / "archives" / "hf"))
AKT8_DIR = Path(os.environ.get("NEPSE_AKT8_DIR", PROJECT_ROOT / "archives" / "akt8"))

# Amount check from docs/SCHEMA.md: |amount - qty*rate| <= max(1.00, 0.001*amount).
AMOUNT_ABS_TOL = 1.00
AMOUNT_REL_TOL = 0.001

# HF days whose rates are rounded to whole rupees (ROADMAP): never loaded.
HF_ROUNDED_DAYS = frozenset({"2024-07-29", "2024-08-01"})
HF_ROUNDED_REASON = "rounded rates, re-fetch"

# Load windows from the ROADMAP backfill plan.
HF_START = "2024-01-02"
HF_END = "2024-12-31"
AKT8_START = "2025-01-01"

# Viking303 Kaggle archive (Merolagani scrape, CC0) for the 2014-2023 backfill.
VIKING_ZIP = Path(
    os.environ.get(
        "NEPSE_VIKING_ZIP",
        PROJECT_ROOT / "archives" / "viking303" / "nepse-historical-floorsheet.zip",
    )
)
VIKING_START = "2014-05-05"
VIKING_END = "2023-12-31"
# HF-skipped days (rounded rates) that viking covers instead.
VIKING_EXTRA_DAYS = ("2024-07-29", "2024-08-01")

# Cached Merolagani reported totals per day (gap logging for viking days).
ML_COUNTS_PATH = Path(
    os.environ.get(
        "NEPSE_ML_COUNTS",
        PROJECT_ROOT / "data" / "raw" / "merolagani" / "floorsheet_counts.parquet",
    )
)
# One count request per day, single-threaded (Merolagani flagged heavy testers).
ML_COUNT_DELAY = 2.0
# Resource caps (STEP0_FIX: the WSL VM has 7.7 GB RAM and an all-in-memory
# load crashed it; the pipeline streams one day at a time under these caps).
POLARS_MAX_THREADS = int(os.environ.get("NEPSE_POLARS_THREADS", "2"))
DUCKDB_MEMORY_LIMIT = os.environ.get("NEPSE_DUCKDB_MEM", "1GB")
DUCKDB_THREADS = int(os.environ.get("NEPSE_DUCKDB_THREADS", "2"))
DEFAULT_WORKERS = 2
MAX_WORKERS = 4

USER_AGENT = "nepse-pipeline/0.1 (personal research project)"

# NEPSE moved its trading week from Sun-Thu to Mon-Fri; the first Mon-Fri
# session week starts on this date (Fri 2026-04-10 was the first Friday session).
WEEK_SWITCH_DATE = dt.date(2026, 4, 10)
# The calendar (workdays minus holidays) is only verified from this date.
CALENDAR_VALID_FROM = dt.date(2025, 1, 1)
# NEPSE market-status endpoint reports the session as final at/after 15:00 NPT.
SESSION_FINAL_TIME = dt.time(15, 0)
