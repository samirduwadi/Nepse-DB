"""Tests: adjustment factors and adjusted prices (STEP6C).

No table builds: these use synthetic frames plus the raw nepsetrading series
and corporate_actions that already exist on disk (ohlcv_daily is the builder's
job, so it is faked here).
"""
from __future__ import annotations

import datetime as dt

import polars as pl
import pytest

from nepse import config
from nepse.sources import adjust

D = dt.date


def _series(ratios, start=2020, step_days=3):
    """date, close (unadjusted, flat 100), adj_close = close*ratio."""
    dates, out = [], []
    d = dt.date(start, 1, 1)
    for r in ratios:
        dates.append(d)
        out.append({"date": d, "close": 100.0, "adj_close": 100.0 * r,
                    "ratio": r})
        d += dt.timedelta(days=step_days)
    return pl.DataFrame(out)


# ----------------------------------------------------------- step finding

def test_ratio_steps_basic() -> None:
    s = _series([1.0] * 8 + [1.335] * 8)
    steps = adjust.ratio_steps(s, threshold=0.01, window=3)
    assert len(steps) == 1
    assert steps[0]["factor"] == pytest.approx(1.335, rel=1e-3)
    assert steps[0]["ex_date"] == s["date"].to_list()[8]  # first day of the new level


def test_ratio_steps_ignores_single_day_blip() -> None:
    s = _series([1.0] * 6 + [1.05] + [1.0] * 9)
    assert adjust.ratio_steps(s, threshold=0.01, window=3) == []


def test_ratio_steps_multiple_events() -> None:
    s = _series([1.0] * 6 + [1.2] * 6 + [1.44] * 6)
    steps = adjust.ratio_steps(s, threshold=0.01, window=3)
    assert len(steps) == 2
    assert steps[1]["factor"] == pytest.approx(1.2, rel=1e-3)


# ------------------------------------------------------------ ratio parsing

def test_bonus_and_right_ratio_parsing() -> None:
    assert adjust._bonus_pct("1:0.3350") == pytest.approx(33.5)
    assert adjust._bonus_pct("bad") is None
    assert adjust._rights_ratio("1:9.5157") == pytest.approx(10.5157)
    assert adjust._rights_ratio(None) is None


# ---------------------------------------------------------------- causes

def _acts() -> pl.DataFrame:
    return pl.DataFrame({
        "symbol": ["X", "X", "Y"],
        "action_type": ["bonus", "right", "bonus"],
        "open_date": [D(2020, 1, 10), D(2020, 2, 5), D(2021, 1, 4)],
        "ratio": ["1:0.3350", "1:9.5157", "1:0.1000"],
        "book_close_date": [D(2020, 1, 9), None, D(2021, 1, 3)],
    }, schema={"symbol": pl.String, "action_type": pl.String, "open_date": pl.Date,
               "ratio": pl.String, "book_close_date": pl.Date})


def test_label_cause_matches_bonus_and_right() -> None:
    cal = [D(2020, 1, i) for i in range(1, 29)] + [D(2020, 2, i) for i in range(1, 29)]
    assert adjust.label_cause("X", D(2020, 1, 10), _acts(), cal)[:2] == ("bonus", D(2020, 1, 9))
    assert adjust.label_cause("X", D(2020, 2, 6), _acts(), cal)[0] == "right"
    assert adjust.label_cause("X", D(2020, 3, 20), _acts(), cal)[0] == "unknown"


def test_trading_day_gap_uses_calendar() -> None:
    cal = [D(2020, 1, 1), D(2020, 1, 2), D(2020, 1, 3), D(2020, 1, 6)]
    assert adjust._trading_day_gap(D(2020, 1, 2), D(2020, 1, 6), cal) == 2
    assert adjust._trading_day_gap(D(2020, 1, 2), D(2020, 1, 9), cal) is None


def test_first_trading_day_after() -> None:
    cal = [D(2020, 1, 1), D(2020, 1, 3), D(2020, 1, 6)]
    assert adjust.first_trading_day_after(D(2020, 1, 3), cal) == D(2020, 1, 6)
    assert adjust.first_trading_day_after(D(2020, 2, 1), cal) is None


# ------------------------------------------------------------- adjustment

def test_adjust_frame_divides_pre_ex_prices() -> None:
    """A 1.335 bonus step divides pre-ex prices by 1.335 (share count rose);
    it must NOT multiply them."""
    df = pl.DataFrame({"trade_date": [D(2020, 1, 1), D(2020, 2, 1), D(2020, 3, 1)],
                       "open": [10.0, 20.0, 30.0], "high": [11.0, 22.0, 33.0],
                       "low": [9.0, 18.0, 27.0], "close": [10.0, 20.0, 30.0],
                       "volume": [100, 200, 300], "turnover": [1000.0, 2000.0, 3000.0]})
    out = adjust.adjust_frame(df, [(D(2020, 2, 1), 2.0)])
    # rows before the ex-date are scaled by 1/factor; the newest row stays 1.0
    assert out["adjustment_factor"].to_list() == [0.5, 1.0, 1.0]
    assert out["close"].to_list() == [5.0, 20.0, 30.0]
    assert out["volume"].to_list() == [50, 200, 300]
    assert out["turnover"].to_list() == [1000.0, 2000.0, 3000.0]  # never scaled


def test_adjust_frame_compounds() -> None:
    df = pl.DataFrame({"trade_date": [D(2020, 1, 1), D(2020, 5, 1)],
                       "close": [10.0, 10.0]})
    out = adjust.adjust_frame(df, [(D(2020, 2, 1), 2.0), (D(2020, 4, 1), 1.5)])
    assert out["adjustment_factor"].to_list() == [pytest.approx(1 / 3.0), 1.0]


def test_adjust_frame_never_exceeds_nothing_beyond_events() -> None:
    """A price before ALL events carries the product of every inverse factor."""
    df = pl.DataFrame({"trade_date": [D(2010, 1, 1)], "close": [100.0]})
    out = adjust.adjust_frame(df, [(D(2020, 1, 1), 1.335), (D(2021, 1, 1), 1.2)])
    assert out["adjustment_factor"].to_list() == [pytest.approx(1 / 1.602)]


def test_adjust_frame_no_events() -> None:
    df = pl.DataFrame({"trade_date": [D(2020, 1, 1)], "close": [10.0]})
    out = adjust.adjust_frame(df, [])
    assert out["adjustment_factor"].to_list() == [1.0]


# ------------------------------------------------------------ cross-check

def test_cross_check_agreement() -> None:
    rows = [
        {"symbol": "A", "ex_date": D(2020, 1, 1), "factor": 1.335,
         "cause": "bonus", "source": "s", "book_close_date": D(2019, 12, 30),
         "bonus_pct": 33.5, "built_at": adjust.utcnow()},
        {"symbol": "B", "ex_date": D(2020, 1, 1), "factor": 1.10,
         "cause": "bonus", "source": "s", "book_close_date": D(2019, 12, 30),
         "bonus_pct": 33.5, "built_at": adjust.utcnow()},
    ]
    df = pl.DataFrame(rows, schema=adjust.FACTORS_SCHEMA)
    out = adjust.cross_check_factors(df)
    assert out["bonus_events"] == 2 and out["agree"] == 1
    assert out["agreement_pct"] == 50.0


def test_coverage_counts_causes() -> None:
    rows = [
        {"symbol": "A", "ex_date": D(2020, 1, 1), "factor": 1.3, "cause": "bonus",
         "source": "s", "book_close_date": None, "bonus_pct": 30.0,
         "built_at": adjust.utcnow()},
        {"symbol": "A", "ex_date": D(2020, 2, 1), "factor": 9.0, "cause": "unknown",
         "source": "s", "book_close_date": None, "bonus_pct": None,
         "built_at": adjust.utcnow()},
    ]
    df = pl.DataFrame(rows, schema=adjust.FACTORS_SCHEMA)
    cov = adjust.coverage(df)
    assert cov["symbols_with_factors"] == 1 and cov["events"] == 2
    assert cov["by_cause"] == {"bonus": 1, "unknown": 1}
    assert cov["unknown_top10"][0]["factor"] == 9.0


# --------------------------------------------------------- real data (6B)

def test_nabil_bonus_events_are_covered_by_factors() -> None:
    """The 6B corporate actions for NABIL exist; build_factors must find the
    33.5% step in the real nepsetrading series (dev fallback path)."""
    if not adjust.nt_path("NABIL", adjust.NT_ADJUSTED).exists():
        pytest.skip("raw nepsetrading series not present")
    series = adjust.symbol_series("NABIL", allow_nt_fallback=True)
    assert series is not None and series.height > 1000
    steps = adjust.ratio_steps(series)
    dates = {s["ex_date"] for s in steps}
    assert D(2020, 12, 30) in dates  # the 33.5% bonus
    hit = next(s for s in steps if s["ex_date"] == D(2020, 12, 30))
    assert hit["factor"] == pytest.approx(1.335, rel=0.01)


def test_bonus_only_covers_events_before_series_start(tmp_path, monkeypatch) -> None:
    """A symbol whose ratio series starts in 2019 still needs its earlier
    (pre-coverage) bonus events, and must not double-count the ones inside
    the coverage."""
    raw = tmp_path / "raw"
    adj_dir = raw / "nepsetrading" / adjust.NT_ADJUSTED
    adj_dir.mkdir(parents=True)
    # A: ratio series 2019-01-02 .. 2019-02-01 with one step
    dates = [D(2019, 1, 2) + dt.timedelta(days=i) for i in range(20)]
    ratios = [1.0] * 10 + [1.2] * 10
    pl.DataFrame({"date": dates,
                  "close": [100.0] * 20,
                  "adj_close": [100.0 * r for r in ratios]}).write_parquet(
        adj_dir / "A.parquet")
    un_dir = raw / "nepsetrading" / adjust.NT_UNADJUSTED
    un_dir.mkdir(parents=True)
    pl.DataFrame({"date": dates, "close": [100.0] * 20}).write_parquet(
        un_dir / "A.parquet")

    # bonuses: one before the series (2010), one inside it (2019)
    acts = pl.DataFrame({
        "symbol": ["A", "A"],
        "action_type": ["bonus", "bonus"],
        "open_date": [D(2010, 1, 5), D(2019, 1, 10)],
        "ratio": ["1:0.1000", "1:0.2000"],
        "book_close_date": [D(2010, 1, 4), D(2019, 1, 9)],
    }, schema={"symbol": pl.String, "action_type": pl.String, "open_date": pl.Date,
               "ratio": pl.String, "book_close_date": pl.Date})
    monkeypatch.setattr(adjust, "corporate_actions", lambda: acts)
    monkeypatch.setattr(adjust, "trading_dates",
                        lambda **k: [D(2010, 1, 6), D(2019, 1, 10)] + dates)
    monkeypatch.setattr(adjust, "symbol_series",
                        lambda s, allow_nt_fallback=False: pl.DataFrame(
                            {"date": dates, "close": [100.0] * 20,
                             "adj_close": [100.0 * r for r in ratios],
                             "ratio": ratios}))
    monkeypatch.setattr(adjust, "label_cause",
                        lambda s, d, a, c: ("bonus", d, 20.0))

    df = adjust.build_factors(symbols=["A"], progress_every=0)
    by_source = {r["source"]: r["len"] for r in df.group_by("source").len()
                 .iter_rows(named=True)}
    assert "corporate_actions" in by_source  # the pre-2010 bonus is included
    assert by_source["corporate_actions"] == 1  # exactly one, no double count
    early = df.filter(pl.col("source") == "corporate_actions")
    assert early["ex_date"].to_list() == [D(2010, 1, 6)]
    assert early["factor"].to_list() == [pytest.approx(1.1)]


def test_every_price_column_scales_by_the_same_factor() -> None:
    """open, open_fixed, high, low, close and prev_close must all be divided
    by the identical factor (open_fixed is a price, step 5D)."""
    raw_close, raw_open, raw_fixed = 900.0, 910.0, 908.0
    raw_high, raw_low, raw_prev = 920.0, 895.0, 880.0
    df = pl.DataFrame({
        "trade_date": [D(2020, 1, 1), D(2020, 2, 1), D(2020, 3, 1)],
        "open": [raw_open] * 3, "open_fixed": [raw_fixed] * 3,
        "high": [raw_high] * 3, "low": [raw_low] * 3,
        "close": [raw_close] * 3, "prev_close": [raw_prev] * 3,
        "volume": [1000] * 3, "turnover": [1e6] * 3,
    })
    out = adjust.adjust_frame(df, [(D(2020, 2, 1), 1.335)])
    f = out["adjustment_factor"].to_list()
    for col, raw in (("open", raw_open), ("open_fixed", raw_fixed),
                     ("high", raw_high), ("low", raw_low),
                     ("close", raw_close), ("prev_close", raw_prev)):
        vals = out[col].to_list()
        # same factor on every price column, row by row
        for got, factor in zip(vals, f):
            assert got == pytest.approx(raw * factor), col
        # and the ratio to close is unchanged by the adjustment
        ratios = {round(v / c, 12) for v, c in zip(vals, out["close"].to_list())}
        assert len(ratios) == 1, col
    # turnover is never scaled
    assert out["turnover"].to_list() == [1e6] * 3


def test_write_and_read_factors_roundtrip(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(config, "CLEAN_DIR", tmp_path)
    df = pl.DataFrame([{"symbol": "A", "ex_date": D(2020, 1, 1), "factor": 1.2,
                        "cause": "bonus", "source": "s", "book_close_date": None,
                        "bonus_pct": 20.0, "built_at": adjust.utcnow()}],
                      schema=adjust.FACTORS_SCHEMA)
    path = adjust.write_factors(df)
    assert path.endswith("adjustment_factors/data.parquet")
    assert adjust.read_factors().height == 1
