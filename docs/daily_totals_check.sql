-- daily_totals_check.sql (STEP4L). Run from the project root with DuckDB:
--   duckdb -c ".read docs/daily_totals_check.sql"
-- Compares clean floorsheet (count, sum qty, sum amount, PLUS its rejects
-- for that day) against each source's reported daily totals from
-- data/clean/floorsheet_daily_totals/. Flags relative differences above 0.1%.
-- Days with no trading (source trades=0, nothing in clean) pass as ok;
-- a missing source row yields NULL diffs (nothing to compare yet).

WITH clean AS (
  SELECT trade_date AS d, COUNT(*) AS n,
         SUM(quantity) AS q, SUM(amount) AS a
  FROM read_parquet('data/clean/floorsheet/year=*/*.parquet')
  GROUP BY 1
),
rej AS (
  SELECT trade_date AS d, COUNT(*) AS n,
         SUM(quantity) AS q, SUM(amount) AS a
  FROM read_parquet('data/rejects/floorsheet/*.parquet')
  GROUP BY 1
),
have AS (
  SELECT COALESCE(c.d, r.d) AS d,
         COALESCE(c.n, 0) + COALESCE(r.n, 0) AS n,
         COALESCE(c.q, 0) + COALESCE(r.q, 0) AS q,
         COALESCE(c.a, 0) + COALESCE(r.a, 0) AS a
  FROM clean c FULL OUTER JOIN rej r ON c.d = r.d
),
tot AS (
  SELECT trade_date AS d, source, trades, quantity AS q, amount AS a
  FROM read_parquet('data/clean/floorsheet_daily_totals/*.parquet')
),
cmp AS (
  SELECT COALESCE(h.d, t.d) AS trade_date,
         h.n AS have_trades, h.q AS have_qty, h.a AS have_amt,
         MAX(t.trades) FILTER (WHERE t.source = 'merolagani') AS ml_trades,
         MAX(t.q) FILTER (WHERE t.source = 'merolagani') AS ml_qty,
         MAX(t.a) FILTER (WHERE t.source = 'merolagani') AS ml_amt,
         MAX(t.trades) FILTER (WHERE t.source = 'sharehub') AS sh_trades,
         MAX(t.q) FILTER (WHERE t.source = 'sharehub') AS sh_qty,
         MAX(t.a) FILTER (WHERE t.source = 'sharehub') AS sh_amt,
         MAX(t.trades) FILTER (WHERE t.source = 'nepsetrading') AS nt_trades,
         MAX(t.q) FILTER (WHERE t.source = 'nepsetrading') AS nt_qty,
         MAX(t.a) FILTER (WHERE t.source = 'nepsetrading') AS nt_amt
  FROM have h FULL OUTER JOIN tot t ON h.d = t.d
  GROUP BY 1, 2, 3, 4
),
pct AS (
  SELECT *,
    ABS(have_trades - ml_trades) / NULLIF(ml_trades, 0)::DOUBLE AS ml_n,
    ABS(have_qty - ml_qty) / NULLIF(ml_qty, 0)::DOUBLE AS ml_q,
    ABS(have_amt - ml_amt) / NULLIF(ml_amt, 0)::DOUBLE AS ml_a,
    ABS(have_trades - sh_trades) / NULLIF(sh_trades, 0)::DOUBLE AS sh_n,
    ABS(have_qty - sh_qty) / NULLIF(sh_qty, 0)::DOUBLE AS sh_q,
    ABS(have_amt - sh_amt) / NULLIF(sh_amt, 0)::DOUBLE AS sh_a,
    ABS(have_trades - nt_trades) / NULLIF(nt_trades, 0)::DOUBLE AS nt_n,
    ABS(have_qty - nt_qty) / NULLIF(nt_qty, 0)::DOUBLE AS nt_q,
    ABS(have_amt - nt_amt) / NULLIF(nt_amt, 0)::DOUBLE AS nt_a
  FROM cmp
)
SELECT trade_date, have_trades, have_qty, have_amt,
       ml_trades, ml_qty, ml_amt, sh_trades, sh_qty, sh_amt,
       nt_trades, nt_qty, nt_amt,
       ROUND(100 * ml_n, 3) AS ml_pct, ROUND(100 * sh_n, 3) AS sh_pct,
       ROUND(100 * nt_n, 3) AS nt_pct,
       CASE WHEN COALESCE(ml_n, 0) > 0.001 OR COALESCE(ml_q, 0) > 0.001
                 OR COALESCE(ml_a, 0) > 0.001 OR COALESCE(sh_n, 0) > 0.001
                 OR COALESCE(sh_q, 0) > 0.001 OR COALESCE(sh_a, 0) > 0.001
                 OR COALESCE(nt_n, 0) > 0.001 OR COALESCE(nt_q, 0) > 0.001
                 OR COALESCE(nt_a, 0) > 0.001
            THEN 'CHECK' ELSE 'ok' END AS verdict
FROM pct
ORDER BY trade_date;
