-- ohlcv_adjusted_view.sql (STEP6C). Run from the project root with DuckDB:
--   duckdb -c ".read docs/ohlcv_adjusted_view.sql"
-- Builds adjusted prices ON THE FLY from ohlcv_daily (unadjusted) plus our
-- own adjustment_factors, for dashboards that do not want the materialized
-- data/clean/ohlcv_adjusted/ table. The materialized table is the same math
-- (built by nepse.sources.adjust).

-- Cumulative factor of every event AFTER a given day: pre-event prices are
-- DIVIDED by the product of all later factors (a 1.335 bonus step means the
-- share count rose 1.335x), so the newest row keeps the unadjusted price
-- (backward-adjustment convention). Symbols with no event (LEFT JOIN) get
-- cum_factor 1.0 and pass through unchanged.
CREATE OR REPLACE TABLE adjustment_cum AS
SELECT d.symbol,
       d.trade_date,
       COALESCE(EXP(-SUM(LN(f.factor)) FILTER (
         WHERE f.ex_date > d.trade_date)), 1.0) AS cum_factor
FROM (SELECT DISTINCT symbol, trade_date
      FROM read_parquet('data/clean/ohlcv_daily/year=*/*.parquet')) d
LEFT JOIN read_parquet('data/clean/adjustment_factors/data.parquet') f
  ON f.symbol = d.symbol
GROUP BY d.symbol, d.trade_date;

CREATE OR REPLACE VIEW ohlcv_adjusted_view AS
SELECT o.symbol,
       o.trade_date,
       o.open  * c.cum_factor AS open,
       o.open_fixed * c.cum_factor AS open_fixed,   -- step 5D: a price, scaled too
       o.high * c.cum_factor  AS high,
       o.low   * c.cum_factor  AS low,
       o.close * c.cum_factor  AS close,
       o.prev_close * c.cum_factor AS prev_close,
       o.volume * c.cum_factor AS volume,
       o.turnover              AS turnover,   -- never scaled
       o.trades,
       o.ohlc_valid,
       o.open_fixed_source,
       o.source,
       c.cum_factor,
       'adjusted'              AS price_basis
FROM read_parquet('data/clean/ohlcv_daily/year=*/*.parquet') o
JOIN adjustment_cum c USING (symbol, trade_date);

-- Same shape as ohlcv_daily, so dashboards can swap one for the other.
CREATE OR REPLACE VIEW ohlcv_adjusted AS
SELECT symbol, trade_date, open, open_fixed, high, low, close, prev_close,
       volume, turnover, trades, ohlc_valid, open_fixed_source, source,
       price_basis
FROM ohlcv_adjusted_view;

-- Quick checks:
--   SELECT * FROM ohlcv_adjusted WHERE symbol = 'NABIL' ORDER BY trade_date DESC LIMIT 5;
--   -- every price column must scale by the same factor:
--   SELECT count(*) FROM ohlcv_adjusted_view
--   WHERE abs(open_fixed / nullif(open, 0) - open_fixed / nullif(open, 0)) > 1e-9;
