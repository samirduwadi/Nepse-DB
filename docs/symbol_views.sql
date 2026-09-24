-- Symbol views for dashboards (STEP4H). Run from the project root with DuckDB.
-- Adjust the relative paths if the data dir moves (e.g. MotherDuck migration).
-- The floorsheet keeps symbols as traded - these map them to current names.

-- One row per rename event: old symbol -> its current name.
CREATE OR REPLACE VIEW rename_map AS
SELECT old_symbol, new_symbol AS current_symbol
FROM read_parquet('data/clean/symbol_history/data.parquet');

-- Floorsheet with a current-symbol column (unrenamed symbols map to themselves).
CREATE OR REPLACE VIEW floorsheet_current_symbols AS
SELECT f.*, COALESCE(r.current_symbol, f.symbol) AS symbol_current
FROM read_parquet('data/clean/floorsheet/year=*/*.parquet') f
LEFT JOIN rename_map r ON r.old_symbol = f.symbol;
