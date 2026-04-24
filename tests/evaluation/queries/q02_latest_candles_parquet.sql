-- Last 30 one-minute candles for a ticker, parquet_projection database.
-- Uses projection partition filters to prune scanned data.
SELECT ticker_symbol, window_start, open, high, low, close, volume
FROM etl_prototype_demo_parquet_projection.aggregated_1m
WHERE ticker_symbol = 'AMZN'
ORDER BY window_start DESC
LIMIT 30;
