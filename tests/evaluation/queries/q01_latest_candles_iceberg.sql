-- Last 30 one-minute candles for a ticker, iceberg database.
SELECT ticker_symbol, window_start, open, high, low, close, volume
FROM etl_prototype_demo_iceberg.aggregated_1m
WHERE ticker_symbol = 'AMZN'
ORDER BY window_start DESC
LIMIT 30;
