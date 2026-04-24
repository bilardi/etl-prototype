-- Anomalies detected today per ticker, both databases unioned.
-- Returns an empty result set when the streaming job has not populated
-- the anomalies tables yet.
SELECT 'iceberg' AS src, ticker_symbol, event_timestamp, price, z_score
FROM etl_prototype_demo_iceberg.anomalies
WHERE date(event_timestamp) = current_date
UNION ALL
SELECT 'parquet_projection' AS src, ticker_symbol, event_timestamp, price, z_score
FROM etl_prototype_demo_parquet_projection.anomalies
WHERE date(event_timestamp) = current_date
ORDER BY event_timestamp DESC
LIMIT 100;
