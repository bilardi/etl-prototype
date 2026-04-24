-- Compare aggregated_1m row counts between the two storage modes.
-- If the batch job wrote to both databases in the same run, counts should match.
SELECT
  (SELECT COUNT(*) FROM etl_prototype_demo_iceberg.aggregated_1m) AS iceberg_count,
  (SELECT COUNT(*) FROM etl_prototype_demo_parquet_projection.aggregated_1m) AS parquet_count;
