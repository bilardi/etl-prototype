"""Rolling z-score anomaly detection for stock ticker DataFrames."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.window import Window


class ZScoreDetector:
    """Flag prices whose rolling z-score exceeds a threshold.

    For static (batch) DataFrames we use a Spark Window expression partitioned by
    ticker_symbol and ordered by event_timestamp, with a sliding bound expressed
    in seconds. For streaming DataFrames, use ``detect_stream`` (Phase 3).
    """

    def __init__(self, window_minutes: int, z_threshold: float) -> None:
        """Create detector.

        Args:
            window_minutes: Rolling window size in minutes.
            z_threshold: Absolute z-score threshold above which a row is an anomaly.
        """
        self._window_seconds = window_minutes * 60
        self._threshold = z_threshold

    def detect(self, df: DataFrame) -> DataFrame:
        """Compute rolling mean/stdev and emit rows exceeding the z-score threshold.

        Args:
            df: Input with columns ticker_symbol, sector, price, event_timestamp.

        Returns:
            DataFrame with anomaly rows and enriched z-score columns.
        """
        ts_seconds = F.col("event_timestamp").cast("long")
        rolling = (
            Window.partitionBy("ticker_symbol")
            .orderBy(ts_seconds)
            .rangeBetween(-self._window_seconds, 0)
        )
        enriched = df.select(
            "ticker_symbol",
            "sector",
            "price",
            "event_timestamp",
            F.avg("price").over(rolling).alias("rolling_mean"),
            F.stddev_pop("price").over(rolling).alias("rolling_stdev"),
        )
        scored = enriched.withColumn(
            "z_score",
            F.when(
                F.col("rolling_stdev").isNull() | (F.col("rolling_stdev") == 0),
                F.lit(0.0),
            ).otherwise((F.col("price") - F.col("rolling_mean")) / F.col("rolling_stdev")),
        )
        return scored.filter(F.abs(F.col("z_score")) >= F.lit(self._threshold))
