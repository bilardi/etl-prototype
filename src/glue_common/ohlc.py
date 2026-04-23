"""OHLC candle aggregation for stock ticker DataFrames."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812


class OhlcAggregator:
    """Aggregate ticks into OHLC candles over a time window."""

    def __init__(self, window_duration: str) -> None:
        """Create an aggregator.

        Args:
            window_duration: Spark window string (e.g. ``"1 minute"``, ``"5 minutes"``).
        """
        self._window_duration = window_duration

    def aggregate(self, df: DataFrame) -> DataFrame:
        """Group by ticker + window and compute OHLC + volume.

        Input schema (required columns): ticker_symbol, sector, price, event_timestamp.
        Output schema: ticker_symbol, sector, window_start, window_end,
        open, high, low, close, volume.
        """
        windowed = df.groupBy(
            F.col("ticker_symbol"),
            F.col("sector"),
            F.window(F.col("event_timestamp"), self._window_duration),
        ).agg(
            F.first("price").alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.last("price").alias("close"),
            F.count(F.lit(1)).alias("volume"),
        )
        return windowed.select(
            "ticker_symbol",
            "sector",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "open",
            "high",
            "low",
            "close",
            "volume",
        )
