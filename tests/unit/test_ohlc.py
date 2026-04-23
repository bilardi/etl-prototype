"""Tests for glue_common.ohlc.OhlcAggregator."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from glue_common.ohlc import OhlcAggregator


@pytest.fixture
def sample_df(spark: SparkSession) -> DataFrame:
    """Five ticks for AMZN within a one-minute window."""
    base = datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC)
    rows = [
        Row(
            ticker_symbol="AMZN",
            sector="TECH",
            price=100.0,
            change=0.0,
            event_timestamp=base.replace(second=5),
        ),
        Row(
            ticker_symbol="AMZN",
            sector="TECH",
            price=102.0,
            change=2.0,
            event_timestamp=base.replace(second=15),
        ),
        Row(
            ticker_symbol="AMZN",
            sector="TECH",
            price=98.0,
            change=-4.0,
            event_timestamp=base.replace(second=25),
        ),
        Row(
            ticker_symbol="AMZN",
            sector="TECH",
            price=101.0,
            change=3.0,
            event_timestamp=base.replace(second=35),
        ),
        Row(
            ticker_symbol="AMZN",
            sector="TECH",
            price=99.5,
            change=-1.5,
            event_timestamp=base.replace(second=55),
        ),
    ]
    return spark.createDataFrame(rows)  # type: ignore[return-value]


def test_ohlc_1m_produces_single_candle(sample_df: DataFrame) -> None:
    agg = OhlcAggregator(window_duration="1 minute")
    result = agg.aggregate(sample_df).collect()

    assert len(result) == 1
    candle = result[0]
    assert candle["ticker_symbol"] == "AMZN"
    assert candle["open"] == 100.0  # noqa: PLR2004
    assert candle["high"] == 102.0  # noqa: PLR2004
    assert candle["low"] == 98.0  # noqa: PLR2004
    assert candle["close"] == 99.5  # noqa: PLR2004
    assert candle["volume"] == 5  # noqa: PLR2004


def test_ohlc_5m_spans_multiple_1m_windows(spark: SparkSession) -> None:
    base = datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC)
    rows = [
        Row(
            ticker_symbol="TSLA",
            sector="AUTO",
            price=200.0 + i,
            change=1.0,
            event_timestamp=base + timedelta(seconds=i * 60),
        )
        for i in range(8)
    ]
    df: DataFrame = spark.createDataFrame(rows)  # type: ignore[assignment]
    agg = OhlcAggregator(window_duration="5 minutes")
    result = sorted(agg.aggregate(df).collect(), key=lambda r: r["window_start"])

    assert len(result) == 2  # noqa: PLR2004
    assert result[0]["volume"] == 5  # noqa: PLR2004
    assert result[1]["volume"] == 3  # noqa: PLR2004
