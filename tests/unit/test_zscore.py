"""Tests for glue_common.zscore.ZScoreDetector."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from glue_common.zscore import ZScoreDetector


@pytest.fixture
def prices_with_spike(spark: SparkSession) -> DataFrame:
    base = datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC)
    rows = [
        Row(
            ticker_symbol="X",
            sector="S",
            price=100.0 + (i % 2) * 0.1,
            change=0.0,
            event_timestamp=base + timedelta(seconds=i),
        )
        for i in range(20)
    ]
    rows.append(
        Row(
            ticker_symbol="X",
            sector="S",
            price=150.0,
            change=50.0,
            event_timestamp=base + timedelta(seconds=21),
        )
    )
    return spark.createDataFrame(rows)  # type: ignore[return-value]


def test_zscore_flags_spike(prices_with_spike: DataFrame) -> None:
    detector = ZScoreDetector(window_minutes=5, z_threshold=2.5)
    result = detector.detect(prices_with_spike).collect()

    assert any(abs(r["z_score"]) >= 2.5 and r["price"] == 150.0 for r in result)  # noqa: PLR2004
