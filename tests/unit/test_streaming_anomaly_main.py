"""Tests for glue_common.streaming_anomaly_main."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from glue_common.streaming_anomaly_main import StreamingAnomalyArgs, run


@pytest.fixture
def stream_df(spark: SparkSession) -> DataFrame:
    base = datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC)
    rows = [
        Row(
            ticker_symbol="X",
            sector="S",
            price=100.0,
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


def test_run_calls_write_fn_for_each_target_db(stream_df: DataFrame, spark: SparkSession) -> None:
    glue_context = MagicMock()
    writes: list[tuple[str, str, int]] = []

    def read_stream_fn(_args: StreamingAnomalyArgs) -> DataFrame:
        return stream_df

    def write_fn(df: DataFrame, target_database: str, target_table: str) -> None:
        writes.append((target_database, target_table, df.count()))

    args = StreamingAnomalyArgs(
        JOB_NAME="test",
        STREAM_NAME="test-stream",
        TARGET_DATABASES="db_iceberg,db_parquet",
        TARGET_TABLE="anomalies",
        BUCKET_NAME="b",
        WINDOW_MINUTES=5,
        Z_THRESHOLD=2.5,
    )

    run(
        args,
        spark=spark,
        glue_context=glue_context,
        read_stream_fn=read_stream_fn,
        write_fn=write_fn,
    )

    assert len(writes) == 2  # noqa: PLR2004
    assert {w[0] for w in writes} == {"db_iceberg", "db_parquet"}
    assert all(w[1] == "anomalies" for w in writes)
    assert all(w[2] >= 1 for w in writes)
