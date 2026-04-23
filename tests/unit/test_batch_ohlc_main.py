"""Tests for glue_common.batch_ohlc_main."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import pytest
from pyspark.sql import Row

from glue_common.batch_ohlc_main import (
    BatchOhlcArgs,
    _read_raw,  # pyright: ignore[reportPrivateUsage]
    run,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


@dataclass
class _Writes:
    """Recorder of what run() asked to write."""

    calls: list[tuple[str, str, int]] = field(default_factory=list)  # type: ignore[assignment]


@pytest.fixture
def raw_df(spark: SparkSession) -> DataFrame:
    base = datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC)
    rows = [
        Row(
            ticker_symbol="AMZN",
            sector="TECH",
            price=100.0 + i,
            change=0.0,
            event_timestamp=base + timedelta(seconds=i * 10),
        )
        for i in range(12)
    ]
    return spark.createDataFrame(rows)  # type: ignore[return-value]


def _make_args(load_data_mode: str, target_databases: str) -> BatchOhlcArgs:
    return BatchOhlcArgs(
        JOB_NAME="test-job",
        LOAD_DATA_MODE=load_data_mode,
        SOURCE_DATABASE="etl_prototype_demo_parquet_projection",
        SOURCE_TABLE="raw",
        TARGET_DATABASES=target_databases,
        TARGET_TABLE_PREFIX="aggregated",
        TIMEFRAMES="1m",
        BUCKET_NAME="etl-prototype-demo-bucket",
    )


# ---------------------------------------------------------------------------
# _read_raw: verify each LOAD_DATA_MODE picks the right read API
# ---------------------------------------------------------------------------


def test_read_raw_parquet_calls_glue_from_options(raw_df: DataFrame, spark: SparkSession) -> None:
    glue_context = MagicMock()
    dyf = MagicMock()
    dyf.toDF.return_value = raw_df
    glue_context.create_dynamic_frame.from_options.return_value = dyf

    result = _read_raw(_make_args("parquet", "any"), spark=spark, glue_context=glue_context)

    glue_context.create_dynamic_frame.from_options.assert_called_once()
    call_kwargs = glue_context.create_dynamic_frame.from_options.call_args.kwargs
    assert call_kwargs["connection_type"] == "s3"
    assert call_kwargs["format"] == "parquet"
    assert result.count() == 12  # noqa: PLR2004


def test_read_raw_spark_calls_spark_read_parquet(
    raw_df: DataFrame,
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    glue_context = MagicMock()
    fake_reader = MagicMock()
    fake_reader.parquet.return_value = raw_df

    from pyspark.sql import SparkSession as _SparkSession  # noqa: PLC0415

    monkeypatch.setattr(_SparkSession, "read", property(lambda _self: fake_reader))

    result = _read_raw(_make_args("spark", "any"), spark=spark, glue_context=glue_context)

    fake_reader.parquet.assert_called_once()
    glue_context.create_dynamic_frame.from_options.assert_not_called()
    assert result.count() == 12  # noqa: PLR2004


def test_read_raw_iceberg_calls_glue_from_catalog(raw_df: DataFrame, spark: SparkSession) -> None:
    glue_context = MagicMock()
    dyf = MagicMock()
    dyf.toDF.return_value = raw_df
    glue_context.create_dynamic_frame.from_catalog.return_value = dyf

    result = _read_raw(
        _make_args("iceberg", "any"),
        spark=spark,
        glue_context=glue_context,
    )

    glue_context.create_dynamic_frame.from_catalog.assert_called_once_with(
        database="etl_prototype_demo_parquet_projection",
        table_name="raw",
    )
    assert result.count() == 12  # noqa: PLR2004


# ---------------------------------------------------------------------------
# run: verify orchestration (read_raw_fn injected, write_fn called per pair)
# ---------------------------------------------------------------------------


def test_run_invokes_read_raw_fn_once_and_writes_per_target(
    raw_df: DataFrame,
    spark: SparkSession,
) -> None:
    glue_context = MagicMock()
    writes = _Writes()
    read_calls: list[BatchOhlcArgs] = []

    def fake_read_raw(args: BatchOhlcArgs, spark: SparkSession, glue_context: object) -> DataFrame:  # noqa: ARG001
        read_calls.append(args)
        return raw_df

    def fake_write(df: DataFrame, target_database: str, target_table: str) -> None:
        writes.calls.append((target_database, target_table, df.count()))

    run(
        _make_args("parquet", "etl_prototype_demo_iceberg,etl_prototype_demo_parquet_projection"),
        spark=spark,
        glue_context=glue_context,
        read_raw_fn=fake_read_raw,
        write_fn=fake_write,
    )

    assert len(read_calls) == 1
    assert len(writes.calls) == 2  # noqa: PLR2004
    assert {c[0] for c in writes.calls} == {
        "etl_prototype_demo_iceberg",
        "etl_prototype_demo_parquet_projection",
    }
    assert all(c[1] == "aggregated_1m" for c in writes.calls)


def test_run_multi_timeframe_writes_per_tf_per_target(
    raw_df: DataFrame,
    spark: SparkSession,
) -> None:
    glue_context = MagicMock()
    writes = _Writes()

    def fake_read_raw(args: BatchOhlcArgs, spark: SparkSession, glue_context: object) -> DataFrame:  # noqa: ARG001
        return raw_df

    def fake_write(df: DataFrame, target_database: str, target_table: str) -> None:
        writes.calls.append((target_database, target_table, df.count()))

    args = _make_args("parquet", "db1,db2")
    args.TIMEFRAMES = "1m,5m"

    run(
        args,
        spark=spark,
        glue_context=glue_context,
        read_raw_fn=fake_read_raw,
        write_fn=fake_write,
    )

    assert len(writes.calls) == 4  # noqa: PLR2004
    table_names = {c[1] for c in writes.calls}
    assert table_names == {"aggregated_1m", "aggregated_5m"}
