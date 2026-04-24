"""Orchestrator for the batch OHLC Glue job.

Exposes ``run(args, spark, glue_context, read_raw_fn, write_fn)`` usable both
from the Glue runtime (thin wrapper in ``src/glue_jobs/batch_ohlc.py``) and
from pytest (injecting ``read_raw_fn`` and ``write_fn``).
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pyspark.sql import functions as F  # noqa: N812

from glue_common.config import derive_target_table, parse_target_databases, parse_timeframes
from glue_common.ohlc import OhlcAggregator

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyspark.sql import DataFrame, SparkSession


@dataclass
class BatchOhlcArgs:
    """Arguments consumed by the batch OHLC orchestrator."""

    JOB_NAME: str
    LOAD_DATA_MODE: str
    SOURCE_DATABASE: str
    SOURCE_TABLE: str
    TARGET_DATABASES: str
    TARGET_TABLE_PREFIX: str
    TIMEFRAMES: str
    BUCKET_NAME: str


_TIMEFRAME_TO_WINDOW = {
    "1m": "1 minute",
    "5m": "5 minutes",
    "1h": "1 hour",
    "1d": "1 day",
}


def _timeframe_to_window(tf: str) -> str:
    if tf not in _TIMEFRAME_TO_WINDOW:
        msg = f"unsupported timeframe: {tf!r}"
        raise ValueError(msg)
    return _TIMEFRAME_TO_WINDOW[tf]


def _read_raw(
    args: BatchOhlcArgs,
    spark: SparkSession,
    glue_context: object,
) -> DataFrame:
    parquet_path = f"s3://{args.BUCKET_NAME}/parquet_projection/{args.SOURCE_TABLE}/"
    mode = args.LOAD_DATA_MODE
    if mode == "parquet":
        dyf = glue_context.create_dynamic_frame.from_options(  # type: ignore[attr-defined]
            connection_type="s3",
            connection_options={"paths": [parquet_path]},
            format="parquet",
        )
        df: DataFrame = dyf.toDF()
    elif mode == "spark":
        df = spark.read.parquet(parquet_path)
    elif mode == "iceberg":
        dyf = glue_context.create_dynamic_frame.from_catalog(  # type: ignore[attr-defined]
            database=args.SOURCE_DATABASE,
            table_name=args.SOURCE_TABLE,
        )
        df = dyf.toDF()
    else:
        msg = f"unknown LOAD_DATA_MODE: {mode!r}"
        raise ValueError(msg)

    # Raw schema keeps event_timestamp as string (Hive serde in Firehose does not
    # parse ISO 8601 with T/timezone); cast to timestamp here so downstream Spark
    # windowing functions work.
    return df.withColumn("event_timestamp", F.to_timestamp(F.col("event_timestamp")))


def run(
    args: BatchOhlcArgs,
    spark: SparkSession,
    glue_context: object,
    read_raw_fn: Callable[[BatchOhlcArgs, SparkSession, object], DataFrame],
    write_fn: Callable[[DataFrame, str, str], None],
) -> None:
    """Execute the batch OHLC pipeline.

    Reads raw once (caches), computes OHLC per timeframe, writes each aggregated
    DataFrame to each target database via ``write_fn(df, database, table_name)``.

    Args:
        args: Resolved job arguments.
        spark: Active SparkSession.
        glue_context: GlueContext instance (or mock in tests).
        read_raw_fn: Callable that reads and returns the raw DataFrame.
        write_fn: Callable that writes an aggregated DataFrame to a target.
    """
    timeframes = parse_timeframes(args.TIMEFRAMES)
    target_databases = parse_target_databases(args.TARGET_DATABASES)

    raw_df = read_raw_fn(args, spark, glue_context).cache()

    for tf in timeframes:
        aggregator = OhlcAggregator(window_duration=_timeframe_to_window(tf))
        agg_df = aggregator.aggregate(raw_df)
        table_name = derive_target_table(args.TARGET_TABLE_PREFIX, tf)
        for target_db in target_databases:
            write_fn(agg_df, target_db, table_name)


def _cli_entrypoint() -> None:  # pyright: ignore[reportUnusedFunction]
    """Entrypoint invoked by the thin wrapper under Glue runtime."""
    from awsglue.context import GlueContext  # type: ignore[import-not-found]  # noqa: PLC0415
    from awsglue.job import Job  # type: ignore[import-not-found]  # noqa: PLC0415
    from awsglue.utils import getResolvedOptions  # type: ignore[import-not-found]  # noqa: PLC0415
    from pyspark.context import SparkContext  # noqa: PLC0415

    raw_args = getResolvedOptions(  # type: ignore[misc]
        sys.argv,
        [
            "JOB_NAME",
            "LOAD_DATA_MODE",
            "SOURCE_DATABASE",
            "SOURCE_TABLE",
            "TARGET_DATABASES",
            "TARGET_TABLE_PREFIX",
            "TIMEFRAMES",
            "BUCKET_NAME",
        ],
    )
    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)  # type: ignore[misc]
    spark = glue_context.spark_session  # type: ignore[misc]
    # Iceberg catalog setup (spark.sql.extensions, spark.sql.catalog.glue_catalog.*,
    # spark.sql.defaultCatalog) is applied by Glue from --conf in default_arguments
    # before SparkSession startup; nothing to configure here at runtime.
    job = Job(glue_context)  # type: ignore[misc]
    job.init(raw_args["JOB_NAME"], raw_args)  # type: ignore[misc]

    args = BatchOhlcArgs(**{k: raw_args[k] for k in BatchOhlcArgs.__annotations__})  # type: ignore[misc]

    def write_fn(df: DataFrame, target_database: str, target_table: str) -> None:
        if "iceberg" in target_database:
            df.createOrReplaceTempView("_agg_src")
            spark.sql(  # type: ignore[misc]
                f"MERGE INTO {target_database}.{target_table} t "
                f"USING _agg_src s "
                f"ON t.ticker_symbol = s.ticker_symbol AND t.window_start = s.window_start "
                f"WHEN NOT MATCHED THEN INSERT * ",
            )
        else:
            # Partition keys must match the projection schema in the Glue table:
            # year (int, 4 digits), month/day/hour (string, 2 digits).
            out_path = f"s3://{args.BUCKET_NAME}/parquet_projection/{target_table}/"
            df_with_partitions = (
                df.withColumn("year", F.year(F.col("window_start")))
                .withColumn("month", F.date_format(F.col("window_start"), "MM"))
                .withColumn("day", F.date_format(F.col("window_start"), "dd"))
                .withColumn("hour", F.date_format(F.col("window_start"), "HH"))
            )
            df_with_partitions.write.mode("append").partitionBy(
                "year",
                "month",
                "day",
                "hour",
            ).parquet(out_path)

    run(args, spark=spark, glue_context=glue_context, read_raw_fn=_read_raw, write_fn=write_fn)  # type: ignore[misc]
    job.commit()  # type: ignore[misc]
