"""Orchestrator for the streaming anomaly Glue job."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING

from glue_common.config import parse_target_databases
from glue_common.zscore import ZScoreDetector

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyspark.sql import DataFrame, SparkSession


@dataclass
class StreamingAnomalyArgs:
    """Arguments consumed by the streaming anomaly orchestrator."""

    JOB_NAME: str
    STREAM_NAME: str
    TARGET_DATABASES: str
    TARGET_TABLE: str
    BUCKET_NAME: str
    WINDOW_MINUTES: int
    Z_THRESHOLD: float


def run(
    args: StreamingAnomalyArgs,
    spark: SparkSession,  # noqa: ARG001  used only to mirror the batch signature; detection is DataFrame-based
    glue_context: object,  # noqa: ARG001  reserved for real streaming write path
    read_stream_fn: Callable[[StreamingAnomalyArgs], DataFrame],
    write_fn: Callable[[DataFrame, str, str], None],
) -> None:
    """Detect anomalies on the stream and write to each target database.

    ``read_stream_fn`` returns a DataFrame (streaming at Glue runtime, batch in tests).
    ``write_fn`` persists each anomaly DataFrame per target database.
    """
    target_databases = parse_target_databases(args.TARGET_DATABASES)

    stream_df = read_stream_fn(args)
    detector = ZScoreDetector(
        window_minutes=args.WINDOW_MINUTES,
        z_threshold=args.Z_THRESHOLD,
    )
    anomalies = detector.detect(stream_df)

    for target_db in target_databases:
        write_fn(anomalies, target_db, args.TARGET_TABLE)


def _cli_entrypoint() -> None:  # pyright: ignore[reportUnusedFunction]
    """Entrypoint invoked by the thin wrapper under Glue runtime."""
    from awsglue.context import GlueContext  # type: ignore[import-not-found]  # noqa: PLC0415
    from awsglue.job import Job  # type: ignore[import-not-found]  # noqa: PLC0415
    from awsglue.utils import getResolvedOptions  # type: ignore[import-not-found]  # noqa: PLC0415
    from pyspark.context import SparkContext  # noqa: PLC0415
    from pyspark.sql import functions as F  # noqa: N812, PLC0415

    raw_args = getResolvedOptions(  # type: ignore[misc]
        sys.argv,
        [
            "JOB_NAME",
            "STREAM_NAME",
            "TARGET_DATABASES",
            "TARGET_TABLE",
            "BUCKET_NAME",
            "WINDOW_MINUTES",
            "Z_THRESHOLD",
        ],
    )
    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)  # type: ignore[misc]
    spark = glue_context.spark_session  # type: ignore[misc]
    # Iceberg catalog setup is applied via --conf in default_arguments (Terraform).
    job = Job(glue_context)  # type: ignore[misc]
    job.init(raw_args["JOB_NAME"], raw_args)  # type: ignore[misc]

    args = StreamingAnomalyArgs(
        JOB_NAME=raw_args["JOB_NAME"],  # type: ignore[misc]
        STREAM_NAME=raw_args["STREAM_NAME"],  # type: ignore[misc]
        TARGET_DATABASES=raw_args["TARGET_DATABASES"],  # type: ignore[misc]
        TARGET_TABLE=raw_args["TARGET_TABLE"],  # type: ignore[misc]
        BUCKET_NAME=raw_args["BUCKET_NAME"],  # type: ignore[misc]
        WINDOW_MINUTES=int(raw_args["WINDOW_MINUTES"]),  # type: ignore[misc]
        Z_THRESHOLD=float(raw_args["Z_THRESHOLD"]),  # type: ignore[misc]
    )

    def read_stream_fn(a: StreamingAnomalyArgs) -> DataFrame:
        return (  # type: ignore[return-value]
            spark.readStream.format("kinesis")  # type: ignore[misc]
            .option("streamName", a.STREAM_NAME)
            .option("startingPosition", "latest")
            .load()
            .selectExpr("CAST(data AS STRING) AS json_str")
            .select(F.from_json(F.col("json_str"), _stream_schema()).alias("event"))  # type: ignore[arg-type]
            .select("event.*")
        )

    def write_fn(df: DataFrame, target_database: str, target_table: str) -> None:
        def sink(batch_df: DataFrame, _batch_id: int) -> None:
            if "iceberg" in target_database:
                batch_df.createOrReplaceTempView("_anom_src")
                spark.sql(  # type: ignore[misc]
                    f"INSERT INTO {target_database}.{target_table} "  # noqa: S608
                    f"SELECT * FROM _anom_src",
                )
            else:
                # Partition keys must match the projection schema in the Glue table:
                # year (int, 4 digits), month/day/hour (string, 2 digits).
                out_path = f"s3://{args.BUCKET_NAME}/parquet_projection/{target_table}/"
                batch_with_partitions = (
                    batch_df.withColumn("year", F.year(F.col("event_timestamp")))
                    .withColumn("month", F.date_format(F.col("event_timestamp"), "MM"))
                    .withColumn("day", F.date_format(F.col("event_timestamp"), "dd"))
                    .withColumn("hour", F.date_format(F.col("event_timestamp"), "HH"))
                )
                batch_with_partitions.write.mode("append").partitionBy(
                    "year",
                    "month",
                    "day",
                    "hour",
                ).parquet(out_path)

        (
            df.writeStream.foreachBatch(sink)
            .option(
                "checkpointLocation",
                f"s3://{args.BUCKET_NAME}/_checkpoints/{target_database}/{target_table}/",
            )
            .start()
        )

    run(
        args,
        spark=spark,  # type: ignore[misc]
        glue_context=glue_context,  # type: ignore[misc]
        read_stream_fn=read_stream_fn,
        write_fn=write_fn,
    )
    job.commit()  # type: ignore[misc]


def _stream_schema() -> object:
    from pyspark.sql.types import (  # noqa: PLC0415
        DoubleType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("ticker_symbol", StringType()),
            StructField("sector", StringType()),
            StructField("price", DoubleType()),
            StructField("change", DoubleType()),
            StructField("event_timestamp", TimestampType()),
        ]
    )
