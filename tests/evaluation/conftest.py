"""Shared fixtures for evaluation tests (require a live AWS deploy)."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any, cast

import boto3
import pytest
from dotenv import load_dotenv

from producer.stock_ticker import main as producer_main

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ENV_FILE = _REPO_ROOT / ".env"
if _ENV_FILE.exists():
    load_dotenv(_ENV_FILE)

_PRODUCER_DURATION_SECONDS = 90
_PRODUCER_RATE_PER_SECOND = 5
_FIREHOSE_FLUSH_SECONDS = 90


@pytest.fixture(scope="session")
def aws_region() -> str:
    return os.environ.get("AWS_REGION", "eu-central-1")


@pytest.fixture(scope="session")
def kinesis_stream_name() -> str:
    name = os.environ.get("KINESIS_STREAM_NAME")
    if not name:
        pytest.skip("KINESIS_STREAM_NAME not set; evaluation tests require a live deploy")
    return name


@pytest.fixture(scope="session")
def bucket_name() -> str:
    name = os.environ.get("BUCKET_NAME")
    if not name:
        pytest.skip("BUCKET_NAME not set; evaluation tests require a live deploy")
    return name


@pytest.fixture(scope="session")
def kinesis_client(aws_region: str) -> Any:
    return cast("Any", boto3.client("kinesis", region_name=aws_region))


@pytest.fixture(scope="session")
def glue_client(aws_region: str) -> Any:
    return cast("Any", boto3.client("glue", region_name=aws_region))


@pytest.fixture(scope="session")
def s3_client(aws_region: str) -> Any:
    return cast("Any", boto3.client("s3", region_name=aws_region))


@pytest.fixture(scope="session")
def iceberg_database_name() -> str:
    name = os.environ.get("ICEBERG_DATABASE_NAME")
    if not name:
        pytest.skip("ICEBERG_DATABASE_NAME not set; evaluation tests require a live deploy")
    return name


@pytest.fixture(scope="session")
def parquet_projection_database_name() -> str:
    name = os.environ.get("PARQUET_PROJECTION_DATABASE_NAME")
    if not name:
        pytest.skip(
            "PARQUET_PROJECTION_DATABASE_NAME not set; evaluation tests require a live deploy",
        )
    return name


@pytest.fixture(scope="session")
def glue_batch_job_name() -> str:
    name = os.environ.get("GLUE_BATCH_JOB_NAME")
    if not name:
        pytest.skip("GLUE_BATCH_JOB_NAME not set; evaluation tests require a live deploy")
    return name


@pytest.fixture(scope="session")
def glue_stream_job_name() -> str:
    name = os.environ.get("GLUE_STREAM_JOB_NAME")
    if not name:
        pytest.skip("GLUE_STREAM_JOB_NAME not set; evaluation tests require a live deploy")
    return name


@pytest.fixture(scope="session")
def producer_data_flowed(kinesis_stream_name: str) -> None:
    """Run the producer long enough for Firehose to flush at least once.

    Scope=session: runs once per pytest invocation. Downstream tests (Kinesis,
    Firehose -> S3, Glue catalog data, Athena) depend on this fixture to share
    the same data flow without relaunching the producer each time.
    """
    producer_main(
        [
            "--stream",
            kinesis_stream_name,
            "--scenario",
            "mixed",
            "--duration",
            str(_PRODUCER_DURATION_SECONDS),
            "--rate",
            str(_PRODUCER_RATE_PER_SECOND),
        ],
    )
    time.sleep(_FIREHOSE_FLUSH_SECONDS)
