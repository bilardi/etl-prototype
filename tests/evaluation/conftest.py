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
_BATCH_POLL_SECONDS = 15
_BATCH_TIMEOUT_SECONDS = 600
_ATHENA_POLL_SECONDS = 2
_ATHENA_TIMEOUT_SECONDS = 120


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
    return cast(
        "Any",
        boto3.client("kinesis", region_name=aws_region),  # pyright: ignore[reportUnknownMemberType]
    )


@pytest.fixture(scope="session")
def glue_client(aws_region: str) -> Any:
    return cast(
        "Any",
        boto3.client("glue", region_name=aws_region),  # pyright: ignore[reportUnknownMemberType]
    )


@pytest.fixture(scope="session")
def s3_client(aws_region: str) -> Any:
    return cast(
        "Any",
        boto3.client("s3", region_name=aws_region),  # pyright: ignore[reportUnknownMemberType]
    )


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
def athena_output_bucket() -> str:
    name = os.environ.get("ATHENA_OUTPUT_BUCKET")
    if not name:
        pytest.skip("ATHENA_OUTPUT_BUCKET not set; evaluation tests require a live deploy")
    return name


@pytest.fixture(scope="session")
def athena_client(aws_region: str) -> Any:
    return cast(
        "Any",
        boto3.client("athena", region_name=aws_region),  # pyright: ignore[reportUnknownMemberType]
    )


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


@pytest.fixture(scope="session")
def batch_job_ran(
    producer_data_flowed: None,  # noqa: ARG001  dependency side-effect
    glue_client: Any,
    glue_batch_job_name: str,
) -> None:
    """Run the batch OHLC Glue job and wait for completion.

    Scope=session: triggered once after producer_data_flowed. Downstream
    Athena tests depend on this to have aggregated_1m and aggregated_5m
    populated.
    """
    run_id = glue_client.start_job_run(JobName=glue_batch_job_name)["JobRunId"]

    deadline = time.time() + _BATCH_TIMEOUT_SECONDS
    while time.time() < deadline:
        state = glue_client.get_job_run(
            JobName=glue_batch_job_name,
            RunId=run_id,
        )["JobRun"]["JobRunState"]
        if state == "SUCCEEDED":
            return
        if state in ("FAILED", "ERROR", "TIMEOUT", "STOPPED"):
            pytest.fail(f"batch Glue job finished with state {state}")
        time.sleep(_BATCH_POLL_SECONDS)
    pytest.fail(
        f"batch Glue job did not finish within {_BATCH_TIMEOUT_SECONDS}s (run_id={run_id})",
    )


@pytest.fixture
def run_athena_query(
    athena_client: Any,
    athena_output_bucket: str,
) -> Any:
    """Return a callable that runs an Athena query and returns the result rows."""

    def _run(sql: str) -> list[dict[str, str]]:
        start = athena_client.start_query_execution(
            QueryString=sql,
            ResultConfiguration={
                "OutputLocation": f"s3://{athena_output_bucket}/athena-results/",
            },
        )
        query_id = start["QueryExecutionId"]

        deadline = time.time() + _ATHENA_TIMEOUT_SECONDS
        state = "RUNNING"
        while time.time() < deadline:
            state = athena_client.get_query_execution(
                QueryExecutionId=query_id,
            )["QueryExecution"]["Status"]["State"]
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(_ATHENA_POLL_SECONDS)

        if state != "SUCCEEDED":
            reason = athena_client.get_query_execution(
                QueryExecutionId=query_id,
            )["QueryExecution"]["Status"].get("StateChangeReason", "")
            pytest.fail(f"Athena query {state}: {reason}")

        result = athena_client.get_query_results(QueryExecutionId=query_id)
        rows = result["ResultSet"]["Rows"]
        if not rows:
            return []
        headers = [c["VarCharValue"] for c in rows[0]["Data"]]
        return [
            {headers[i]: c.get("VarCharValue", "") for i, c in enumerate(r["Data"])}
            for r in rows[1:]
        ]

    return _run
