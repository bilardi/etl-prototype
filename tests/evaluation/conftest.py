"""Shared fixtures for evaluation tests (require a live AWS deploy)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import boto3
import pytest
from dotenv import load_dotenv

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ENV_FILE = _REPO_ROOT / ".env"
if _ENV_FILE.exists():
    load_dotenv(_ENV_FILE)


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
def kinesis_client(aws_region: str) -> Any:
    client: Any = boto3.client("kinesis", region_name=aws_region)
    return client


@pytest.fixture(scope="session")
def glue_client(aws_region: str) -> Any:
    client: Any = boto3.client("glue", region_name=aws_region)
    return client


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
