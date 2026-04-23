"""Firehose -> S3 smoke test.

Marked @pytest.mark.evaluation: requires Firehose + S3 deployed via Terraform
(Phase 8). Run with: make test-evaluation

Reuses the session-scoped ``producer_data_flowed`` fixture (90 seconds of
producer traffic + 30 seconds Firehose flush wait) to verify that both
delivery streams persisted raw records on S3.
"""

from __future__ import annotations

from typing import Any

import pytest

_ICEBERG_PREFIX = "iceberg/raw/"
_PARQUET_PROJECTION_PREFIX = "parquet_projection/raw/"
_LIST_LIMIT = 20


@pytest.mark.evaluation
def test_iceberg_firehose_wrote_objects_to_s3(
    producer_data_flowed: None,  # noqa: ARG001  session fixture side-effect
    s3_client: Any,
    bucket_name: str,
) -> None:
    """Verify at least one object exists under s3://bucket/iceberg/raw/ .

    The producer and Firehose flush ran via the session fixture.
    """
    response = s3_client.list_objects_v2(
        Bucket=bucket_name,
        Prefix=_ICEBERG_PREFIX,
        MaxKeys=_LIST_LIMIT,
    )
    contents = response.get("Contents", [])
    assert contents, f"no objects under s3://{bucket_name}/{_ICEBERG_PREFIX} after Firehose flush"


@pytest.mark.evaluation
def test_parquet_projection_firehose_wrote_objects_to_s3(
    producer_data_flowed: None,  # noqa: ARG001  session fixture side-effect
    s3_client: Any,
    bucket_name: str,
) -> None:
    """Verify at least one object exists under s3://bucket/parquet_projection/raw/ .

    The producer and Firehose flush ran via the session fixture.
    """
    response = s3_client.list_objects_v2(
        Bucket=bucket_name,
        Prefix=_PARQUET_PROJECTION_PREFIX,
        MaxKeys=_LIST_LIMIT,
    )
    contents = response.get("Contents", [])
    assert contents, (
        f"no objects under s3://{bucket_name}/{_PARQUET_PROJECTION_PREFIX} after Firehose flush"
    )
