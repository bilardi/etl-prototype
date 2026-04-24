"""Glue jobs smoke tests.

Marked @pytest.mark.evaluation: requires the two Glue jobs deployed via
Terraform (Phase 9). Runs fast (no job execution, just metadata reads).
"""

from __future__ import annotations

from typing import Any

import pytest

_BATCH_EXPECTED_ARGS = {
    "--LOAD_DATA_MODE",
    "--SOURCE_DATABASE",
    "--SOURCE_TABLE",
    "--TARGET_DATABASES",
    "--TARGET_TABLE_PREFIX",
    "--TIMEFRAMES",
    "--BUCKET_NAME",
    "--additional-python-modules",
}

_STREAM_EXPECTED_ARGS = {
    "--STREAM_NAME",
    "--TARGET_DATABASES",
    "--TARGET_TABLE",
    "--BUCKET_NAME",
    "--WINDOW_MINUTES",
    "--Z_THRESHOLD",
    "--additional-python-modules",
}


@pytest.mark.evaluation
def test_glue_batch_job_exists_with_expected_arguments(
    glue_client: Any,
    glue_batch_job_name: str,
) -> None:
    """The batch OHLC Glue job is deployed as a glueetl job with the expected default arguments."""
    job = glue_client.get_job(JobName=glue_batch_job_name)["Job"]

    assert job["Command"]["Name"] == "glueetl", (
        f"expected Command.Name=glueetl, got {job['Command']['Name']!r}"
    )
    default_args = job.get("DefaultArguments", {})
    missing = _BATCH_EXPECTED_ARGS - default_args.keys()
    assert not missing, f"batch job missing default arguments: {missing}"
    wheel_uri = default_args["--additional-python-modules"]
    assert "glue_common" in wheel_uri, f"expected glue_common in wheel URI, got {wheel_uri!r}"
    assert wheel_uri.endswith(".whl"), f"expected .whl suffix in wheel URI, got {wheel_uri!r}"


@pytest.mark.evaluation
def test_glue_stream_job_exists_with_expected_arguments(
    glue_client: Any,
    glue_stream_job_name: str,
) -> None:
    """Verify streaming anomaly job is a gluestreaming job with expected default arguments."""
    job = glue_client.get_job(JobName=glue_stream_job_name)["Job"]

    assert job["Command"]["Name"] == "gluestreaming", (
        f"expected Command.Name=gluestreaming, got {job['Command']['Name']!r}"
    )
    default_args = job.get("DefaultArguments", {})
    missing = _STREAM_EXPECTED_ARGS - default_args.keys()
    assert not missing, f"stream job missing default arguments: {missing}"
    wheel_uri = default_args["--additional-python-modules"]
    assert "glue_common" in wheel_uri, f"expected glue_common in wheel URI, got {wheel_uri!r}"
    assert wheel_uri.endswith(".whl"), f"expected .whl suffix in wheel URI, got {wheel_uri!r}"
