"""Producer -> Kinesis smoke test.

Marked @pytest.mark.evaluation: requires a live Kinesis stream deployed via
Terraform. Run with: make test-evaluation

The producer is launched by the session-scoped ``producer_data_flowed`` fixture
in conftest.py, shared with other evaluation tests to avoid duplicate runs.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

_EXPECTED_FIELDS = frozenset({"ticker_symbol", "sector", "price", "change", "event_timestamp"})
_READ_LIMIT = 50


@pytest.mark.evaluation
def test_producer_writes_records_with_expected_shape(
    producer_data_flowed: None,  # noqa: ARG001  session fixture side-effect
    kinesis_stream_name: str,
    kinesis_client: Any,
) -> None:
    """Verify at least one record in the stream has the expected JSON shape.

    The producer ran via the session fixture.
    """
    shards = kinesis_client.list_shards(StreamName=kinesis_stream_name)["Shards"]
    assert shards, f"no shards found in stream {kinesis_stream_name!r}"

    found_payload: dict[str, object] | None = None
    for shard in shards:
        iterator = kinesis_client.get_shard_iterator(
            StreamName=kinesis_stream_name,
            ShardId=shard["ShardId"],
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]
        records = kinesis_client.get_records(ShardIterator=iterator, Limit=_READ_LIMIT)["Records"]
        if records:
            found_payload = json.loads(records[0]["Data"])
            break

    assert found_payload is not None, (
        f"no records found in any shard of {kinesis_stream_name!r} after producer run"
    )
    missing = _EXPECTED_FIELDS - found_payload.keys()
    assert not missing, f"record missing fields: {missing}; got {found_payload!r}"
