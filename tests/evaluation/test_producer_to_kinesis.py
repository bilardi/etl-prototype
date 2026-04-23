"""Producer -> Kinesis smoke test.

Marked @pytest.mark.evaluation: requires a live Kinesis stream deployed via
Terraform. Run with: make test-evaluation
"""

from __future__ import annotations

import json
import time
from typing import Any

import pytest

from producer.stock_ticker import main

_EXPECTED_FIELDS = frozenset({"ticker_symbol", "sector", "price", "change", "event_timestamp"})
_FLUSH_SECONDS = 3
_DURATION_SECONDS = 5
_RATE_PER_SECOND = 2
_READ_LIMIT = 20


@pytest.mark.evaluation
def test_producer_writes_records_with_expected_shape(
    kinesis_stream_name: str,
    kinesis_client: Any,
) -> None:
    """Producer pushes records; at least one lands with the expected JSON shape."""
    main(
        [
            "--stream",
            kinesis_stream_name,
            "--scenario",
            "stable",
            "--duration",
            str(_DURATION_SECONDS),
            "--rate",
            str(_RATE_PER_SECOND),
        ],
    )

    time.sleep(_FLUSH_SECONDS)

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
