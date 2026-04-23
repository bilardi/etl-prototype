"""Serialization helpers for Kinesis put_records."""

from __future__ import annotations

import json
from typing import TypedDict


class KinesisRecordPayload(TypedDict):
    """Shape expected by boto3 kinesis.put_records."""

    Data: bytes
    PartitionKey: str


def to_kinesis_payload(record: dict[str, object]) -> KinesisRecordPayload:
    """Encode a record dict into the boto3 put_records payload shape.

    Args:
        record: Dict with at least a ``ticker_symbol`` key.

    Returns:
        Dict with ``Data`` as UTF-8 JSON bytes and ``PartitionKey`` as ticker_symbol.
    """
    ticker = str(record["ticker_symbol"])
    return {
        "Data": json.dumps(record).encode("utf-8"),
        "PartitionKey": ticker,
    }
