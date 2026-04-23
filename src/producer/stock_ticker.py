"""CLI entry point: simulate stock ticker data and push to Kinesis."""

from __future__ import annotations

import argparse
import os
import time
from datetime import UTC, datetime

import boto3

from producer.record import to_kinesis_payload
from producer.scenarios import generate_mixed, generate_spike, generate_stable, generate_trend

_TICKERS = [
    ("AMZN", "TECH", 180.0),
    ("NVDA", "TECH", 500.0),
    ("TSLA", "AUTO", 200.0),
    ("XOM", "ENERGY", 110.0),
    ("JPM", "FIN", 180.0),
]

_SCENARIO_MAP = {
    "stable": generate_stable,
    "trend": generate_trend,
    "spike": generate_spike,
    "mixed": generate_mixed,
}

_KINESIS_MAX_RECORDS = 500


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stock ticker simulator -> Kinesis Data Stream.")
    parser.add_argument("--stream", required=False, default=os.getenv("KINESIS_STREAM_NAME", ""))
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "eu-central-1"))
    parser.add_argument("--scenario", choices=_SCENARIO_MAP.keys(), default="mixed")
    parser.add_argument("--duration", type=int, default=60, help="Total run duration, seconds.")
    parser.add_argument("--rate", type=int, default=10, help="Records per second total.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Entry point usable from CLI and tests."""
    args = _parse_args(argv or [])
    if not args.stream:
        msg = "Missing --stream (or KINESIS_STREAM_NAME)."
        raise SystemExit(msg)

    client = boto3.client("kinesis", region_name=args.region)  # type: ignore[reportUnknownVariableType]
    generator_fn = _SCENARIO_MAP[args.scenario]

    start = datetime.now(UTC)
    total_records = args.duration * args.rate
    per_ticker = max(1, total_records // len(_TICKERS))

    generators = [
        generator_fn(ticker=t, sector=s, base_price=p, count=per_ticker, start=start)
        for (t, s, p) in _TICKERS
    ]

    buffer: list[dict[str, object]] = []
    for round_trip in zip(*generators, strict=False):
        buffer.extend(round_trip)
        while len(buffer) >= _KINESIS_MAX_RECORDS:
            batch = buffer[:_KINESIS_MAX_RECORDS]
            buffer = buffer[_KINESIS_MAX_RECORDS:]
            client.put_records(  # type: ignore[reportUnknownMemberType]
                StreamName=args.stream,
                Records=[to_kinesis_payload(r) for r in batch],
            )
        time.sleep(1 / args.rate * len(_TICKERS))

    if buffer:
        client.put_records(  # type: ignore[reportUnknownMemberType]
            StreamName=args.stream,
            Records=[to_kinesis_payload(r) for r in buffer],
        )


if __name__ == "__main__":
    main()
