"""Tests for the producer module."""

from __future__ import annotations

import random
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from producer.scenarios import generate_spike, generate_stable, generate_trend

if TYPE_CHECKING:
    import pytest


def test_generate_stable_returns_records_with_small_variation() -> None:
    base_price = 100.0
    records = list(
        generate_stable(
            ticker="AMZN",
            sector="TECH",
            base_price=base_price,
            count=20,
            start=datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC),
        )
    )

    assert len(records) == 20  # noqa: PLR2004
    for record in records:
        assert record["ticker_symbol"] == "AMZN"
        assert record["sector"] == "TECH"
        assert abs(record["price"] - base_price) <= 1.0
        assert "event_timestamp" in record
        assert "change" in record


def test_generate_trend_returns_rising_prices() -> None:
    records = list(
        generate_trend(
            ticker="TSLA",
            sector="AUTO",
            base_price=200.0,
            count=30,
            start=datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC),
            slope_per_step=1.0,
        )
    )

    assert len(records) == 30  # noqa: PLR2004
    first_price = records[0]["price"]
    last_price = records[-1]["price"]
    assert last_price > first_price + 15.0


def test_generate_spike_injects_outliers() -> None:
    random.seed(0)
    records = list(
        generate_spike(
            ticker="NVDA",
            sector="TECH",
            base_price=500.0,
            count=100,
            start=datetime(2026, 4, 22, 12, 0, 0, tzinfo=UTC),
            spike_every=20,
            spike_magnitude=50.0,
        )
    )

    assert len(records) == 100  # noqa: PLR2004
    spike_prices = [records[i]["price"] for i in (19, 39, 59, 79, 99)]
    assert all(abs(p - 500.0) >= 25.0 for p in spike_prices), (  # noqa: PLR2004
        f"Expected spikes to deviate >= 25 from base, got {spike_prices}"
    )


def test_record_to_kinesis_payload_is_valid_json() -> None:
    from producer.record import to_kinesis_payload  # noqa: PLC0415

    record: dict[str, object] = {
        "ticker_symbol": "AMZN",
        "sector": "TECH",
        "price": 100.0,
        "change": 0.5,
        "event_timestamp": "2026-04-22T12:00:00+00:00",
    }
    payload = to_kinesis_payload(record)

    assert isinstance(payload, dict)
    assert "Data" in payload
    assert "PartitionKey" in payload
    assert payload["PartitionKey"] == "AMZN"
    assert isinstance(payload["Data"], bytes)


def test_producer_main_calls_put_records(monkeypatch: pytest.MonkeyPatch) -> None:
    from producer import stock_ticker  # noqa: PLC0415

    calls: list[dict[str, Any]] = []

    class FakeKinesisClient:
        def put_records(self, **kwargs: Any) -> dict[str, Any]:
            calls.append(kwargs)
            return {"FailedRecordCount": 0, "Records": []}

    def fake_client(service_name: str, **kwargs: Any) -> FakeKinesisClient:  # noqa: ARG001
        return FakeKinesisClient()

    monkeypatch.setattr(stock_ticker.boto3, "client", fake_client)

    stock_ticker.main(
        [
            "--stream",
            "test-stream",
            "--scenario",
            "stable",
            "--duration",
            "2",
            "--rate",
            "5",
        ]
    )

    assert len(calls) >= 1
    for call in calls:
        assert call["StreamName"] == "test-stream"
        assert len(call["Records"]) <= 500  # noqa: PLR2004
