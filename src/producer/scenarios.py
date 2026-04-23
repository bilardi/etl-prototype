"""Stock ticker scenario generators."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, TypedDict

if TYPE_CHECKING:
    from collections.abc import Iterator


class TickerRecord(TypedDict):
    """Serializable stock ticker event."""

    ticker_symbol: str
    sector: str
    price: float
    change: float
    event_timestamp: str


def _make_record(
    ticker: str,
    sector: str,
    price: float,
    change: float,
    ts: datetime,
) -> TickerRecord:
    """Build a TickerRecord dict."""
    return {
        "ticker_symbol": ticker,
        "sector": sector,
        "price": round(price, 4),
        "change": round(change, 4),
        "event_timestamp": ts.astimezone(UTC).isoformat(),
    }


def generate_stable(  # noqa: PLR0913
    ticker: str,
    sector: str,
    base_price: float,
    count: int,
    start: datetime,
    step_seconds: int = 1,
) -> Iterator[TickerRecord]:
    """Generate records with very small random walk, price stays within 1% band."""
    price = base_price
    for i in range(count):
        delta = random.uniform(-0.05, 0.05)  # noqa: S311
        new_price = max(0.01, price + delta)
        new_price = max(base_price * 0.99, min(base_price * 1.01, new_price))
        change = new_price - price
        price = new_price
        yield _make_record(
            ticker=ticker,
            sector=sector,
            price=price,
            change=change,
            ts=start + timedelta(seconds=step_seconds * i),
        )


def generate_trend(  # noqa: PLR0913
    ticker: str,
    sector: str,
    base_price: float,
    count: int,
    start: datetime,
    slope_per_step: float = 0.5,
    noise: float = 0.1,
    step_seconds: int = 1,
) -> Iterator[TickerRecord]:
    """Generate records with linear trend plus small noise."""
    for i in range(count):
        new_price = max(
            0.01,
            base_price + slope_per_step * i + random.uniform(-noise, noise),  # noqa: S311
        )
        prev_price = base_price + slope_per_step * (i - 1) if i > 0 else base_price
        yield _make_record(
            ticker=ticker,
            sector=sector,
            price=new_price,
            change=new_price - prev_price,
            ts=start + timedelta(seconds=step_seconds * i),
        )


def generate_spike(  # noqa: PLR0913
    ticker: str,
    sector: str,
    base_price: float,
    count: int,
    start: datetime,
    spike_every: int = 20,
    spike_magnitude: float = 30.0,
    step_seconds: int = 1,
) -> Iterator[TickerRecord]:
    """Random walk with injected spikes at regular intervals."""
    price = base_price
    for i in range(count):
        delta = random.uniform(-0.2, 0.2)  # noqa: S311
        price = max(0.01, price + delta)
        if (i + 1) % spike_every == 0:
            sign = 1 if random.random() > 0.5 else -1  # noqa: PLR2004, S311
            price += sign * spike_magnitude
        yield _make_record(
            ticker=ticker,
            sector=sector,
            price=price,
            change=delta,
            ts=start + timedelta(seconds=step_seconds * i),
        )


def generate_mixed(  # noqa: PLR0913
    ticker: str,
    sector: str,
    base_price: float,
    count: int,
    start: datetime,
    step_seconds: int = 1,
) -> Iterator[TickerRecord]:
    """Realistic mix: mostly stable, occasional trend, rare spike."""
    roll = random.random()  # noqa: S311
    if roll < 0.7:  # noqa: PLR2004
        yield from generate_stable(ticker, sector, base_price, count, start, step_seconds)
    elif roll < 0.95:  # noqa: PLR2004
        slope = random.uniform(-0.5, 0.5)  # noqa: S311
        yield from generate_trend(
            ticker, sector, base_price, count, start, slope, step_seconds=step_seconds
        )
    else:
        yield from generate_spike(
            ticker, sector, base_price, count, start, step_seconds=step_seconds
        )
