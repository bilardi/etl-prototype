"""Configuration helpers shared by batch and streaming Glue jobs."""

from __future__ import annotations

import re

_TIMEFRAME_RE = re.compile(r"^\d+[mhd]$")


def parse_timeframes(raw: str) -> list[str]:
    r"""Split a comma-separated timeframe string and validate each entry.

    Args:
        raw: String like ``"1m,5m"``.

    Returns:
        List of validated timeframe strings.

    Raises:
        ValueError: If the input is empty or any token does not match ``\d+[mhd]``.
    """
    if not raw or not raw.strip():
        msg = "empty TIMEFRAMES argument"
        raise ValueError(msg)
    tokens = [t.strip() for t in raw.split(",") if t.strip()]
    for token in tokens:
        if not _TIMEFRAME_RE.match(token):
            msg = f"invalid timeframe: {token!r}"
            raise ValueError(msg)
    return tokens


def parse_target_databases(raw: str) -> list[str]:
    """Split a comma-separated target database list."""
    if not raw or not raw.strip():
        msg = "empty TARGET_DATABASES argument"
        raise ValueError(msg)
    return [t.strip() for t in raw.split(",") if t.strip()]


def derive_target_table(prefix: str, timeframe: str) -> str:
    """Compose the target table name: ``{prefix}_{timeframe}``."""
    return f"{prefix}_{timeframe}"
