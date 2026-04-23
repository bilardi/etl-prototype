"""Tests for glue_common.config (pure Python helpers)."""

from __future__ import annotations

import pytest

from glue_common.config import derive_target_table, parse_target_databases, parse_timeframes


def test_parse_timeframes_splits_comma_separated():
    assert parse_timeframes("1m,5m") == ["1m", "5m"]
    assert parse_timeframes("1m") == ["1m"]
    assert parse_timeframes("1m, 5m , 1h") == ["1m", "5m", "1h"]


def test_parse_timeframes_rejects_invalid_values():
    with pytest.raises(ValueError, match="invalid timeframe"):
        parse_timeframes("1m,invalid")


def test_parse_timeframes_rejects_empty():
    with pytest.raises(ValueError, match="empty"):
        parse_timeframes("")


def test_parse_target_databases_splits_and_strips():
    assert parse_target_databases(
        "etl_prototype_demo_iceberg, etl_prototype_demo_parquet_projection",
    ) == ["etl_prototype_demo_iceberg", "etl_prototype_demo_parquet_projection"]


def test_derive_target_table_composes_prefix_and_timeframe():
    assert derive_target_table("aggregated", "1m") == "aggregated_1m"
    assert derive_target_table("aggregated", "5m") == "aggregated_5m"
