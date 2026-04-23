"""Glue Data Catalog smoke tests.

Marked @pytest.mark.evaluation: requires databases and tables deployed via
Terraform (Phase 7). Run with: make test-evaluation
"""

from __future__ import annotations

from typing import Any

import pytest

_TABLE_NAMES = ["raw", "aggregated_1m", "aggregated_5m", "anomalies"]

_EXPECTED_COLUMNS: dict[str, set[str]] = {
    "raw": {"ticker_symbol", "sector", "price", "change", "event_timestamp"},
    "aggregated_1m": {
        "ticker_symbol",
        "sector",
        "window_start",
        "window_end",
        "open",
        "high",
        "low",
        "close",
        "volume",
    },
    "aggregated_5m": {
        "ticker_symbol",
        "sector",
        "window_start",
        "window_end",
        "open",
        "high",
        "low",
        "close",
        "volume",
    },
    "anomalies": {
        "ticker_symbol",
        "sector",
        "price",
        "event_timestamp",
        "rolling_mean",
        "rolling_stdev",
        "z_score",
        "window_start",
        "window_end",
    },
}

_PROJECTION_PARTITION_KEYS = {"year", "month", "day", "hour"}


@pytest.mark.evaluation
def test_both_databases_exist(
    glue_client: Any,
    iceberg_database_name: str,
    parquet_projection_database_name: str,
) -> None:
    """The two Glue databases expected by the PoC are present."""
    databases = glue_client.get_databases()["DatabaseList"]
    names = {d["Name"] for d in databases}
    assert iceberg_database_name in names, f"{iceberg_database_name} missing"
    assert parquet_projection_database_name in names, f"{parquet_projection_database_name} missing"


@pytest.mark.evaluation
@pytest.mark.parametrize("table_name", _TABLE_NAMES)
def test_iceberg_table_has_expected_columns(
    glue_client: Any,
    iceberg_database_name: str,
    table_name: str,
) -> None:
    """Each iceberg table exposes the expected column names."""
    table = glue_client.get_table(DatabaseName=iceberg_database_name, Name=table_name)["Table"]
    columns = {c["Name"] for c in table["StorageDescriptor"]["Columns"]}
    assert columns == _EXPECTED_COLUMNS[table_name], (
        f"{table_name} columns {columns} differ from expected {_EXPECTED_COLUMNS[table_name]}"
    )


@pytest.mark.evaluation
@pytest.mark.parametrize("table_name", _TABLE_NAMES)
def test_iceberg_table_is_iceberg_format(
    glue_client: Any,
    iceberg_database_name: str,
    table_name: str,
) -> None:
    """Iceberg tables report ICEBERG in the table_type parameter."""
    table = glue_client.get_table(DatabaseName=iceberg_database_name, Name=table_name)["Table"]
    parameters = table.get("Parameters", {})
    assert parameters.get("table_type", "").upper() == "ICEBERG", (
        f"{table_name} is not reported as Iceberg: parameters={parameters!r}"
    )


@pytest.mark.evaluation
@pytest.mark.parametrize("table_name", _TABLE_NAMES)
def test_parquet_projection_table_has_projection_enabled(
    glue_client: Any,
    parquet_projection_database_name: str,
    table_name: str,
) -> None:
    """Each parquet_projection table has projection.enabled=true."""
    table = glue_client.get_table(
        DatabaseName=parquet_projection_database_name,
        Name=table_name,
    )["Table"]
    parameters = table.get("Parameters", {})
    assert parameters.get("projection.enabled") == "true", (
        f"{table_name} projection not enabled: parameters={parameters!r}"
    )


@pytest.mark.evaluation
@pytest.mark.parametrize("table_name", _TABLE_NAMES)
def test_parquet_projection_table_has_expected_partition_keys(
    glue_client: Any,
    parquet_projection_database_name: str,
    table_name: str,
) -> None:
    """Each parquet_projection table partitions by year/month/day/hour."""
    table = glue_client.get_table(
        DatabaseName=parquet_projection_database_name,
        Name=table_name,
    )["Table"]
    partition_keys = {p["Name"] for p in table.get("PartitionKeys", [])}
    assert partition_keys == _PROJECTION_PARTITION_KEYS, (
        f"{table_name} partition keys {partition_keys} differ from {_PROJECTION_PARTITION_KEYS}"
    )
