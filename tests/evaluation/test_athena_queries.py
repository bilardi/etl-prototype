"""Athena queries smoke tests.

Marked @pytest.mark.evaluation: requires data populated end-to-end
(producer -> Firehose -> S3 raw, batch job ran -> aggregated_1m/5m).
Run with: make test-evaluation
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

_QUERIES_DIR = Path(__file__).parent / "queries"

_NON_EMPTY_QUERIES = (
    "q01_latest_candles_iceberg.sql",
    "q02_latest_candles_parquet.sql",
    "q04_compare_storage_modes.sql",
)

_ALL_QUERIES = (*_NON_EMPTY_QUERIES, "q03_anomalies_today.sql")

_MAX_COUNT_DRIFT = 10


@pytest.mark.evaluation
@pytest.mark.parametrize("query_file", _ALL_QUERIES)
def test_athena_query_succeeds(
    batch_job_ran: None,  # noqa: ARG001  session fixture side-effect
    run_athena_query: Any,
    query_file: str,
) -> None:
    """Each Athena query completes without errors; it may return zero rows."""
    sql = (_QUERIES_DIR / query_file).read_text(encoding="utf-8")
    rows = run_athena_query(sql)
    assert isinstance(rows, list)


@pytest.mark.evaluation
@pytest.mark.parametrize("query_file", _NON_EMPTY_QUERIES)
def test_athena_candles_and_compare_return_rows(
    batch_job_ran: None,  # noqa: ARG001  session fixture side-effect
    run_athena_query: Any,
    query_file: str,
) -> None:
    """Candles and compare queries return at least one row after the batch job ran."""
    sql = (_QUERIES_DIR / query_file).read_text(encoding="utf-8")
    rows = run_athena_query(sql)
    assert rows, f"query {query_file} returned no rows after batch job completion"


@pytest.mark.evaluation
def test_storage_modes_row_counts_match(
    batch_job_ran: None,  # noqa: ARG001  session fixture side-effect
    run_athena_query: Any,
) -> None:
    """q04: iceberg and parquet_projection row counts for aggregated_1m should align."""
    sql = (_QUERIES_DIR / "q04_compare_storage_modes.sql").read_text(encoding="utf-8")
    rows = run_athena_query(sql)
    assert len(rows) == 1
    iceberg = int(rows[0]["iceberg_count"])
    parquet = int(rows[0]["parquet_count"])
    # Small drift tolerated: Firehose flushes the two streams independently
    assert abs(iceberg - parquet) <= _MAX_COUNT_DRIFT, (
        f"row count drift between storage modes too large: iceberg={iceberg}, parquet={parquet}"
    )
