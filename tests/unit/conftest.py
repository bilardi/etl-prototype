"""Shared fixtures for unit tests."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from pyspark.sql import SparkSession

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """Local Spark session, one per test session to amortize startup cost.

    Shuffle partitions forced to 1 to keep query plans small on local CPUs.
    A unique checkpoint directory is provisioned under the pytest tmp tree.
    """
    checkpoint_dir: Path = tmp_path_factory.mktemp("spark_checkpoints")
    session = (  # type: ignore[assignment]
        SparkSession.builder.master("local[1]")  # type: ignore[union-attr]
        .appName("etl-prototype-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setCheckpointDir(str(checkpoint_dir))  # type: ignore[union-attr]
    session.sparkContext.setLogLevel("WARN")  # type: ignore[union-attr]
    yield session
    session.stop()  # type: ignore[union-attr]
