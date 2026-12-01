import re
from collections.abc import Callable, Iterator

import pytest
from pyspark.sql import DataFrame, SparkSession


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("PySparky local test examples")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.catalog.clearCache()
    session.stop()


@pytest.fixture
def temporary_view(
    spark: SparkSession, request: pytest.FixtureRequest
) -> Iterator[Callable[[DataFrame], str]]:
    registered_names: list[str] = []
    test_name = re.sub(r"[^A-Za-z0-9_]", "_", request.node.name)

    def register(dataframe: DataFrame) -> str:
        view_name = f"test_{test_name}_{len(registered_names)}"
        dataframe.createOrReplaceTempView(view_name)
        registered_names.append(view_name)
        return view_name

    yield register

    for view_name in reversed(registered_names):
        spark.catalog.dropTempView(view_name)
