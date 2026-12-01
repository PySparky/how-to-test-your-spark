from unittest.mock import MagicMock

from pyspark.sql import Row, SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from examples import read_selected_column


def test_read_selected_column_delegates_to_spark_reader() -> None:
    spark = MagicMock(spec=SparkSession)
    source = MagicMock()
    projected = MagicMock()
    spark.read.table.return_value = source
    source.select.return_value = projected

    result = read_selected_column(
        spark, table_name="synthetic_orders", column_name="customer_id"
    )

    spark.read.table.assert_called_once_with("synthetic_orders")
    source.select.assert_called_once_with("customer_id")
    assert result is projected


def test_read_selected_column_with_local_spark(
    spark: SparkSession, temporary_view
) -> None:
    schema = StructType(
        [
            StructField("customer_name", StringType(), nullable=False),
            StructField("customer_id", LongType(), nullable=False),
        ]
    )
    source = spark.createDataFrame([("Rae", 102), ("Kai", 101)], schema=schema)
    table_name = temporary_view(source)

    selected = read_selected_column(spark, table_name, "customer_id")

    assert selected.columns == ["customer_id"]
    assert selected.schema == StructType(
        [StructField("customer_id", LongType(), nullable=False)]
    )
    assert selected.orderBy("customer_id").collect() == [
        Row(customer_id=101),
        Row(customer_id=102),
    ]
