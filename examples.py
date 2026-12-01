from pyspark.sql import DataFrame, SparkSession


def read_selected_column(
    spark: SparkSession, table_name: str, column_name: str
) -> DataFrame:
    """Read a table and select one column without triggering an action."""
    return spark.read.table(table_name).select(column_name)
