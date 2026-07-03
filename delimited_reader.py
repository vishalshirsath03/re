import pandas as pd
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from .base import BaseReader
from .dml_parser import parse_raw_dml
from .type_mapper import to_spark_type


def _make_line_parser(column_defs: list[dict]):
    """
    Return a closure that splits one text line into a list of raw string values
    by consuming each column's delimiter left-to-right.

    The last column's delimiter (\n) is the row terminator — by the time
    spark.read.text() hands us the line, the newline is already stripped, so
    we simply take whatever is left after extracting all preceding columns.
    """
    delimiters = [col["delimiter"] for col in column_defs]
    last_idx = len(delimiters) - 1

    def parse(line: str) -> list[str | None]:
        if line is None:
            return [None] * len(delimiters)

        values: list[str | None] = []
        remaining = line

        for i, delim in enumerate(delimiters):
            if i == last_idx:
                values.append(remaining or None)
                break

            idx = remaining.find(delim)
            if idx == -1:
                values.append(remaining or None)
                remaining = ""
            else:
                values.append(remaining[:idx] or None)
                remaining = remaining[idx + len(delim):]

        while len(values) < len(delimiters):
            values.append(None)

        return values

    return parse


class DelimitedReader(BaseReader):
    def read(
        self,
        spark: SparkSession,
        file_path: str,
        raw_dml: str,
        skip_header: bool = False,
    ) -> DataFrame:
        return read_delimited(spark, file_path, raw_dml, skip_header=skip_header)


def read_delimited(
    spark: SparkSession,
    file_path: str,
    raw_dml: str,
    skip_header: bool = False,
) -> DataFrame:
    """
    Read a variable-delimiter text file into a typed PySpark DataFrame.

    Args:
        spark:       Active SparkSession.
        file_path:   Path to the source file (local, HDFS, S3, …).
        raw_dml:     Schema definition string in |sdw|-separated DML format.
        skip_header: If True, drop the first line (column-name header row).

    Returns:
        A DataFrame whose columns are named and typed per the DML.
    """
    column_defs = parse_raw_dml(raw_dml)
    col_names = [c["name"] for c in column_defs]
    parse_line = _make_line_parser(column_defs)

    # Pandas UDF: processes a whole Arrow batch at once instead of row-by-row,
    # avoiding per-row JVM↔Python serialization overhead.
    @F.pandas_udf(ArrayType(StringType()))
    def parse_udf(lines: pd.Series) -> pd.Series:
        return lines.apply(parse_line)

    raw_df = spark.read.text(file_path)

    if skip_header:
        first_line = raw_df.first()["value"]
        raw_df = raw_df.filter(F.col("value") != first_line)

    parsed_df = (
        raw_df
        .filter(F.col("value").isNotNull() & (F.trim(F.col("value")) != ""))
        .withColumn("_fields", parse_udf(F.col("value")))
        .select([
            F.col("_fields")[i].alias(name)
            for i, name in enumerate(col_names)
        ])
    )

    for col_def in column_defs:
        spark_type = to_spark_type(col_def["data_type"])
        if not isinstance(spark_type, StringType):
            parsed_df = parsed_df.withColumn(
                col_def["name"],
                F.col(col_def["name"]).cast(spark_type),
            )

    return parsed_df
