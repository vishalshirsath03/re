from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from .base import BaseReader
from .fixed_width_dml_parser import parse_fixed_width_dml
from .type_mapper import to_spark_type


class FixedWidthReader(BaseReader):
    def read(
        self,
        spark: SparkSession,
        file_path: str,
        raw_dml: str,
        skip_header: bool = False,
    ) -> DataFrame:
        column_defs = parse_fixed_width_dml(raw_dml)

        raw_df = spark.read.text(file_path)

        if skip_header:
            first_line = raw_df.first()["value"]
            raw_df = raw_df.filter(F.col("value") != first_line)

        raw_df = raw_df.filter(
            F.col("value").isNotNull() & (F.trim(F.col("value")) != "")
        )

        # Build cumulative start positions (F.substring is 1-indexed)
        pos = 1
        select_exprs = []
        for col_def in column_defs:
            select_exprs.append(
                F.trim(F.substring(F.col("value"), pos, col_def["length"])).alias(col_def["name"])
            )
            pos += col_def["length"]

        parsed_df = raw_df.select(select_exprs)

        for col_def in column_defs:
            spark_type = to_spark_type(col_def["data_type"])
            if not isinstance(spark_type, StringType):
                parsed_df = parsed_df.withColumn(
                    col_def["name"],
                    F.col(col_def["name"]).cast(spark_type),
                )

        return parsed_df


def read_fixed_width(
    spark: SparkSession,
    file_path: str,
    raw_dml: str,
    skip_header: bool = False,
) -> DataFrame:
    return FixedWidthReader().read(spark, file_path, raw_dml, skip_header=skip_header)
