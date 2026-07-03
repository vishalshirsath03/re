import re

from pyspark.sql.types import (
    StringType, IntegerType, LongType, FloatType, DoubleType,
    BooleanType, DateType, TimestampType, DecimalType, ShortType,
)

_TYPE_MAP: dict = {
    "STRING": StringType(),
    "VARCHAR": StringType(),
    "CHAR": StringType(),
    "TEXT": StringType(),
    "SHORT": ShortType(),
    "INT": IntegerType(),
    "INTEGER": IntegerType(),
    "BIGINT": LongType(),
    "LONG": LongType(),
    "FLOAT": FloatType(),
    "DOUBLE": DoubleType(),
    "DECIMAL": DecimalType(38, 10),
    "NUMERIC": DecimalType(38, 10),
    "BOOLEAN": BooleanType(),
    "BOOL": BooleanType(),
    "DATE": DateType(),
    "TIMESTAMP": TimestampType(),
}

_DECIMAL_RE = re.compile(r'^(DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)$', re.IGNORECASE)


def to_spark_type(dml_type: str):
    """Map a DML type string to the corresponding PySpark DataType.

    Accepts plain types ('DECIMAL') or parameterised forms ('DECIMAL(10,2)').
    """
    dml_type = dml_type.strip()
    m = _DECIMAL_RE.match(dml_type)
    if m:
        return DecimalType(int(m.group(2)), int(m.group(3)))

    spark_type = _TYPE_MAP.get(dml_type.upper())
    if spark_type is None:
        raise ValueError(
            f"Unknown DML type '{dml_type}'. "
            f"Supported types: {sorted(_TYPE_MAP)}"
        )
    return spark_type
