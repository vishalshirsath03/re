from pyspark.sql import SparkSession, DataFrame

from .delimited_reader import read_delimited, DelimitedReader
from .fixed_width_reader import read_fixed_width, FixedWidthReader
from .ebcdic_reader import read_ebcdic, EbcdicReader

_READERS = {
    "delimited": DelimitedReader,
    "fixed_width": FixedWidthReader,
    "ebcdic": EbcdicReader,
}

__all__ = ["read", "read_delimited", "read_fixed_width", "read_ebcdic"]


def read(
    spark: SparkSession,
    file_path: str,
    raw_dml: str,
    format: str,
    **kwargs,
) -> DataFrame:
    """
    Factory entry point — pick the right reader by format name.

    Args:
        spark:     Active SparkSession.
        file_path: Path to the source file (local, HDFS, S3, …).
        raw_dml:   Schema definition string.
        format:    One of 'delimited', 'fixed_width'.
        **kwargs:  Passed through to the reader (e.g. skip_header=True).
    """
    reader_cls = _READERS.get(format)
    if reader_cls is None:
        raise ValueError(
            f"Unknown format '{format}'. Supported: {sorted(_READERS)}"
        )
    return reader_cls().read(spark, file_path, raw_dml, **kwargs)
