from abc import ABC, abstractmethod
from pyspark.sql import SparkSession, DataFrame


class BaseReader(ABC):
    @abstractmethod
    def read(self, spark: SparkSession, file_path: str, raw_dml: str, **kwargs) -> DataFrame:
        """Read a file into a typed PySpark DataFrame."""
