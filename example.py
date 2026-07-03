"""
Example: read a variable-delimiter file defined by a raw_dml string.

Sample file (data.txt):
    Alice|30,Engineer~100000.0;true
    Bob|25,Analyst~75000.0;false
"""

from pyspark.sql import SparkSession
from readers import read_delimited

RAW_DML = (
    "name,'|',STRING,NULL |sdw|"
    "age,',',INTEGER,NULL |sdw|"
    "role,'~',STRING,NULL |sdw|"
    "salary,';',DOUBLE,NULL |sdw|"
    "active,'\\n',BOOLEAN,NULL"
)

if __name__ == "__main__":
    spark = SparkSession.builder.master("local[*]").appName("DelimitedReader").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = read_delimited(spark, "data.txt", RAW_DML)
    df.printSchema()
    df.show(truncate=False)
