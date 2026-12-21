"""Writes the gold tables read by the benchmark queries as Parquet in the volume, for engines outside Databricks."""
from pyspark.sql import SparkSession

OUTPUT = "/Volumes/workspace/inmet/raw/export/gold"
TABLES = ["dim_station", "dim_date", "dim_hour", "fact_measurement_hourly"]
RECORDS_PER_FILE = 2_000_000

spark = SparkSession.builder.getOrCreate()
# Snowflake reads microsecond timestamps; the default writes the legacy INT96.
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")


def export(table: str) -> int:
    frame = spark.table(f"workspace.gold.{table}")
    frame.write.mode("overwrite").option("maxRecordsPerFile", RECORDS_PER_FILE).parquet(f"{OUTPUT}/{table}")
    return frame.count()


if __name__ == "__main__":
    for table in TABLES:
        print(f"{table}: {export(table)} rows")
