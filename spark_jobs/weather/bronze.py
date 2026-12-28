"""
Weather Bronze Layer (PySpark)
------------------------------
Reads raw scraped weather JSON Lines (.jsonl) as-is, attaches Bronze ingestion
metadata (bronze_ingested_at, source_file), and writes Parquet to the Bronze zone.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> int:
    raw_dir = os.environ.get("RAW_DIR", "/opt/airflow/data/raw/weather")
    bronze_dir = os.environ.get("BRONZE_DIR", "/opt/airflow/data/bronze/weather_pyspark")

    spark = (
        SparkSession.builder
        .appName("WeatherBronzePySpark")
        .getOrCreate()
    )

    try:
        raw_df = spark.read.json(f"{raw_dir}/*.jsonl")

        bronze_df = (
            raw_df
            .withColumn("bronze_ingested_at", F.current_timestamp())
            .withColumn("source_file", F.input_file_name())
        )

        print(f"Bronze weather rows (PySpark): {bronze_df.count()}")
        bronze_df.printSchema()
        bronze_df.show(5, truncate=False)

        bronze_df.write.mode("overwrite").parquet(bronze_dir)
        print(f"Bronze layer written successfully to {bronze_dir}")
        return 0
    except Exception as exc:
        print(f"Bronze PySpark job failed: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
