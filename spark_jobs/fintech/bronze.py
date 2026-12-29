"""
FinTech Market Bronze Layer (PySpark)
-------------------------------------
Reads raw scraped Binance OHLCV JSON Lines (.jsonl) untouched, attaches Bronze
ingestion metadata (bronze_ingested_at, source_file), and writes Parquet.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> int:
    raw_dir = os.environ.get("RAW_DIR", "/opt/airflow/data/raw/fintech")
    bronze_dir = os.environ.get("BRONZE_DIR", "/opt/airflow/data/bronze/fintech_pyspark")

    spark = SparkSession.builder.appName("FintechBronzePySpark").getOrCreate()

    try:
        # 1. Load all raw JSONL files produced by fetch_market_data.py
        raw_df = spark.read.json(f"{raw_dir}/*.jsonl")

        # 2. Add Bronze audit metadata without modifying raw market strings
        bronze_df = (
            raw_df
            .withColumn("bronze_ingested_at", F.current_timestamp())
            .withColumn("source_file", F.input_file_name())
        )

        print(f"Bronze FinTech candles (PySpark): {bronze_df.count()}")
        bronze_df.printSchema()
        bronze_df.show(5, truncate=False)

        # 3. Persist as Parquet in Bronze zone
        bronze_df.write.mode("overwrite").parquet(bronze_dir)
        print(f"Bronze layer written successfully to {bronze_dir}")
        return 0
    except Exception as exc:
        print(f"FinTech Bronze PySpark job failed: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
