"""
FinTech Market Silver Layer (PySpark)
-------------------------------------
Reads Bronze Parquet, casts raw OHLCV strings to numeric types, converts epoch
milliseconds to UTC timestamps, engineers hourly financial metrics (return %,
intraday spread %, taker buy pressure %), enforces data quality rules,
deduplicates on (symbol, open_ts), and writes Hive-partitioned Parquet.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> int:
    bronze_dir = os.environ.get("BRONZE_DIR", "/opt/airflow/data/bronze/fintech_pyspark")
    silver_dir = os.environ.get("SILVER_DIR", "/opt/airflow/data/silver/fintech_pyspark")

    spark = SparkSession.builder.appName("FintechSilverPySpark").getOrCreate()

    try:
        bronze_df = spark.read.parquet(bronze_dir)
        bronze_count = bronze_df.count()
        print(f"Read {bronze_count} raw candles from Bronze ({bronze_dir})")

        # 1. Cast types, parse epoch ms -> Timestamp, and engineer hourly financial features
        cleaned_df = (
            bronze_df
            .withColumn("symbol", F.upper(F.trim(F.col("symbol"))))
            .withColumn("open_ts", F.to_timestamp(F.col("open_time_ms") / F.lit(1000.0)))
            .withColumn("close_ts", F.to_timestamp(F.col("close_time_ms") / F.lit(1000.0)))
            .withColumn("trade_date", F.to_date(F.col("open_ts")))
            .withColumn("trade_hour_utc", F.hour(F.col("open_ts")))
            .withColumn("open_price", F.col("open_raw").cast("double"))
            .withColumn("high_price", F.col("high_raw").cast("double"))
            .withColumn("low_price", F.col("low_raw").cast("double"))
            .withColumn("close_price", F.col("close_raw").cast("double"))
            .withColumn("base_volume", F.col("volume_raw").cast("double"))
            .withColumn("quote_volume_usd", F.col("quote_volume_raw").cast("double"))
            .withColumn("taker_buy_quote_usd", F.col("taker_buy_quote_vol_raw").cast("double"))
            .withColumn("trade_count", F.col("trade_count").cast("long"))
            .withColumn(
                "hourly_return_pct",
                F.when(
                    F.col("open_price") > 0,
                    F.round((F.col("close_price") - F.col("open_price")) / F.col("open_price") * 100.0, 4),
                ),
            )
            .withColumn(
                "intraday_spread_pct",
                F.when(
                    F.col("low_price") > 0,
                    F.round((F.col("high_price") - F.col("low_price")) / F.col("low_price") * 100.0, 4),
                ),
            )
            .withColumn(
                "buy_pressure_pct",
                F.when(
                    F.col("quote_volume_usd") > 0,
                    F.round(F.col("taker_buy_quote_usd") / F.col("quote_volume_usd") * 100.0, 2),
                ),
            )
            .withColumn("silver_processed_at", F.current_timestamp())
        )

        # 2. Enforce data quality & deduplicate natural key (symbol, open_ts)
        silver_df = (
            cleaned_df
            .filter(
                F.col("symbol").isNotNull()
                & F.col("open_ts").isNotNull()
                & (F.col("open_price") > 0)
                & (F.col("close_price") > 0)
                & (F.col("high_price") >= F.col("low_price"))
            )
            .dropDuplicates(["symbol", "open_ts"])
            .select(
                "symbol",
                "interval",
                "trade_date",
                "trade_hour_utc",
                "open_ts",
                "close_ts",
                "open_price",
                "high_price",
                "low_price",
                "close_price",
                "base_volume",
                "quote_volume_usd",
                "taker_buy_quote_usd",
                "trade_count",
                "hourly_return_pct",
                "intraday_spread_pct",
                "buy_pressure_pct",
                "fetched_at",
                "bronze_ingested_at",
                "silver_processed_at",
            )
        )

        silver_count = silver_df.count()
        print(
            f"Silver FinTech candles (PySpark): {silver_count} "
            f"(dropped {bronze_count - silver_count} invalid/duplicate rows)"
        )
        silver_df.printSchema()
        silver_df.orderBy("symbol", F.desc("open_ts")).show(10, truncate=False)

        # 3. Save as Hive-partitioned Parquet by symbol & trade_date
        (
            silver_df.write
            .mode("overwrite")
            .partitionBy("symbol", "trade_date")
            .parquet(silver_dir)
        )
        print(f"Silver layer written successfully to {silver_dir}")
        return 0
    except Exception as exc:
        print(f"FinTech Silver PySpark job failed: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
