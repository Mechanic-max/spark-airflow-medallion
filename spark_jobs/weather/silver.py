"""
Weather Silver Layer (PySpark)
------------------------------
Reads Bronze Parquet, parses messy scraped strings (HTML timestamps, "6&nbsp;°C",
"No wind", "93%", "1023 mbar", "16&nbsp;km"), applies data-quality rules &
deduplication, and writes Hive-partitioned Parquet by (country, obs_date).
"""

import os
import sys

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F


def extract_double(col_name: str, pattern: str) -> Column:
    """Extract a regex capture group as double; return null if unmatched."""
    matched = F.regexp_extract(F.col(col_name), pattern, 1)
    return F.when(F.length(matched) > 0, matched.cast("double")).otherwise(F.lit(None).cast("double"))


def extract_int(col_name: str, pattern: str) -> Column:
    """Extract a regex capture group as int; return null if unmatched."""
    matched = F.regexp_extract(F.col(col_name), pattern, 1)
    return F.when(F.length(matched) > 0, matched.cast("int")).otherwise(F.lit(None).cast("int"))


def main() -> int:
    bronze_dir = os.environ.get("BRONZE_DIR", "/opt/airflow/data/bronze/weather_pyspark")
    silver_dir = os.environ.get("SILVER_DIR", "/opt/airflow/data/silver/weather_pyspark")

    spark = (
        SparkSession.builder
        .appName("WeatherSilverPySpark")
        .getOrCreate()
    )

    try:
        bronze_df = spark.read.parquet(bronze_dir)
        bronze_count = bronze_df.count()
        print(f"Read {bronze_count} rows from Bronze ({bronze_dir})")

        cleaned_df = (
            bronze_df
            .withColumn("country", F.initcap(F.regexp_replace(F.trim(F.col("country")), "-", " ")))
            .withColumn("city", F.initcap(F.regexp_replace(F.trim(F.col("city")), "-", " ")))
            .withColumn("obs_date", F.to_date(F.col("observation_date"), "yyyy-MM-dd"))
            .withColumn("obs_time_hhmm", F.regexp_extract(F.col("time_raw"), r"^(\d{2}:\d{2})", 1))
            .withColumn(
                "obs_timestamp",
                F.to_timestamp(
                    F.concat_ws(" ", F.col("observation_date"), F.col("obs_time_hhmm")),
                    "yyyy-MM-dd HH:mm",
                ),
            )
            .withColumn("temp_c", extract_double("temperature_raw", r"(-?\d+(?:\.\d+)?)"))
            .withColumn(
                "wind_kmh",
                F.when(F.lower(F.col("wind_raw")).contains("no wind"), F.lit(0.0))
                .otherwise(extract_double("wind_raw", r"(\d+(?:\.\d+)?)")),
            )
            .withColumn("wind_deg", extract_int("wind_dir_raw", r"from (\d+)"))
            .withColumn("humidity_pct", extract_int("humidity_raw", r"(\d+)"))
            .withColumn("pressure_mbar", extract_double("barometer_raw", r"(\d+(?:\.\d+)?)"))
            .withColumn("visibility_km", extract_double("visibility_raw", r"(\d+(?:\.\d+)?)"))
            .withColumn("weather_condition", F.trim(F.regexp_replace(F.col("weather_raw"), r"\.$", "")))
            .withColumn("silver_processed_at", F.current_timestamp())
        )

        silver_df = (
            cleaned_df
            .filter(F.col("city_slug").isNotNull() & F.col("obs_timestamp").isNotNull())
            .dropDuplicates(["city_slug", "obs_timestamp"])
            .select(
                "city_slug",
                "country",
                "city",
                "obs_date",
                "obs_timestamp",
                "temp_c",
                "wind_kmh",
                "wind_deg",
                "humidity_pct",
                "pressure_mbar",
                "visibility_km",
                "weather_condition",
                "scraped_at",
                "bronze_ingested_at",
                "silver_processed_at",
            )
        )

        silver_count = silver_df.count()
        print(
            f"Silver weather rows (PySpark): {silver_count} "
            f"(dropped {bronze_count - silver_count} invalid/duplicate rows)"
        )
        silver_df.printSchema()
        silver_df.orderBy("city", "obs_timestamp").show(10, truncate=False)

        (
            silver_df.write
            .mode("overwrite")
            .partitionBy("country", "obs_date")
            .parquet(silver_dir)
        )
        print(f"Silver layer written successfully to {silver_dir}")
        return 0
    except Exception as exc:
        print(f"Silver PySpark job failed: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
