"""
Weather Gold Layer (PySpark)
----------------------------
Builds 3 analytics-ready Gold Parquet tables from Silver weather data:
  1. daily_city_summary        -> Daily min/max/avg KPIs + 7-day rolling temp + day-over-day delta
  2. weather_condition_summary -> Frequency & avg metrics per condition, ranked per city
  3. extreme_weather_alerts    -> Freezing, high-wind, and low-visibility fog alerts
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def main() -> int:
    silver_dir = os.environ.get("SILVER_DIR", "/opt/airflow/data/silver/weather_pyspark")
    gold_dir = os.environ.get("GOLD_DIR", "/opt/airflow/data/gold/weather_pyspark")

    spark = (
        SparkSession.builder
        .appName("WeatherGoldPySpark")
        .getOrCreate()
    )

    try:
        silver_df = spark.read.parquet(silver_dir)
        print(f"Read {silver_df.count()} cleaned rows from Silver ({silver_dir})")

        # ---------------------------------------------------------------------
        # Gold Table 1: Daily City Summary + 7-Day Rolling Temp (Window)
        # ---------------------------------------------------------------------
        daily_base_df = (
            silver_df
            .groupBy("country", "city", "obs_date")
            .agg(
                F.count("*").alias("obs_count"),
                F.round(F.min("temp_c"), 2).alias("min_temp_c"),
                F.round(F.max("temp_c"), 2).alias("max_temp_c"),
                F.round(F.avg("temp_c"), 2).alias("avg_temp_c"),
                F.round(F.max("temp_c") - F.min("temp_c"), 2).alias("temp_range_c"),
                F.round(F.avg("wind_kmh"), 2).alias("avg_wind_kmh"),
                F.round(F.max("wind_kmh"), 2).alias("max_wind_kmh"),
                F.round(F.avg("humidity_pct"), 1).alias("avg_humidity_pct"),
                F.round(F.avg("pressure_mbar"), 1).alias("avg_pressure_mbar"),
                F.round(F.avg("visibility_km"), 2).alias("avg_visibility_km"),
            )
        )

        city_date_window = Window.partitionBy("country", "city").orderBy("obs_date")
        rolling_7d_window = city_date_window.rowsBetween(-6, 0)

        daily_summary_df = (
            daily_base_df
            .withColumn("rolling_7d_avg_temp_c", F.round(F.avg("avg_temp_c").over(rolling_7d_window), 2))
            .withColumn("prev_day_avg_temp_c", F.lag("avg_temp_c", 1).over(city_date_window))
            .withColumn(
                "temp_change_vs_prev_day_c",
                F.round(F.col("avg_temp_c") - F.col("prev_day_avg_temp_c"), 2),
            )
            .withColumn("gold_processed_at", F.current_timestamp())
            .orderBy("country", "city", "obs_date")
        )

        print("\n=== Gold 1: Daily City Summary (PySpark sample) ===")
        daily_summary_df.show(12, truncate=False)
        daily_summary_df.write.mode("overwrite").parquet(f"{gold_dir}/daily_city_summary")

        # ---------------------------------------------------------------------
        # Gold Table 2: Weather Condition Breakdown Ranked per City
        # ---------------------------------------------------------------------
        condition_rank_window = Window.partitionBy("country", "city").orderBy(F.desc("obs_count"))

        condition_summary_df = (
            silver_df
            .filter(F.col("weather_condition").isNotNull() & (F.length(F.col("weather_condition")) > 0))
            .groupBy("country", "city", "weather_condition")
            .agg(
                F.count("*").alias("obs_count"),
                F.round(F.avg("temp_c"), 2).alias("avg_temp_c"),
                F.round(F.avg("wind_kmh"), 2).alias("avg_wind_kmh"),
                F.round(F.avg("visibility_km"), 2).alias("avg_visibility_km"),
            )
            .withColumn("condition_rank", F.row_number().over(condition_rank_window))
            .withColumn("gold_processed_at", F.current_timestamp())
            .orderBy("country", "city", "condition_rank")
        )

        print("\n=== Gold 2: Top Weather Conditions per City (PySpark sample) ===")
        condition_summary_df.filter(F.col("condition_rank") <= 3).show(15, truncate=False)
        condition_summary_df.write.mode("overwrite").parquet(f"{gold_dir}/weather_condition_summary")

        # ---------------------------------------------------------------------
        # Gold Table 3: Extreme Weather Alerts
        # ---------------------------------------------------------------------
        alerts_df = (
            silver_df
            .withColumn(
                "alert_type",
                F.when(F.col("temp_c") <= 0.0, F.lit("FREEZING"))
                .when(F.col("wind_kmh") >= 35.0, F.lit("HIGH_WIND"))
                .when(F.col("visibility_km") <= 2.0, F.lit("LOW_VISIBILITY_FOG"))
                .otherwise(F.lit(None)),
            )
            .filter(F.col("alert_type").isNotNull())
            .select(
                "country",
                "city",
                "obs_date",
                "obs_timestamp",
                "alert_type",
                "temp_c",
                "wind_kmh",
                "visibility_km",
                "weather_condition",
                F.current_timestamp().alias("gold_processed_at"),
            )
            .orderBy("obs_timestamp")
        )

        print(f"\n=== Gold 3: Extreme Weather Alerts ({alerts_df.count()} total alerts) ===")
        alerts_df.show(12, truncate=False)
        alerts_df.write.mode("overwrite").parquet(f"{gold_dir}/extreme_weather_alerts")

        # ---------------------------------------------------------------------
        # Gold Table 4: Tourist Comfort, Cloudiness & Visibility Suitability
        # ---------------------------------------------------------------------
        cond_lower = F.lower(F.coalesce(F.col("weather_condition"), F.lit("")))

        enriched_tourist_df = (
            silver_df
            .withColumn(
                "is_cloudy_or_poor",
                F.when(
                    cond_lower.contains("cloud")
                    | cond_lower.contains("overcast")
                    | cond_lower.contains("fog")
                    | cond_lower.contains("mist")
                    | cond_lower.contains("haze")
                    | cond_lower.contains("rain")
                    | cond_lower.contains("snow"),
                    F.lit(1),
                ).otherwise(F.lit(0)),
            )
            .withColumn(
                "is_clear_or_sunny",
                F.when(
                    cond_lower.contains("clear")
                    | cond_lower.contains("sunny")
                    | cond_lower.contains("fair"),
                    F.lit(1),
                ).otherwise(F.lit(0)),
            )
            .withColumn(
                "is_low_visibility",
                F.when(F.col("visibility_km").isNotNull() & (F.col("visibility_km") <= 5.0), F.lit(1)).otherwise(F.lit(0)),
            )
        )

        tourist_base_df = (
            enriched_tourist_df
            .groupBy("country", "city")
            .agg(
                F.count("*").alias("total_obs"),
                F.round(F.avg("temp_c"), 2).alias("avg_temp_c"),
                F.round(F.min("temp_c"), 2).alias("min_temp_c"),
                F.round(F.max("temp_c"), 2).alias("max_temp_c"),
                F.round(F.avg("wind_kmh"), 2).alias("avg_wind_kmh"),
                F.round(F.avg("visibility_km"), 2).alias("avg_visibility_km"),
                F.round(F.avg("is_cloudy_or_poor") * 100.0, 1).alias("cloudy_obs_pct"),
                F.round(F.avg("is_clear_or_sunny") * 100.0, 1).alias("clear_sunny_pct"),
                F.round(F.avg("is_low_visibility") * 100.0, 1).alias("low_visibility_pct"),
            )
        )

        # Tourist Comfort Score (0-100):
        #   Temp closeness to ideal 20°C (50 pts) + Visibility (25 pts)
        #   + Clear skies (15 pts) + Calm winds (10 pts)
        temp_score = F.greatest(
            F.lit(0.0),
            F.lit(50.0) - F.abs(F.coalesce(F.col("avg_temp_c"), F.lit(0.0)) - F.lit(20.0)) * F.lit(2.0),
        )
        vis_score = F.least(
            F.lit(25.0),
            F.greatest(F.lit(0.0), F.coalesce(F.col("avg_visibility_km"), F.lit(0.0)) / F.lit(16.0) * F.lit(25.0)),
        )
        sky_score = F.greatest(
            F.lit(0.0),
            (F.lit(100.0) - F.coalesce(F.col("cloudy_obs_pct"), F.lit(100.0))) / F.lit(100.0) * F.lit(15.0),
        )
        wind_score = F.greatest(
            F.lit(0.0),
            F.lit(10.0) - F.coalesce(F.col("avg_wind_kmh"), F.lit(0.0)) * F.lit(0.25),
        )

        tourist_rank_window = Window.orderBy(F.desc("tourist_comfort_score"))

        tourist_summary_df = (
            tourist_base_df
            .withColumn("tourist_comfort_score", F.round(temp_score + vis_score + sky_score + wind_score, 1))
            .withColumn("tourist_rank", F.row_number().over(tourist_rank_window))
            .withColumn("gold_processed_at", F.current_timestamp())
            .orderBy("tourist_rank")
        )

        print("\n=== Gold 4: Tourist Comfort, Cloudiness & Visibility Ranking ===")
        tourist_summary_df.show(10, truncate=False)
        tourist_summary_df.write.mode("overwrite").parquet(f"{gold_dir}/tourist_suitability_summary")

        print(f"\nAll 4 Gold PySpark tables written successfully to {gold_dir}")
        return 0
    except Exception as exc:
        print(f"Gold PySpark job failed: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
