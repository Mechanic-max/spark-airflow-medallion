import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

val silverDir = sys.env.getOrElse("SILVER_DIR", "/opt/airflow/data/silver/weather")
val goldDir   = sys.env.getOrElse("GOLD_DIR", "/opt/airflow/data/gold/weather")

try {
  val silverDF = spark.read.parquet(silverDir)
  println(s"Read ${silverDF.count()} cleaned rows from Silver ($silverDir)")

  // -------------------------------------------------------------------------
  // Gold Table 1: Daily City Weather Summary + 7-Day Rolling Temp (Window)
  // -------------------------------------------------------------------------
  val dailyBaseDF = silverDF
    .groupBy("country", "city", "obs_date")
    .agg(
      count("*").as("obs_count"),
      round(min("temp_c"), 2).as("min_temp_c"),
      round(max("temp_c"), 2).as("max_temp_c"),
      round(avg("temp_c"), 2).as("avg_temp_c"),
      round(max("temp_c") - min("temp_c"), 2).as("temp_range_c"),
      round(avg("wind_kmh"), 2).as("avg_wind_kmh"),
      round(max("wind_kmh"), 2).as("max_wind_kmh"),
      round(avg("humidity_pct"), 1).as("avg_humidity_pct"),
      round(avg("pressure_mbar"), 1).as("avg_pressure_mbar"),
      round(avg("visibility_km"), 2).as("avg_visibility_km")
    )

  val cityDateWindow = Window
    .partitionBy("country", "city")
    .orderBy("obs_date")

  val rolling7dWindow = cityDateWindow.rowsBetween(-6, 0)

  val dailySummaryDF = dailyBaseDF
    .withColumn("rolling_7d_avg_temp_c", round(avg("avg_temp_c").over(rolling7dWindow), 2))
    .withColumn("prev_day_avg_temp_c", lag("avg_temp_c", 1).over(cityDateWindow))
    .withColumn(
      "temp_change_vs_prev_day_c",
      round(col("avg_temp_c") - col("prev_day_avg_temp_c"), 2)
    )
    .withColumn("gold_processed_at", current_timestamp())
    .orderBy("country", "city", "obs_date")

  println("\n=== Gold 1: Daily City Summary (sample) ===")
  dailySummaryDF.show(12, truncate = false)
  dailySummaryDF.write.mode("overwrite").parquet(s"$goldDir/daily_city_summary")

  // -------------------------------------------------------------------------
  // Gold Table 2: Weather Condition Breakdown Ranked per City
  // -------------------------------------------------------------------------
  val conditionRankWindow = Window
    .partitionBy("country", "city")
    .orderBy(desc("obs_count"))

  val conditionSummaryDF = silverDF
    .filter(col("weather_condition").isNotNull && length(col("weather_condition")) > 0)
    .groupBy("country", "city", "weather_condition")
    .agg(
      count("*").as("obs_count"),
      round(avg("temp_c"), 2).as("avg_temp_c"),
      round(avg("wind_kmh"), 2).as("avg_wind_kmh"),
      round(avg("visibility_km"), 2).as("avg_visibility_km")
    )
    .withColumn("condition_rank", row_number().over(conditionRankWindow))
    .withColumn("gold_processed_at", current_timestamp())
    .orderBy("country", "city", "condition_rank")

  println("\n=== Gold 2: Top Weather Conditions per City (sample) ===")
  conditionSummaryDF.filter(col("condition_rank") <= 3).show(15, truncate = false)
  conditionSummaryDF.write.mode("overwrite").parquet(s"$goldDir/weather_condition_summary")

  // -------------------------------------------------------------------------
  // Gold Table 3: Extreme Weather Alerts (Freezing, High Wind, Dense Fog)
  // -------------------------------------------------------------------------
  val alertsDF = silverDF
    .withColumn(
      "alert_type",
      when(col("temp_c") <= 0.0, lit("FREEZING"))
        .when(col("wind_kmh") >= 35.0, lit("HIGH_WIND"))
        .when(col("visibility_km") <= 2.0, lit("LOW_VISIBILITY_FOG"))
        .otherwise(lit(null))
    )
    .filter(col("alert_type").isNotNull)
    .select(
      col("country"),
      col("city"),
      col("obs_date"),
      col("obs_timestamp"),
      col("alert_type"),
      col("temp_c"),
      col("wind_kmh"),
      col("visibility_km"),
      col("weather_condition"),
      current_timestamp().as("gold_processed_at")
    )
    .orderBy("obs_timestamp")

  println(s"\n=== Gold 3: Extreme Weather Alerts (${alertsDF.count()} total alerts) ===")
  alertsDF.show(12, truncate = false)
  alertsDF.write.mode("overwrite").parquet(s"$goldDir/extreme_weather_alerts")

  // -------------------------------------------------------------------------
  // Gold Table 4: Tourist Comfort, Cloudiness & Visibility Suitability
  // -------------------------------------------------------------------------
  val condLower = lower(coalesce(col("weather_condition"), lit("")))

  val enrichedForTouristDF = silverDF
    .withColumn(
      "is_cloudy_or_poor",
      when(
        condLower.contains("cloud") ||
          condLower.contains("overcast") ||
          condLower.contains("fog") ||
          condLower.contains("mist") ||
          condLower.contains("haze") ||
          condLower.contains("rain") ||
          condLower.contains("snow"),
        lit(1)
      ).otherwise(lit(0))
    )
    .withColumn(
      "is_clear_or_sunny",
      when(
        condLower.contains("clear") ||
          condLower.contains("sunny") ||
          condLower.contains("fair"),
        lit(1)
      ).otherwise(lit(0))
    )
    .withColumn(
      "is_low_visibility",
      when(col("visibility_km").isNotNull && col("visibility_km") <= 5.0, lit(1)).otherwise(lit(0))
    )

  val touristBaseDF = enrichedForTouristDF
    .groupBy("country", "city")
    .agg(
      count("*").as("total_obs"),
      round(avg("temp_c"), 2).as("avg_temp_c"),
      round(min("temp_c"), 2).as("min_temp_c"),
      round(max("temp_c"), 2).as("max_temp_c"),
      round(avg("wind_kmh"), 2).as("avg_wind_kmh"),
      round(avg("visibility_km"), 2).as("avg_visibility_km"),
      round(avg("is_cloudy_or_poor") * 100.0, 1).as("cloudy_obs_pct"),
      round(avg("is_clear_or_sunny") * 100.0, 1).as("clear_sunny_pct"),
      round(avg("is_low_visibility") * 100.0, 1).as("low_visibility_pct")
    )

  // Tourist Comfort Score (0-100):
  //   Temp closeness to ideal 20°C (50 pts) + Visibility (25 pts)
  //   + Clear skies (15 pts) + Calm winds (10 pts)
  val tempScore = greatest(lit(0.0), lit(50.0) - abs(coalesce(col("avg_temp_c"), lit(0.0)) - lit(20.0)) * lit(2.0))
  val visScore  = least(lit(25.0), greatest(lit(0.0), coalesce(col("avg_visibility_km"), lit(0.0)) / lit(16.0) * lit(25.0)))
  val skyScore  = greatest(lit(0.0), (lit(100.0) - coalesce(col("cloudy_obs_pct"), lit(100.0))) / lit(100.0) * lit(15.0))
  val windScore = greatest(lit(0.0), lit(10.0) - coalesce(col("avg_wind_kmh"), lit(0.0)) * lit(0.25))

  val touristRankWindow = Window.orderBy(desc("tourist_comfort_score"))

  val touristSummaryDF = touristBaseDF
    .withColumn("tourist_comfort_score", round(tempScore + visScore + skyScore + windScore, 1))
    .withColumn("tourist_rank", row_number().over(touristRankWindow))
    .withColumn("gold_processed_at", current_timestamp())
    .orderBy("tourist_rank")

  println("\n=== Gold 4: Tourist Comfort, Cloudiness & Visibility Ranking ===")
  touristSummaryDF.show(10, truncate = false)
  touristSummaryDF.write.mode("overwrite").parquet(s"$goldDir/tourist_suitability_summary")

  println(s"\nAll 4 Gold tables written successfully to $goldDir")
  System.exit(0)
} catch {
  case e: Throwable =>
    e.printStackTrace()
    System.exit(1)
}
