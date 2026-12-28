import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

val bronzeDir = sys.env.getOrElse("BRONZE_DIR", "/opt/airflow/data/bronze/weather")
val silverDir = sys.env.getOrElse("SILVER_DIR", "/opt/airflow/data/silver/weather")

// Reusable helper: extract a numeric capture group with regex; return null if not matched
def extractDouble(colName: String, pattern: String): Column = {
  val matched = regexp_extract(col(colName), pattern, 1)
  when(length(matched) > 0, matched.cast("double")).otherwise(lit(null).cast("double"))
}

def extractInt(colName: String, pattern: String): Column = {
  val matched = regexp_extract(col(colName), pattern, 1)
  when(length(matched) > 0, matched.cast("int")).otherwise(lit(null).cast("int"))
}

try {
  val bronzeDF = spark.read.parquet(bronzeDir)
  val bronzeCount = bronzeDF.count()
  println(s"Read $bronzeCount rows from Bronze ($bronzeDir)")

  // Parse raw strings (HTML timestamps, units like "6&nbsp;°C", "No wind", "93%", "1023 mbar")
  val cleanedDF = bronzeDF
    .withColumn("country", initcap(regexp_replace(trim(col("country")), "-", " ")))
    .withColumn("city", initcap(regexp_replace(trim(col("city")), "-", " ")))
    .withColumn("obs_date", to_date(col("observation_date"), "yyyy-MM-dd"))
    .withColumn("obs_time_hhmm", regexp_extract(col("time_raw"), "^(\\d{2}:\\d{2})", 1))
    .withColumn(
      "obs_timestamp",
      to_timestamp(concat_ws(" ", col("observation_date"), col("obs_time_hhmm")), "yyyy-MM-dd HH:mm")
    )
    .withColumn("temp_c", extractDouble("temperature_raw", "(-?\\d+(?:\\.\\d+)?)"))
    .withColumn(
      "wind_kmh",
      when(lower(col("wind_raw")).contains("no wind"), lit(0.0))
        .otherwise(extractDouble("wind_raw", "(\\d+(?:\\.\\d+)?)"))
    )
    .withColumn("wind_deg", extractInt("wind_dir_raw", "from (\\d+)"))
    .withColumn("humidity_pct", extractInt("humidity_raw", "(\\d+)"))
    .withColumn("pressure_mbar", extractDouble("barometer_raw", "(\\d+(?:\\.\\d+)?)"))
    .withColumn("visibility_km", extractDouble("visibility_raw", "(\\d+(?:\\.\\d+)?)"))
    .withColumn("weather_condition", trim(regexp_replace(col("weather_raw"), "\\.$", "")))
    .withColumn("silver_processed_at", current_timestamp())

  // Data quality rules: require valid city + timestamp, and deduplicate on natural key
  val silverDF = cleanedDF
    .filter(col("city_slug").isNotNull && col("obs_timestamp").isNotNull)
    .dropDuplicates("city_slug", "obs_timestamp")
    .select(
      col("city_slug"),
      col("country"),
      col("city"),
      col("obs_date"),
      col("obs_timestamp"),
      col("temp_c"),
      col("wind_kmh"),
      col("wind_deg"),
      col("humidity_pct"),
      col("pressure_mbar"),
      col("visibility_km"),
      col("weather_condition"),
      col("scraped_at"),
      col("bronze_ingested_at"),
      col("silver_processed_at")
    )

  val silverCount = silverDF.count()
  println(s"Silver weather rows after cleaning & deduplication: $silverCount (dropped ${bronzeCount - silverCount} invalid/duplicate rows)")
  silverDF.printSchema()
  silverDF.orderBy(col("city"), col("obs_timestamp")).show(10, truncate = false)

  silverDF.write
    .mode("overwrite")
    .partitionBy("country", "obs_date")
    .parquet(silverDir)

  println(s"Silver layer written successfully to $silverDir")
  System.exit(0)
} catch {
  case e: Throwable =>
    e.printStackTrace()
    System.exit(1)
}
