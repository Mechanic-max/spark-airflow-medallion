import org.apache.spark.sql.functions._

val bronzeDir = sys.env.getOrElse("BRONZE_DIR", "/opt/airflow/data/bronze/fintech")
val silverDir = sys.env.getOrElse("SILVER_DIR", "/opt/airflow/data/silver/fintech")

try {
  val bronzeDF = spark.read.parquet(bronzeDir)
  val bronzeCount = bronzeDF.count()
  println(s"Read $bronzeCount raw candles from Bronze ($bronzeDir)")

  // Cast raw OHLCV strings, convert epoch milliseconds to UTC Timestamp, and engineer core market metrics
  val cleanedDF = bronzeDF
    .withColumn("symbol", upper(trim(col("symbol"))))
    .withColumn("open_ts", to_timestamp(col("open_time_ms") / lit(1000.0)))
    .withColumn("close_ts", to_timestamp(col("close_time_ms") / lit(1000.0)))
    .withColumn("trade_date", to_date(col("open_ts")))
    .withColumn("trade_hour_utc", hour(col("open_ts")))
    .withColumn("open_price", col("open_raw").cast("double"))
    .withColumn("high_price", col("high_raw").cast("double"))
    .withColumn("low_price", col("low_raw").cast("double"))
    .withColumn("close_price", col("close_raw").cast("double"))
    .withColumn("base_volume", col("volume_raw").cast("double"))
    .withColumn("quote_volume_usd", col("quote_volume_raw").cast("double"))
    .withColumn("taker_buy_quote_usd", col("taker_buy_quote_vol_raw").cast("double"))
    .withColumn("trade_count", col("trade_count").cast("long"))
    .withColumn(
      "hourly_return_pct",
      when(col("open_price") > 0, round((col("close_price") - col("open_price")) / col("open_price") * 100.0, 4))
    )
    .withColumn(
      "intraday_spread_pct",
      when(col("low_price") > 0, round((col("high_price") - col("low_price")) / col("low_price") * 100.0, 4))
    )
    .withColumn(
      "buy_pressure_pct",
      when(col("quote_volume_usd") > 0, round(col("taker_buy_quote_usd") / col("quote_volume_usd") * 100.0, 2))
    )
    .withColumn("silver_processed_at", current_timestamp())

  // Data quality rules: valid symbol, timestamp, positive prices, high >= low, deduplicated on (symbol, open_ts)
  val silverDF = cleanedDF
    .filter(
      col("symbol").isNotNull &&
        col("open_ts").isNotNull &&
        col("open_price") > 0 &&
        col("close_price") > 0 &&
        col("high_price") >= col("low_price")
    )
    .dropDuplicates("symbol", "open_ts")
    .select(
      col("symbol"),
      col("interval"),
      col("trade_date"),
      col("trade_hour_utc"),
      col("open_ts"),
      col("close_ts"),
      col("open_price"),
      col("high_price"),
      col("low_price"),
      col("close_price"),
      col("base_volume"),
      col("quote_volume_usd"),
      col("taker_buy_quote_usd"),
      col("trade_count"),
      col("hourly_return_pct"),
      col("intraday_spread_pct"),
      col("buy_pressure_pct"),
      col("fetched_at"),
      col("bronze_ingested_at"),
      col("silver_processed_at")
    )

  val silverCount = silverDF.count()
  println(s"Silver FinTech candles: $silverCount (dropped ${bronzeCount - silverCount} invalid/duplicate rows)")
  silverDF.printSchema()
  silverDF.orderBy(col("symbol"), col("open_ts").desc).show(10, truncate = false)

  silverDF.write
    .mode("overwrite")
    .partitionBy("symbol", "trade_date")
    .parquet(silverDir)

  println(s"Silver layer written successfully to $silverDir")
  System.exit(0)
} catch {
  case e: Throwable =>
    e.printStackTrace()
    System.exit(1)
}
