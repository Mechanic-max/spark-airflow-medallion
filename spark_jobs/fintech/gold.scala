import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

val silverDir = sys.env.getOrElse("SILVER_DIR", "/opt/airflow/data/silver/fintech")
val goldDir   = sys.env.getOrElse("GOLD_DIR", "/opt/airflow/data/gold/fintech")

try {
  val silverDF = spark.read.parquet(silverDir)
  println(s"Read ${silverDF.count()} cleaned candles from Silver ($silverDir)")

  // -------------------------------------------------------------------------
  // Gold Table 1: Daily Market Summary + 7-Day Rolling MA & Volatility
  // -------------------------------------------------------------------------
  val dailyBaseDF = silverDF
    .groupBy("symbol", "trade_date")
    .agg(
      count("*").as("candle_count"),
      round(expr("min_by(open_price, open_ts)"), 4).as("daily_open"),
      round(max("high_price"), 4).as("daily_high"),
      round(min("low_price"), 4).as("daily_low"),
      round(expr("max_by(close_price, open_ts)"), 4).as("daily_close"),
      round(sum("quote_volume_usd"), 2).as("daily_volume_usd"),
      sum("trade_count").as("daily_trade_count"),
      round(avg("buy_pressure_pct"), 2).as("avg_buy_pressure_pct"),
      round(stddev("hourly_return_pct"), 4).as("intraday_volatility_pct")
    )
    .withColumn(
      "daily_return_pct",
      when(col("daily_open") > 0, round((col("daily_close") - col("daily_open")) / col("daily_open") * 100.0, 2))
    )

  val symbolDateWin = Window.partitionBy("symbol").orderBy("trade_date")
  val rolling7dWin  = symbolDateWin.rowsBetween(-6, 0)

  val dailySummaryDF = dailyBaseDF
    .withColumn("rolling_7d_ma_close", round(avg("daily_close").over(rolling7dWin), 4))
    .withColumn("rolling_7d_volatility_pct", round(stddev("daily_return_pct").over(rolling7dWin), 4))
    .withColumn("prev_day_close", lag("daily_close", 1).over(symbolDateWin))
    .withColumn("gold_processed_at", current_timestamp())
    .orderBy("symbol", "trade_date")

  println("\n=== Gold 1: Daily Market Summary (sample) ===")
  dailySummaryDF.show(12, truncate = false)
  dailySummaryDF.write.mode("overwrite").parquet(s"$goldDir/daily_market_summary")

  // -------------------------------------------------------------------------
  // Gold Table 2: Real-Time Hourly Market Anomalies (24h Rolling Z-Score)
  // -------------------------------------------------------------------------
  val prior24hWin = Window.partitionBy("symbol").orderBy("open_ts").rowsBetween(-24, -1)

  val anomaliesDF = silverDF
    .withColumn("prior_obs", count("hourly_return_pct").over(prior24hWin))
    .withColumn("baseline_avg_ret", avg("hourly_return_pct").over(prior24hWin))
    .withColumn("baseline_std_ret", stddev("hourly_return_pct").over(prior24hWin))
    .withColumn("baseline_avg_vol", avg("quote_volume_usd").over(prior24hWin))
    .withColumn(
      "return_z_score",
      when(
        col("prior_obs") >= 12 && col("baseline_std_ret") > 0,
        round((col("hourly_return_pct") - col("baseline_avg_ret")) / col("baseline_std_ret"), 2)
      )
    )
    .withColumn(
      "volume_spike_ratio",
      when(
        col("prior_obs") >= 12 && col("baseline_avg_vol") > 0,
        round(col("quote_volume_usd") / col("baseline_avg_vol"), 2)
      )
    )
    .withColumn(
      "anomaly_type",
      when(col("return_z_score") >= 2.5, lit("PRICE_SURGE"))
        .when(col("return_z_score") <= -2.5, lit("PRICE_CRASH"))
        .when(col("volume_spike_ratio") >= 3.0, lit("VOLUME_SPIKE"))
        .otherwise(lit(null))
    )
    .filter(col("anomaly_type").isNotNull)
    .select(
      col("symbol"),
      col("trade_date"),
      col("open_ts"),
      col("anomaly_type"),
      col("close_price"),
      col("hourly_return_pct"),
      col("return_z_score"),
      col("quote_volume_usd"),
      col("volume_spike_ratio"),
      col("buy_pressure_pct"),
      current_timestamp().as("gold_processed_at")
    )
    .orderBy(col("open_ts").desc)

  println(s"\n=== Gold 2: Market Anomalies (${anomaliesDF.count()} spikes/crashes detected) ===")
  anomaliesDF.show(12, truncate = false)
  anomaliesDF.write.mode("overwrite").parquet(s"$goldDir/market_anomalies")

  // -------------------------------------------------------------------------
  // Gold Table 3: Risk-Reward & Max Drawdown Ranking per Asset
  // -------------------------------------------------------------------------
  val runningPeakWin = Window
    .partitionBy("symbol")
    .orderBy("open_ts")
    .rowsBetween(Window.unboundedPreceding, 0)

  val withDrawdownDF = silverDF
    .withColumn("running_peak_close", max("close_price").over(runningPeakWin))
    .withColumn(
      "drawdown_pct",
      when(col("running_peak_close") > 0, (col("close_price") - col("running_peak_close")) / col("running_peak_close") * 100.0)
    )

  val riskBaseDF = withDrawdownDF
    .groupBy("symbol")
    .agg(
      count("*").as("total_candles"),
      round(expr("min_by(close_price, open_ts)"), 4).as("period_start_close"),
      round(expr("max_by(close_price, open_ts)"), 4).as("period_end_close"),
      round(avg("hourly_return_pct"), 4).as("avg_hourly_return_pct"),
      round(stddev("hourly_return_pct"), 4).as("hourly_volatility_pct"),
      round(min("drawdown_pct"), 2).as("max_drawdown_pct"),
      round(sum("quote_volume_usd") / 1e6, 2).as("total_volume_million_usd"),
      round(avg("buy_pressure_pct"), 2).as("avg_buy_pressure_pct")
    )
    .withColumn(
      "total_return_pct",
      round((col("period_end_close") - col("period_start_close")) / col("period_start_close") * 100.0, 2)
    )
    .withColumn(
      "risk_adjusted_score",
      when(col("hourly_volatility_pct") > 0, round(col("total_return_pct") / col("hourly_volatility_pct"), 2))
        .otherwise(lit(0.0))
    )

  val rankWin = Window.orderBy(desc("risk_adjusted_score"))

  val riskRewardDF = riskBaseDF
    .withColumn("performance_rank", row_number().over(rankWin))
    .withColumn("gold_processed_at", current_timestamp())
    .orderBy("performance_rank")

  println("\n=== Gold 3: Risk-Reward & Drawdown Ranking ===")
  riskRewardDF.show(10, truncate = false)
  riskRewardDF.write.mode("overwrite").parquet(s"$goldDir/risk_reward_ranking")

  // -------------------------------------------------------------------------
  // Gold Table 4: Hourly Trading Liquidity Profile (UTC Hours 0-23)
  // -------------------------------------------------------------------------
  val hourlyLiquidityDF = silverDF
    .groupBy("symbol", "trade_hour_utc")
    .agg(
      round(avg("quote_volume_usd") / 1e6, 3).as("avg_hourly_volume_million_usd"),
      round(avg("intraday_spread_pct"), 4).as("avg_spread_pct"),
      round(avg("trade_count"), 0).as("avg_trade_count")
    )
    .withColumn("gold_processed_at", current_timestamp())
    .orderBy("symbol", "trade_hour_utc")

  println("\n=== Gold 4: Hourly Liquidity Profile (sample) ===")
  hourlyLiquidityDF.show(12, truncate = false)
  hourlyLiquidityDF.write.mode("overwrite").parquet(s"$goldDir/hourly_liquidity_profile")

  // -------------------------------------------------------------------------
  // Gold Table 5: Past 10-Day Bullish / Bearish Trend & Momentum Signals
  // -------------------------------------------------------------------------
  val rolling3dWin = symbolDateWin.rowsBetween(-2, 0)
  val latestRankWin = Window.partitionBy("symbol").orderBy(desc("trade_date"))

  val dailySignalsDF = dailySummaryDF
    .withColumn("ma_3d", round(avg("daily_close").over(rolling3dWin), 4))
    .withColumn("close_7d_ago", lag("daily_close", 6).over(symbolDateWin))
    .withColumn("close_10d_ago", lag("daily_close", 9).over(symbolDateWin))
    .withColumn("days_analyzed", count("*").over(Window.partitionBy("symbol")))
    .withColumn("recency_rank", row_number().over(latestRankWin))
    .filter(col("recency_rank") === 1)
    .withColumn(
      "return_7d_pct",
      when(col("close_7d_ago") > 0, round((col("daily_close") - col("close_7d_ago")) / col("close_7d_ago") * 100.0, 2))
        .otherwise(lit(0.0))
    )
    .withColumn(
      "return_10d_pct",
      when(col("close_10d_ago") > 0, round((col("daily_close") - col("close_10d_ago")) / col("close_10d_ago") * 100.0, 2))
        .otherwise(col("return_7d_pct"))
    )
    .withColumn(
      "ma_crossover_pct",
      when(col("rolling_7d_ma_close") > 0, round((col("ma_3d") - col("rolling_7d_ma_close")) / col("rolling_7d_ma_close") * 100.0, 2))
        .otherwise(lit(0.0))
    )
    .withColumn(
      "trend_signal",
      when(col("ma_3d") > col("rolling_7d_ma_close") && col("return_7d_pct") > 0, lit("BULLISH"))
        .when(col("ma_3d") < col("rolling_7d_ma_close") && col("return_7d_pct") < 0, lit("BEARISH"))
        .otherwise(lit("NEUTRAL"))
    )
    .withColumn(
      "momentum_score",
      round(col("return_7d_pct") * 0.45 + col("return_10d_pct") * 0.35 + col("ma_crossover_pct") * 0.20, 2)
    )

  val promisingRankWin = Window.orderBy(desc("momentum_score"))

  val trendSignalsDF = dailySignalsDF
    .withColumn("promising_rank", row_number().over(promisingRankWin))
    .select(
      col("promising_rank"),
      col("symbol"),
      col("trade_date").as("as_of_date"),
      col("days_analyzed"),
      col("daily_close").as("latest_close"),
      col("ma_3d"),
      col("rolling_7d_ma_close").as("ma_7d"),
      col("ma_crossover_pct"),
      col("return_7d_pct"),
      col("return_10d_pct"),
      col("avg_buy_pressure_pct"),
      col("momentum_score"),
      col("trend_signal"),
      current_timestamp().as("gold_processed_at")
    )
    .orderBy("promising_rank")

  println("\n=== Gold 5: Past 10-Day Bullish / Bearish Trend & Promising Ranking ===")
  trendSignalsDF.show(10, truncate = false)
  trendSignalsDF.write.mode("overwrite").parquet(s"$goldDir/market_trend_signals")

  println(s"\nAll 5 FinTech Gold tables written successfully to $goldDir")
  System.exit(0)
} catch {
  case e: Throwable =>
    e.printStackTrace()
    System.exit(1)
}
