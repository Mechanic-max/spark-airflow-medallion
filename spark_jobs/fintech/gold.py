"""
FinTech Market Gold Layer (PySpark)
-----------------------------------
Builds 5 analytics-ready FinTech Gold Parquet tables from Silver candles:
  1. daily_market_summary     -> Daily OHLC, USD volume, 7d rolling MA & volatility
  2. market_anomalies         -> 24h rolling Z-score detector (PRICE_SURGE / PRICE_CRASH / VOLUME_SPIKE)
  3. risk_reward_ranking      -> Period return %, volatility, max drawdown & risk-adjusted rank
  4. hourly_liquidity_profile -> Avg hourly USD volume & spread across UTC hours 0-23
  5. market_trend_signals     -> Past 10-day Bullish/Bearish signal, MA3 vs MA7 crossover & promising rank
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def main() -> int:
    silver_dir = os.environ.get("SILVER_DIR", "/opt/airflow/data/silver/fintech_pyspark")
    gold_dir = os.environ.get("GOLD_DIR", "/opt/airflow/data/gold/fintech_pyspark")

    spark = SparkSession.builder.appName("FintechGoldPySpark").getOrCreate()

    try:
        silver_df = spark.read.parquet(silver_dir)
        print(f"Read {silver_df.count()} cleaned candles from Silver ({silver_dir})")

        # ---------------------------------------------------------------------
        # Gold Table 1: Daily Market Summary + 7-Day Rolling MA & Volatility
        # ---------------------------------------------------------------------
        daily_base_df = (
            silver_df
            .groupBy("symbol", "trade_date")
            .agg(
                F.count("*").alias("candle_count"),
                F.round(F.expr("min_by(open_price, open_ts)"), 4).alias("daily_open"),
                F.round(F.max("high_price"), 4).alias("daily_high"),
                F.round(F.min("low_price"), 4).alias("daily_low"),
                F.round(F.expr("max_by(close_price, open_ts)"), 4).alias("daily_close"),
                F.round(F.sum("quote_volume_usd"), 2).alias("daily_volume_usd"),
                F.sum("trade_count").alias("daily_trade_count"),
                F.round(F.avg("buy_pressure_pct"), 2).alias("avg_buy_pressure_pct"),
                F.round(F.stddev("hourly_return_pct"), 4).alias("intraday_volatility_pct"),
            )
            .withColumn(
                "daily_return_pct",
                F.when(
                    F.col("daily_open") > 0,
                    F.round((F.col("daily_close") - F.col("daily_open")) / F.col("daily_open") * 100.0, 2),
                ),
            )
        )

        symbol_date_win = Window.partitionBy("symbol").orderBy("trade_date")
        rolling_7d_win = symbol_date_win.rowsBetween(-6, 0)

        daily_summary_df = (
            daily_base_df
            .withColumn("rolling_7d_ma_close", F.round(F.avg("daily_close").over(rolling_7d_win), 4))
            .withColumn("rolling_7d_volatility_pct", F.round(F.stddev("daily_return_pct").over(rolling_7d_win), 4))
            .withColumn("prev_day_close", F.lag("daily_close", 1).over(symbol_date_win))
            .withColumn("gold_processed_at", F.current_timestamp())
            .orderBy("symbol", "trade_date")
        )

        print("\n=== Gold 1: Daily Market Summary (PySpark sample) ===")
        daily_summary_df.show(12, truncate=False)
        daily_summary_df.write.mode("overwrite").parquet(f"{gold_dir}/daily_market_summary")

        # ---------------------------------------------------------------------
        # Gold Table 2: Hourly Market Anomalies (24h Rolling Z-Score)
        # ---------------------------------------------------------------------
        prior_24h_win = Window.partitionBy("symbol").orderBy("open_ts").rowsBetween(-24, -1)

        anomalies_df = (
            silver_df
            .withColumn("prior_obs", F.count("hourly_return_pct").over(prior_24h_win))
            .withColumn("baseline_avg_ret", F.avg("hourly_return_pct").over(prior_24h_win))
            .withColumn("baseline_std_ret", F.stddev("hourly_return_pct").over(prior_24h_win))
            .withColumn("baseline_avg_vol", F.avg("quote_volume_usd").over(prior_24h_win))
            .withColumn(
                "return_z_score",
                F.when(
                    (F.col("prior_obs") >= 12) & (F.col("baseline_std_ret") > 0),
                    F.round((F.col("hourly_return_pct") - F.col("baseline_avg_ret")) / F.col("baseline_std_ret"), 2),
                ),
            )
            .withColumn(
                "volume_spike_ratio",
                F.when(
                    (F.col("prior_obs") >= 12) & (F.col("baseline_avg_vol") > 0),
                    F.round(F.col("quote_volume_usd") / F.col("baseline_avg_vol"), 2),
                ),
            )
            .withColumn(
                "anomaly_type",
                F.when(F.col("return_z_score") >= 2.5, F.lit("PRICE_SURGE"))
                .when(F.col("return_z_score") <= -2.5, F.lit("PRICE_CRASH"))
                .when(F.col("volume_spike_ratio") >= 3.0, F.lit("VOLUME_SPIKE"))
                .otherwise(F.lit(None)),
            )
            .filter(F.col("anomaly_type").isNotNull())
            .select(
                "symbol",
                "trade_date",
                "open_ts",
                "anomaly_type",
                "close_price",
                "hourly_return_pct",
                "return_z_score",
                "quote_volume_usd",
                "volume_spike_ratio",
                "buy_pressure_pct",
                F.current_timestamp().alias("gold_processed_at"),
            )
            .orderBy(F.desc("open_ts"))
        )

        print(f"\n=== Gold 2: Market Anomalies ({anomalies_df.count()} spikes/crashes detected) ===")
        anomalies_df.show(12, truncate=False)
        anomalies_df.write.mode("overwrite").parquet(f"{gold_dir}/market_anomalies")

        # ---------------------------------------------------------------------
        # Gold Table 3: Risk-Reward & Max Drawdown Ranking
        # ---------------------------------------------------------------------
        running_peak_win = (
            Window.partitionBy("symbol")
            .orderBy("open_ts")
            .rowsBetween(Window.unboundedPreceding, 0)
        )

        with_drawdown_df = (
            silver_df
            .withColumn("running_peak_close", F.max("close_price").over(running_peak_win))
            .withColumn(
                "drawdown_pct",
                F.when(
                    F.col("running_peak_close") > 0,
                    (F.col("close_price") - F.col("running_peak_close")) / F.col("running_peak_close") * 100.0,
                ),
            )
        )

        risk_base_df = (
            with_drawdown_df
            .groupBy("symbol")
            .agg(
                F.count("*").alias("total_candles"),
                F.round(F.expr("min_by(close_price, open_ts)"), 4).alias("period_start_close"),
                F.round(F.expr("max_by(close_price, open_ts)"), 4).alias("period_end_close"),
                F.round(F.avg("hourly_return_pct"), 4).alias("avg_hourly_return_pct"),
                F.round(F.stddev("hourly_return_pct"), 4).alias("hourly_volatility_pct"),
                F.round(F.min("drawdown_pct"), 2).alias("max_drawdown_pct"),
                F.round(F.sum("quote_volume_usd") / 1e6, 2).alias("total_volume_million_usd"),
                F.round(F.avg("buy_pressure_pct"), 2).alias("avg_buy_pressure_pct"),
            )
            .withColumn(
                "total_return_pct",
                F.round((F.col("period_end_close") - F.col("period_start_close")) / F.col("period_start_close") * 100.0, 2),
            )
            .withColumn(
                "risk_adjusted_score",
                F.when(
                    F.col("hourly_volatility_pct") > 0,
                    F.round(F.col("total_return_pct") / F.col("hourly_volatility_pct"), 2),
                ).otherwise(F.lit(0.0)),
            )
        )

        rank_win = Window.orderBy(F.desc("risk_adjusted_score"))

        risk_reward_df = (
            risk_base_df
            .withColumn("performance_rank", F.row_number().over(rank_win))
            .withColumn("gold_processed_at", F.current_timestamp())
            .orderBy("performance_rank")
        )

        print("\n=== Gold 3: Risk-Reward & Drawdown Ranking (PySpark) ===")
        risk_reward_df.show(10, truncate=False)
        risk_reward_df.write.mode("overwrite").parquet(f"{gold_dir}/risk_reward_ranking")

        # ---------------------------------------------------------------------
        # Gold Table 4: Hourly Liquidity Profile (UTC Hours 0-23)
        # ---------------------------------------------------------------------
        hourly_liquidity_df = (
            silver_df
            .groupBy("symbol", "trade_hour_utc")
            .agg(
                F.round(F.avg("quote_volume_usd") / 1e6, 3).alias("avg_hourly_volume_million_usd"),
                F.round(F.avg("intraday_spread_pct"), 4).alias("avg_spread_pct"),
                F.round(F.avg("trade_count"), 0).alias("avg_trade_count"),
            )
            .withColumn("gold_processed_at", F.current_timestamp())
            .orderBy("symbol", "trade_hour_utc")
        )

        print("\n=== Gold 4: Hourly Liquidity Profile (PySpark sample) ===")
        hourly_liquidity_df.show(12, truncate=False)
        hourly_liquidity_df.write.mode("overwrite").parquet(f"{gold_dir}/hourly_liquidity_profile")

        # ---------------------------------------------------------------------
        # Gold Table 5: Past 10-Day Bullish / Bearish Trend & Momentum Signals
        # ---------------------------------------------------------------------
        rolling_3d_win = symbol_date_win.rowsBetween(-2, 0)
        latest_rank_win = Window.partitionBy("symbol").orderBy(F.desc("trade_date"))

        daily_signals_df = (
            daily_summary_df
            .withColumn("ma_3d", F.round(F.avg("daily_close").over(rolling_3d_win), 4))
            .withColumn("close_7d_ago", F.lag("daily_close", 6).over(symbol_date_win))
            .withColumn("close_10d_ago", F.lag("daily_close", 9).over(symbol_date_win))
            .withColumn("days_analyzed", F.count("*").over(Window.partitionBy("symbol")))
            .withColumn("recency_rank", F.row_number().over(latest_rank_win))
            .filter(F.col("recency_rank") == 1)
            .withColumn(
                "return_7d_pct",
                F.when(
                    F.col("close_7d_ago") > 0,
                    F.round((F.col("daily_close") - F.col("close_7d_ago")) / F.col("close_7d_ago") * 100.0, 2),
                ).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "return_10d_pct",
                F.when(
                    F.col("close_10d_ago") > 0,
                    F.round((F.col("daily_close") - F.col("close_10d_ago")) / F.col("close_10d_ago") * 100.0, 2),
                ).otherwise(F.col("return_7d_pct")),
            )
            .withColumn(
                "ma_crossover_pct",
                F.when(
                    F.col("rolling_7d_ma_close") > 0,
                    F.round((F.col("ma_3d") - F.col("rolling_7d_ma_close")) / F.col("rolling_7d_ma_close") * 100.0, 2),
                ).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "trend_signal",
                F.when((F.col("ma_3d") > F.col("rolling_7d_ma_close")) & (F.col("return_7d_pct") > 0), F.lit("BULLISH"))
                .when((F.col("ma_3d") < F.col("rolling_7d_ma_close")) & (F.col("return_7d_pct") < 0), F.lit("BEARISH"))
                .otherwise(F.lit("NEUTRAL")),
            )
            .withColumn(
                "momentum_score",
                F.round(
                    F.col("return_7d_pct") * 0.45
                    + F.col("return_10d_pct") * 0.35
                    + F.col("ma_crossover_pct") * 0.20,
                    2,
                ),
            )
        )

        promising_rank_win = Window.orderBy(F.desc("momentum_score"))

        trend_signals_df = (
            daily_signals_df
            .withColumn("promising_rank", F.row_number().over(promising_rank_win))
            .select(
                "promising_rank",
                "symbol",
                F.col("trade_date").alias("as_of_date"),
                "days_analyzed",
                F.col("daily_close").alias("latest_close"),
                "ma_3d",
                F.col("rolling_7d_ma_close").alias("ma_7d"),
                "ma_crossover_pct",
                "return_7d_pct",
                "return_10d_pct",
                "avg_buy_pressure_pct",
                "momentum_score",
                "trend_signal",
                F.current_timestamp().alias("gold_processed_at"),
            )
            .orderBy("promising_rank")
        )

        print("\n=== Gold 5: Past 10-Day Bullish / Bearish Trend & Promising Ranking (PySpark) ===")
        trend_signals_df.show(10, truncate=False)
        trend_signals_df.write.mode("overwrite").parquet(f"{gold_dir}/market_trend_signals")

        print(f"\nAll 5 FinTech Gold PySpark tables written successfully to {gold_dir}")
        return 0
    except Exception as exc:
        print(f"FinTech Gold PySpark job failed: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
