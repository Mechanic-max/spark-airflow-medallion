# Spark + Airflow Medallion Architecture Portfolio

End-to-end **Extract (Python Scrapers / APIs) → Bronze → Silver → Gold (Apache Spark in Scala & PySpark) → Automated Analytics Charts & Email Alerts** orchestrated with **Apache Airflow 3** on Docker.

## Architecture
```text
Airflow 3 (Docker)
  ├─ Start Email Alert (SMTP)
  ├─ Extract: Python Scraper / API -> data/raw/ (JSONL)
  ├─ Bronze:  Apache Spark (Scala & PySpark) -> data/bronze/ (Parquet + ingestion metadata)
  ├─ Silver:  Apache Spark (Scala & PySpark) -> data/silver/ (Cleaned, typed, deduplicated, Hive-partitioned Parquet)
  ├─ Gold:    Apache Spark (Scala & PySpark) -> data/gold/   (KPIs, rolling Windows, anomaly detection, rankings)
  ├─ Charts:  Matplotlib PNG reports         -> data/gold/*_charts*/
  └─ Finish / Failure Email Alert (SMTP)
```

## Pipelines

### 1. Historic Hourly Weather (`weather`) ✅ *Scala Spark + PySpark*
- **DAGs:** `weather_medallion_scala`, `weather_medallion_pyspark`, and `weather_medallion_cleanup`
- **Source:** Multi-city historic hourly observations scraped from `timeanddate.com` (`denmark/aalborg`, `uk/london`, `usa/new-york`, `pakistan/lahore`)
- **Silver Transformations:** Regex parsing of HTML timestamps, `"°C"`, `"No wind"` → `0.0 km/h`, wind degrees, `%`, `mbar`, `km`; deduplication on `(city_slug, obs_timestamp)`; Hive partitioning by `(country, obs_date)`.
- **Gold Tables:** `daily_city_summary` (7-day rolling avg & `lag()` day-over-day delta), `weather_condition_summary` (`row_number()` ranking), `extreme_weather_alerts`, and `tourist_suitability_summary` (0–100 Tourist Comfort Score).

### 2. FinTech Market OHLCV & Anomaly Detection (`fintech`) ✅ *Scala Spark + PySpark*
- **DAGs:** `fintech_medallion_scala`, `fintech_medallion_pyspark`, and `fintech_medallion_cleanup`
- **Source:** Live hourly OHLCV candlesticks from Binance Public Market Data API (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `BNBUSDT`, `XRPUSDT`)
- **Silver Transformations:** Decimal price/volume casting, epoch ms → UTC `Timestamp`, feature engineering (`hourly_return_pct`, `intraday_spread_pct`, `buy_pressure_pct`), data-quality filtering, deduplication on `(symbol, open_ts)`, Hive partitioning by `(symbol, trade_date)`.
- **Gold Tables:** `daily_market_summary` (7-day rolling MA & volatility), `market_anomalies` (24-hour rolling **Z-score** `PRICE_SURGE` / `PRICE_CRASH` / `VOLUME_SPIKE` flags), `risk_reward_ranking` (total return, volatility & max drawdown), `hourly_liquidity_profile`, and `market_trend_signals` (past 10-day `BULLISH`/`BEARISH` MA crossover & promising-coin ranking).

### 3. Pipeline 3 — *Planned (feature branch)*

---

## Sample Gold Layer Visualizations

### FinTech Market Outlook & Anomaly Detection
![Bullish Bearish Outlook](docs/charts/fintech/5_bullish_bearish_outlook.png)

| Normalized Price Performance | Risk-Reward Ranking |
| :---: | :---: |
| ![Normalized Price Performance](docs/charts/fintech/1_normalized_price_performance.png) | ![Risk Reward Ranking](docs/charts/fintech/2_risk_vs_return_ranking.png) |

| Z-Score Market Anomalies | Hourly UTC Liquidity Profile |
| :---: | :---: |
| ![Market Anomalies](docs/charts/fintech/3_market_anomaly_spikes.png) | ![Hourly Liquidity Profile](docs/charts/fintech/4_hourly_liquidity_profile.png) |

### Historic Weather & Tourist Suitability
| Cloudy vs Clear Skies | Visibility Difficulty |
| :---: | :---: |
| ![Cloudy vs Clear](docs/charts/weather/1_cloudy_vs_clear_by_city.png) | ![Visibility Difficulty](docs/charts/weather/2_visibility_difficulty_by_city.png) |

| Tourist Comfort Ranking | Daily Temperature Trends |
| :---: | :---: |
| ![Tourist Comfort Ranking](docs/charts/weather/3_tourist_comfort_ranking.png) | ![Daily Temperature Trends](docs/charts/weather/4_daily_temp_trends.png) |

---

## Quick Start (Docker)
```bash
cp .env.example .env
# Optional: fill in ALERT_EMAIL & Gmail App Password in .env for email notifications
docker compose build
docker compose up -d
# Open Airflow UI at http://localhost:8080 (airflow / airflow)
```
