# Spark + Airflow Medallion Architecture Portfolio

End-to-end **Extract (Python Scrapers) → Bronze → Silver → Gold (Apache Spark in Scala & PySpark) → Automated Analytics Charts & Email Alerts** orchestrated with **Apache Airflow 3** on Docker.

## Architecture
```text
Airflow 3 (Docker)
  ├─ Start Email Alert (SMTP)
  ├─ Extract: Python Scraper -> data/raw/ (JSONL)
  ├─ Bronze:  Apache Spark (Scala & PySpark) -> data/bronze/ (Parquet + ingestion metadata)
  ├─ Silver:  Apache Spark (Scala & PySpark) -> data/silver/ (Cleaned, typed, deduplicated, Hive-partitioned Parquet)
  ├─ Gold:    Apache Spark (Scala & PySpark) -> data/gold/   (KPIs, 7-day rolling Windows, rankings & alerts)
  ├─ Charts:  Matplotlib PNG reports         -> data/gold/weather_charts*/
  └─ Finish / Failure Email Alert (SMTP)
```

## Pipelines
1. **Historic Hourly Weather (`weather`)** ✅ *Built in both **Scala Spark** and **PySpark***
   - **DAGs:** `weather_medallion_scala`, `weather_medallion_pyspark`, and `weather_medallion_cleanup`
   - **Source:** Multi-city historic hourly observations scraped from `timeanddate.com` (`denmark/aalborg`, `uk/london`, `usa/new-york`, `pakistan/lahore`)
   - **Silver Transformations:** Regex parsing of HTML timestamps, `"°C"`, `"No wind"` → `0.0 km/h`, wind degrees, `%`, `mbar`, `km`; deduplication on `(city_slug, obs_timestamp)`; Hive partitioning by `(country, obs_date)`.
   - **Gold Tables:** `daily_city_summary` (with 7-day rolling average & `lag()` day-over-day delta), `weather_condition_summary` (`row_number()` ranking), `extreme_weather_alerts`, and `tourist_suitability_summary` (0–100 Tourist Comfort Score).
2. **CMA Licensed Financial Entities (`cma_fintech`)** — *Up next (feature branch)*
3. **Business Directory Analytics (`business_directory`)** — *Planned (feature branch)*

## Sample Gold Layer Visualizations (Weather Pipeline)

| Cloudy vs Clear Skies | Visibility Difficulty |
| :---: | :---: |
| ![Cloudy vs Clear](docs/charts/weather/1_cloudy_vs_clear_by_city.png) | ![Visibility Difficulty](docs/charts/weather/2_visibility_difficulty_by_city.png) |

| Tourist Comfort Ranking | Daily Temperature Trends |
| :---: | :---: |
| ![Tourist Comfort Ranking](docs/charts/weather/3_tourist_comfort_ranking.png) | ![Daily Temperature Trends](docs/charts/weather/4_daily_temp_trends.png) |

## Quick Start (Docker)
```bash
cp .env.example .env
# Optional: fill in ALERT_EMAIL & Gmail App Password in .env for email notifications
docker compose build
docker compose up -d
# Open Airflow UI at http://localhost:8080 (airflow / airflow)
```
