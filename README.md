# Spark + Airflow Medallion Architecture Portfolio

End-to-end Bronze → Silver → Gold data pipelines built with **Apache Spark (Scala)** and orchestrated with **Apache Airflow 3** on Docker.

## Pipelines
1. **E-Commerce Orders & Revenue** — Multi-table joins, deduplication, daily KPIs.
2. **FinTech Transactions & Fraud Flags** — Quarantine bad records, PII masking, window functions.
3. **NYC Taxi Trip Analytics** — Outlier filtering, date partitioning, hourly borough rollups