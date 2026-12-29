"""
FinTech Market Medallion Architecture DAG (PySpark + Airflow 3)
---------------------------------------------------------------
PySpark twin of fintech_medallion_scala. Runs your hand-written PySpark jobs
(bronze.py -> silver.py -> gold.py) via spark-submit into separate Medallion
paths (data/bronze|silver|gold/fintech_pyspark) and generates Gold PNG charts.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param

from common.email_alerts import send_failure_email, send_lifecycle_email

DEFAULT_ARGS = {
    "owner": "nabeel",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": send_failure_email,
}

SPARK_SUBMIT_CMD = (
    "PYSPARK_PYTHON=python3 "
    "/opt/spark/bin/spark-submit "
    "--master local[*] "
    "--conf spark.ui.enabled=false "
    "/opt/airflow/spark_jobs/fintech/{script}"
)

with DAG(
    dag_id="fintech_medallion_pyspark",
    description="FinTech Market OHLCV & Z-Score Anomaly Detection: Binance API -> PySpark Medallion -> Charts",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger (change to "@daily" for scheduled production runs)
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "spark", "pyspark", "fintech"],
    params={
        "symbols": Param("BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT", type="string", description="Comma-separated Binance pairs"),
        "interval": Param(
            "1h",
            type="string",
            enum=["15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"],
            description="Valid Binance kline interval (3h is not supported by Binance)",
        ),
        "limit": Param(336, type="integer", minimum=24, maximum=1000, description="Candles per symbol (max 1000)"),
    },
) as dag:

    notify_dag_started = PythonOperator(
        task_id="notify_dag_started",
        python_callable=send_lifecycle_email,
        op_kwargs={"stage": "STARTED"},
    )

    fetch_market_data = BashOperator(
        task_id="fetch_market_data",
        bash_command=(
            "python /opt/airflow/scrapers/fintech/fetch_market_data.py "
            '--symbols "{{ params.symbols }}" '
            '--interval "{{ params.interval }}" '
            '--limit "{{ params.limit }}" '
            "--output-dir /opt/airflow/data/raw/fintech"
        ),
    )

    bronze_fintech_py = BashOperator(
        task_id="bronze_fintech_py",
        bash_command=SPARK_SUBMIT_CMD.format(script="bronze.py"),
    )

    silver_fintech_py = BashOperator(
        task_id="silver_fintech_py",
        bash_command=SPARK_SUBMIT_CMD.format(script="silver.py"),
    )

    gold_fintech_py = BashOperator(
        task_id="gold_fintech_py",
        bash_command=SPARK_SUBMIT_CMD.format(script="gold.py"),
    )

    generate_fintech_charts_py = BashOperator(
        task_id="generate_fintech_charts_py",
        bash_command=(
            "python /opt/airflow/spark_jobs/fintech/visualize_gold.py "
            "--gold-dir /opt/airflow/data/gold/fintech_pyspark "
            "--charts-dir /opt/airflow/data/gold/fintech_charts_pyspark"
        ),
    )

    notify_dag_finished = PythonOperator(
        task_id="notify_dag_finished",
        python_callable=send_lifecycle_email,
        op_kwargs={"stage": "FINISHED"},
    )

    (
        notify_dag_started
        >> fetch_market_data
        >> bronze_fintech_py
        >> silver_fintech_py
        >> gold_fintech_py
        >> generate_fintech_charts_py
        >> notify_dag_finished
    )
