"""
FinTech Market Medallion Architecture DAG (Scala Spark + Airflow 3)
-------------------------------------------------------------------
Orchestrates live Binance OHLCV ingestion -> Scala Spark Bronze/Silver/Gold
-> Financial PNG Charts with Start / Finish / Failure email notifications.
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

SPARK_SHELL_CMD = (
    "/opt/spark/bin/spark-shell "
    "--master local[*] "
    "--conf spark.ui.enabled=false "
    "-i /opt/airflow/spark_jobs/fintech/{script} < /dev/null"
)

with DAG(
    dag_id="fintech_medallion_scala",
    description="FinTech Market OHLCV & Z-Score Anomaly Detection: Binance API -> Scala Spark Medallion -> Charts",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger (change to "@daily" for scheduled production runs)
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "spark", "scala", "fintech"],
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

    bronze_fintech = BashOperator(
        task_id="bronze_fintech",
        bash_command=SPARK_SHELL_CMD.format(script="bronze.scala"),
    )

    silver_fintech = BashOperator(
        task_id="silver_fintech",
        bash_command=SPARK_SHELL_CMD.format(script="silver.scala"),
    )

    gold_fintech = BashOperator(
        task_id="gold_fintech",
        bash_command=SPARK_SHELL_CMD.format(script="gold.scala"),
    )

    generate_fintech_charts = BashOperator(
        task_id="generate_fintech_charts",
        bash_command=(
            "python /opt/airflow/spark_jobs/fintech/visualize_gold.py "
            "--gold-dir /opt/airflow/data/gold/fintech "
            "--charts-dir /opt/airflow/data/gold/fintech_charts"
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
        >> bronze_fintech
        >> silver_fintech
        >> gold_fintech
        >> generate_fintech_charts
        >> notify_dag_finished
    )
