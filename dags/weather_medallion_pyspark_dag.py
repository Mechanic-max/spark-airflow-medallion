"""
Weather Medallion Architecture DAG (PySpark + Airflow 3)
--------------------------------------------------------
PySpark twin of weather_medallion_scala. Uses `spark-submit` to run Python
Spark jobs (bronze.py -> silver.py -> gold.py) into separate Medallion paths
(data/bronze|silver|gold/weather_pyspark) with start/finish/failure email alerts.
"""

import logging
import os
import smtplib
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

logger = logging.getLogger(__name__)

# Read SMTP & alert email config from .env (kept out of Git)
ALERT_EMAIL = os.environ.get("ALERT_EMAIL", "").strip()
SMTP_HOST = os.environ.get("AIRFLOW__SMTP__SMTP_HOST", "smtp.gmail.com").strip()
SMTP_PORT = int(os.environ.get("AIRFLOW__SMTP__SMTP_PORT", "587"))
SMTP_USER = os.environ.get("AIRFLOW__SMTP__SMTP_USER", "").strip()
SMTP_PASSWORD = os.environ.get("AIRFLOW__SMTP__SMTP_PASSWORD", "").strip()
SMTP_FROM = os.environ.get("AIRFLOW__SMTP__SMTP_MAIL_FROM", SMTP_USER).strip()
SMTP_READY = bool(
    ALERT_EMAIL and SMTP_USER and SMTP_PASSWORD and not SMTP_PASSWORD.startswith("PASTE_")
)


def _send_html_email(subject: str, html_body: str) -> None:
    """Send an HTML email via STARTTLS SMTP using credentials from .env."""
    if not SMTP_READY:
        logger.info(
            "SMTP App Password not configured in .env yet — skipping live email. "
            "Would send to %s | Subject: %s",
            ALERT_EMAIL or "(unset)",
            subject,
        )
        return

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = SMTP_FROM
    msg["To"] = ALERT_EMAIL
    msg.attach(MIMEText(html_body, "html"))

    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as server:
        server.ehlo()
        server.starttls()
        server.ehlo()
        server.login(SMTP_USER, SMTP_PASSWORD)
        server.sendmail(SMTP_FROM, [ALERT_EMAIL], msg.as_string())

    logger.info("Email sent successfully to %s | Subject: %s", ALERT_EMAIL, subject)


def send_lifecycle_email(stage: str, **context) -> None:
    """Send a 'STARTED' or 'FINISHED' email."""
    dag_id = context["dag"].dag_id
    run_id = context["run_id"]
    params = context["params"]

    subject = f"[Airflow] {dag_id} — {stage}"
    html_body = f"""
    <h3>Airflow Pipeline {stage} (PySpark)</h3>
    <ul>
      <li><b>DAG:</b> {dag_id}</li>
      <li><b>Run ID:</b> {run_id}</li>
      <li><b>Cities:</b> {params.get("cities")}</li>
      <li><b>Start Date:</b> {params.get("start_date")} ({params.get("days")} days)</li>
    </ul>
    """
    _send_html_email(subject, html_body)


def send_failure_email(context) -> None:
    """Airflow 3 on_failure_callback: email alert with the failed task details."""
    ti = context.get("task_instance")
    dag_id = context["dag"].dag_id
    task_id = ti.task_id if ti else "unknown"
    run_id = context.get("run_id", "unknown")
    exc = context.get("exception", "See Airflow task logs for details")

    subject = f"[Airflow] FAILED: {dag_id}.{task_id}"
    html_body = f"""
    <h3>Airflow Task Failed (PySpark)</h3>
    <ul>
      <li><b>DAG:</b> {dag_id}</li>
      <li><b>Task:</b> {task_id}</li>
      <li><b>Run ID:</b> {run_id}</li>
      <li><b>Error:</b> <pre>{exc}</pre></li>
    </ul>
    """
    _send_html_email(subject, html_body)


DEFAULT_ARGS = {
    "owner": "nabeel",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": send_failure_email,
}

# `spark-submit` runs PySpark .py jobs cleanly in local mode without needing a REPL
SPARK_SUBMIT_CMD = (
    "PYSPARK_PYTHON=python3 "
    "/opt/spark/bin/spark-submit "
    "--master local[*] "
    "--conf spark.ui.enabled=false "
    "/opt/airflow/spark_jobs/weather/{script}"
)

with DAG(
    dag_id="weather_medallion_pyspark",
    description="End-to-end Weather Medallion pipeline: Python scraper -> PySpark Bronze/Silver/Gold",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger (change to "@daily" for scheduled production runs)
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "spark", "pyspark", "weather"],
    params={
        "cities": "denmark/aalborg,uk/london,usa/new-york,pakistan/lahore",
        "start_date": "2025-01-01",
        "days": 14,
    },
) as dag:

    notify_dag_started = PythonOperator(
        task_id="notify_dag_started",
        python_callable=send_lifecycle_email,
        op_kwargs={"stage": "STARTED"},
    )

    scrape_weather = BashOperator(
        task_id="scrape_weather",
        bash_command=(
            "python /opt/airflow/scrapers/weather/scrape_weather.py "
            '--cities "{{ params.cities }}" '
            '--start-date "{{ params.start_date }}" '
            '--days "{{ params.days }}" '
            "--output-dir /opt/airflow/data/raw/weather"
        ),
    )

    bronze_weather_py = BashOperator(
        task_id="bronze_weather_py",
        bash_command=SPARK_SUBMIT_CMD.format(script="bronze.py"),
    )

    silver_weather_py = BashOperator(
        task_id="silver_weather_py",
        bash_command=SPARK_SUBMIT_CMD.format(script="silver.py"),
    )

    gold_weather_py = BashOperator(
        task_id="gold_weather_py",
        bash_command=SPARK_SUBMIT_CMD.format(script="gold.py"),
    )

    generate_weather_charts_py = BashOperator(
        task_id="generate_weather_charts_py",
        bash_command=(
            "python /opt/airflow/spark_jobs/weather/visualize_gold.py "
            "--gold-dir /opt/airflow/data/gold/weather_pyspark "
            "--charts-dir /opt/airflow/data/gold/weather_charts_pyspark"
        ),
    )

    notify_dag_finished = PythonOperator(
        task_id="notify_dag_finished",
        python_callable=send_lifecycle_email,
        op_kwargs={"stage": "FINISHED"},
    )

    (
        notify_dag_started
        >> scrape_weather
        >> bronze_weather_py
        >> silver_weather_py
        >> gold_weather_py
        >> generate_weather_charts_py
        >> notify_dag_finished
    )
