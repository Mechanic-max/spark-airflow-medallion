"""
Weather Medallion Cleanup DAG (Airflow 3)
-----------------------------------------
Manual maintenance DAG to cleanly wipe Raw JSONL files (and optionally Bronze,
Silver, Gold, and Chart outputs) before running a fresh date/city batch so
previous runs never mix with new runs.
"""

import logging
import shutil
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

logger = logging.getLogger(__name__)

ZONE_PATHS = {
    "clean_raw": [Path("/opt/airflow/data/raw/weather")],
    "clean_bronze": [
        Path("/opt/airflow/data/bronze/weather"),
        Path("/opt/airflow/data/bronze/weather_pyspark"),
    ],
    "clean_silver": [
        Path("/opt/airflow/data/silver/weather"),
        Path("/opt/airflow/data/silver/weather_pyspark"),
    ],
    "clean_gold": [
        Path("/opt/airflow/data/gold/weather"),
        Path("/opt/airflow/data/gold/weather_pyspark"),
    ],
    "clean_charts": [
        Path("/opt/airflow/data/gold/weather_charts"),
        Path("/opt/airflow/data/gold/weather_charts_pyspark"),
    ],
}


def clean_zone(param_key: str, **context) -> None:
    """Delete files/subfolders inside a zone when its boolean param is True."""
    should_clean = bool(context["params"].get(param_key, False))
    if not should_clean:
        logger.info("Skipping %s (set to False in Trigger config).", param_key)
        return

    removed_items = 0
    for target_dir in ZONE_PATHS[param_key]:
        if not target_dir.exists():
            logger.info("Directory does not exist yet: %s", target_dir)
            continue

        for child in target_dir.iterdir():
            # Preserve .gitkeep placeholder files
            if child.name == ".gitkeep":
                continue
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()
            removed_items += 1

        logger.info("Cleaned %s", target_dir)

    logger.info("Finished %s — removed %d file(s)/folder(s).", param_key, removed_items)


with DAG(
    dag_id="weather_medallion_cleanup",
    description="Manual cleanup DAG to wipe Raw JSONL and optional Bronze/Silver/Gold/Charts before fresh runs",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger only so data is never wiped automatically
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "cleanup", "maintenance", "weather"],
    # Toggle what to clean right inside the Airflow UI -> "Trigger DAG w/ config"
    params={
        "clean_raw": True,
        "clean_bronze": False,
        "clean_silver": False,
        "clean_gold": False,
        "clean_charts": False,
    },
) as dag:

    clean_raw_task = PythonOperator(
        task_id="clean_raw_jsonl",
        python_callable=clean_zone,
        op_kwargs={"param_key": "clean_raw"},
    )

    clean_bronze_task = PythonOperator(
        task_id="clean_bronze_layer",
        python_callable=clean_zone,
        op_kwargs={"param_key": "clean_bronze"},
    )

    clean_silver_task = PythonOperator(
        task_id="clean_silver_layer",
        python_callable=clean_zone,
        op_kwargs={"param_key": "clean_silver"},
    )

    clean_gold_task = PythonOperator(
        task_id="clean_gold_layer",
        python_callable=clean_zone,
        op_kwargs={"param_key": "clean_gold"},
    )

    clean_charts_task = PythonOperator(
        task_id="clean_gold_charts",
        python_callable=clean_zone,
        op_kwargs={"param_key": "clean_charts"},
    )

    clean_raw_task >> clean_bronze_task >> clean_silver_task >> clean_gold_task >> clean_charts_task
