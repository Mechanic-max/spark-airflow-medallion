"""
Shared SMTP Email Alert Helpers for Airflow 3 DAGs
--------------------------------------------------
Reads Gmail/SMTP configuration from .env (kept out of Git) and sends STARTTLS
HTML notifications for DAG STARTED, FINISHED, and task FAILURE events.
"""

import logging
import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

logger = logging.getLogger(__name__)


def _smtp_config() -> dict:
    alert_email = os.environ.get("ALERT_EMAIL", "").strip()
    smtp_host = os.environ.get("AIRFLOW__SMTP__SMTP_HOST", "smtp.gmail.com").strip()
    smtp_port = int(os.environ.get("AIRFLOW__SMTP__SMTP_PORT", "587"))
    smtp_user = os.environ.get("AIRFLOW__SMTP__SMTP_USER", "").strip()
    smtp_password = os.environ.get("AIRFLOW__SMTP__SMTP_PASSWORD", "").strip()
    smtp_from = os.environ.get("AIRFLOW__SMTP__SMTP_MAIL_FROM", smtp_user).strip()
    ready = bool(
        alert_email and smtp_user and smtp_password and not smtp_password.startswith("PASTE_")
    )
    return {
        "alert_email": alert_email,
        "host": smtp_host,
        "port": smtp_port,
        "user": smtp_user,
        "password": smtp_password,
        "from_addr": smtp_from,
        "ready": ready,
    }


def send_html_email(subject: str, html_body: str) -> None:
    """Send an HTML email via STARTTLS SMTP if credentials are configured in .env."""
    cfg = _smtp_config()
    if not cfg["ready"]:
        logger.info(
            "SMTP App Password not configured in .env — skipping live email. "
            "Would send to %s | Subject: %s",
            cfg["alert_email"] or "(unset)",
            subject,
        )
        return

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = cfg["from_addr"]
    msg["To"] = cfg["alert_email"]
    msg.attach(MIMEText(html_body, "html"))

    with smtplib.SMTP(cfg["host"], cfg["port"], timeout=30) as server:
        server.ehlo()
        server.starttls()
        server.ehlo()
        server.login(cfg["user"], cfg["password"])
        server.sendmail(cfg["from_addr"], [cfg["alert_email"]], msg.as_string())

    logger.info("Email sent successfully to %s | Subject: %s", cfg["alert_email"], subject)


def send_lifecycle_email(stage: str, **context) -> None:
    """Send a 'STARTED' or 'FINISHED' email summarizing the DAG run parameters."""
    dag_id = context["dag"].dag_id
    run_id = context["run_id"]
    params = context.get("params", {})

    param_items = "".join(f"<li><b>{k}:</b> {v}</li>" for k, v in params.items())
    subject = f"[Airflow] {dag_id} — {stage}"
    html_body = f"""
    <h3>Airflow Pipeline {stage}</h3>
    <ul>
      <li><b>DAG:</b> {dag_id}</li>
      <li><b>Run ID:</b> {run_id}</li>
      {param_items}
    </ul>
    """
    send_html_email(subject, html_body)


def send_failure_email(context) -> None:
    """Airflow 3 on_failure_callback: email alert with the failed task details."""
    ti = context.get("task_instance")
    dag_id = context["dag"].dag_id
    task_id = ti.task_id if ti else "unknown"
    run_id = context.get("run_id", "unknown")
    exc = context.get("exception", "See Airflow task logs for details")

    subject = f"[Airflow] FAILED: {dag_id}.{task_id}"
    html_body = f"""
    <h3>Airflow Task Failed</h3>
    <ul>
      <li><b>DAG:</b> {dag_id}</li>
      <li><b>Task:</b> {task_id}</li>
      <li><b>Run ID:</b> {run_id}</li>
      <li><b>Error:</b> <pre>{exc}</pre></li>
    </ul>
    """
    send_html_email(subject, html_body)
