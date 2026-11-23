"""SLA miss and task failure alerting callbacks (Slack webhook + SMTP email)."""
import json
import logging
import os
import requests

logger = logging.getLogger(__name__)


def build_alert_payload(alert_type: str, dag_id: str, details: str) -> dict:
    return {
        "text": f"[{alert_type}] DAG `{dag_id}`: {details}",
        "severity": "HIGH" if alert_type == "TASK_FAILURE" else "WARNING",
        "dag_id": dag_id,
    }


def _post_slack(payload: dict) -> bool:
    webhook = os.getenv("SLACK_WEBHOOK_URL", "").strip()
    if not webhook:
        logger.warning("SLACK_WEBHOOK_URL not configured; logged alert locally: %s", json.dumps(payload))
        return False
    resp = requests.post(webhook, json=payload, timeout=10)
    resp.raise_for_status()
    return True


def send_sla_miss_alert(dag, task_list, blocking_task_list, slas, blocking_tis):
    payload = build_alert_payload(
        "SLA_MISS",
        dag.dag_id,
        f"Tasks missed 30m SLA: {task_list}; blocking: {blocking_task_list}",
    )
    _post_slack(payload)


def send_task_failure_alert(context):
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown_dag")
    task_id = getattr(ti, "task_id", "unknown_task")
    payload = build_alert_payload("TASK_FAILURE", dag_id, f"Task `{task_id}` failed.")
    _post_slack(payload)
