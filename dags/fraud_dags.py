import json
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, task

PROJECT = Path(__file__).resolve().parent.parent
RUN = f"cd {PROJECT} && {PROJECT}/.venv/bin/python"

# DAG 1: planned retraining, every week, whatever happens
with DAG(
    dag_id="scheduled_retraining",
    schedule="@weekly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["fraud"],
):
    BashOperator(task_id="retrain", bash_command=f"{RUN} retrain.py")

# DAG 2: drift monitoring, every hour -> retrain only if Evidently raises the alert
with DAG(
    dag_id="drift_monitoring",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["fraud"],
):
    check_drift = BashOperator(task_id="check_drift", bash_command=f"{RUN} drift_check.py")

    @task.branch
    def decide():
        status = json.loads((PROJECT / "reports" / "drift_status.json").read_text())
        return "retrain" if status["drift"] else "no_drift"

    retrain = BashOperator(task_id="retrain", bash_command=f"{RUN} retrain.py")
    no_drift = EmptyOperator(task_id="no_drift")

    check_drift >> decide() >> [retrain, no_drift]