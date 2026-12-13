"""Airflow schedules for the data pipeline.

Airflow only decides WHEN to run things and shows the history in its UI.
The work itself is still `python -m pipeline.run_all <name>`, so a run started
by hand, by cron or by Airflow behaves the same: same run log, same quality
gate, same failure email.
"""
import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

LONDON = pendulum.timezone("Europe/London")
START = pendulum.datetime(2026, 12, 1, tz=LONDON)

# Set in docker-compose.yaml. The pipeline has its own virtualenv in the image,
# separate from Airflow's, so their package versions cannot clash.
PROJECT = os.environ.get("PIPELINE_DIR", "/opt/project")
PYTHON = os.environ.get("PIPELINE_PYTHON", "python3")

DEFAULT_ARGS = {
    "owner": "shubh",
    "retries": 1,                         # one retry covers a flaky download
    "retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),
}


def command(module_and_args):
    return f'cd "{PROJECT}" && "{PYTHON}" -m {module_and_args}'


def pipeline_dag(dag_id, schedule, pipeline, description, tags):
    """One DAG: run a named pipeline, then print the health report."""
    with DAG(
        dag_id=dag_id,
        description=description,
        schedule=schedule,
        start_date=START,
        catchup=False,          # never replay missed days: runs are idempotent anyway
        max_active_runs=1,      # never two runs of the same pipeline at once
        default_args=DEFAULT_ARGS,
        tags=tags,
        doc_md=description,
    ) as dag:
        run = BashOperator(task_id=f"run_{pipeline}", bash_command=command(f"pipeline.run_all {pipeline}"))
        health = BashOperator(
            task_id="health_report",
            bash_command=command("pipeline.health"),
            trigger_rule="all_done",   # print the report even when the run failed
            retries=0,
        )
        run >> health
    return dag


# NHS England publishes monthly. Checking weekly means a new month is picked up
# within days, and the run also re-checks freshness and completeness each week.
nhs_ae_weekly = pipeline_dag(
    "nhs_ae_weekly", "0 6 * * 1", "nhs_ae",
    "Every Monday 06:00 London: fetch any new NHS A&E month, load, quality gate, gold table, outlook.",
    ["nhs", "weekly"],
)

# Frankfurter publishes ECB rates on working days in the afternoon.
fx_daily = pipeline_dag(
    "fx_daily", "30 17 * * 1-5", "fx",
    "Weekdays 17:30 London: fetch new exchange rates, then run the quality gate.",
    ["fx", "daily"],
)

# Olist is a fixed historical dataset, so there is nothing to schedule.
olist_manual = pipeline_dag(
    "olist_manual", None, "olist",
    "Manual trigger only: full Olist rebuild (load, FX, quality gate, gold table, Parquet).",
    ["olist", "manual"],
)