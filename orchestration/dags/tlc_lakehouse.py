"""Monthly NYC TLC lakehouse load.

TLC publishes each month's file roughly two months later, so the run for logical month M
processes M-2 (override with the `partition` param for backfills).

    wait_for_source -> ingest_partition -> dbt_build -> reconcile_marts -> sla_check
                       (Bronze, Silver,      (partition-   (Silver vs fact,
                        quarantine,           replace       exact)
                        source reconciliation)incremental)

* Retries: exponential backoff (Airflow adds jitter) capped by max_retry_delay.
* Idempotent: every task is safe to retry or re-run; partitions are replaced, not appended.
* One run at a time: DuckDB is single-writer, and months must land in order.
* Alerting: task failure callback -> structured alert (log + meta.alerts + webhook);
  the CLI's exit code 3 marks a critical data check, which fails the task.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.sensors.python import PythonSensor
    from airflow.sdk import Param, dag
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag
    from airflow.models.param import Param
    from airflow.operators.bash import BashOperator
    from airflow.sensors.python import PythonSensor

REPO = os.environ.get("TLC_REPO_DIR", "/opt/airflow/repo")
PARTITION = "{{ params.partition or macros.ds_format(macros.ds_add(ds, -60), '%Y-%m-%d', '%Y-%m') }}"


def _source_published(partition: str) -> bool:
    """HEAD request against the TLC bucket: True once the month's file exists."""
    import urllib.error
    import urllib.request

    from tlc_lakehouse.config import Settings
    from tlc_lakehouse.sources import URLS

    url = URLS[Settings.from_env().source]["trips"].format(ym=partition)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=30) as r:
            return r.status == 200
    except urllib.error.URLError:
        return False


def _on_failure(context) -> None:
    from tlc_lakehouse.alerts import Alert, Severity, emit
    from tlc_lakehouse.config import Settings

    ti = context["task_instance"]
    emit(
        Alert(
            f"airflow.{ti.task_id}",
            Severity.CRITICAL,
            f"task failed after {ti.try_number} tries",
            context["params"].get("partition"),
            context["run_id"],
        ),
        webhook_url=Settings.from_env().alert_webhook_url,
    )


default_args = {
    "owner": "mobility-data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=1),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="tlc_lakehouse",
    schedule="0 4 2 * *",  # 04:00 UTC on the 2nd of each month
    start_date=pendulum.datetime(2021, 3, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={"partition": Param(None, type=["null", "string"], pattern=r"^\d{4}-\d{2}$")},
    tags=["tlc", "lakehouse", "dbt"],
    doc_md=__doc__,
)
def tlc_lakehouse():
    wait = PythonSensor(
        task_id="wait_for_source",
        python_callable=_source_published,
        op_kwargs={"partition": PARTITION},
        mode="reschedule",  # frees the worker slot between pokes
        poke_interval=60 * 60,
        timeout=60 * 60 * 24 * 7,
        exponential_backoff=True,
    )
    ingest = BashOperator(
        task_id="ingest_partition",
        bash_command=f"cd {REPO} && tlc ingest {PARTITION}",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {REPO}/dbt && dbt build --profiles-dir . --vars '{{partitions: [\"{PARTITION}\"]}}'"
        ),
    )
    reconcile = BashOperator(
        task_id="reconcile_marts",
        bash_command=f"cd {REPO} && tlc reconcile-marts {PARTITION}",
    )
    sla = BashOperator(
        task_id="sla_check",
        bash_command=f"cd {REPO} && tlc sla-check",
        retries=0,  # an SLA breach is a signal, not a transient error
    )
    wait >> ingest >> dbt_build >> reconcile >> sla


tlc_lakehouse()
