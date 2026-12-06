"""DAG integrity: imports cleanly, wired in order, retries with backoff (skipped without Airflow)."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")
REPO = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def dag():
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:
        from airflow.models import DagBag
    try:
        bag = DagBag(dag_folder=str(REPO / "orchestration" / "dags"), include_examples=False)
    except TypeError:
        bag = DagBag(dag_folder=str(REPO / "orchestration" / "dags"))
    assert bag.import_errors == {}
    return bag.dags["tlc_lakehouse"]


def test_task_order(dag):
    order = ["wait_for_source", "ingest_partition", "dbt_build", "reconcile_marts", "sla_check"]
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_retry_policy_and_single_active_run(dag):
    assert dag.max_active_runs == 1 and dag.catchup is False
    ingest = dag.get_task("ingest_partition")
    assert ingest.retries == 3 and ingest.retry_exponential_backoff
    assert dag.get_task("sla_check").retries == 0
    assert dag.get_task("wait_for_source").mode == "reschedule"
