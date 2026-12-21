"""The Airflow DAG imports cleanly and wires the stages in order. Skipped if Airflow is not installed."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.docker")


def test_dag_structure():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(Path(__file__).resolve().parent.parent / "airflow" / "dags"))
    assert bag.import_errors == {}
    dag = bag.dags["financial_transactions_pipeline"]
    order = ["ingest", "validate", "bronze", "silver", "gold", "load"]
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}
    assert dag.get_task("validate").retries == 0
