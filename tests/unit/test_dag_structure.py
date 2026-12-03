"""Unit tests: DAG definition + SQL templates. No database needed."""
from datetime import datetime, timedelta

import pytest
from airflow.models import DagBag
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator

from tests.conftest import DAGS_DIR, render_sql

DAG_ID = "lab_gtpc_gtpu_stitching"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags[DAG_ID]


def test_dag_imports_cleanly(dagbag):
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dags


def test_functional_requirements(dag):
    assert dag.catchup is False
    assert dag.schedule_interval == "@hourly"


def test_task_chain(dag):
    order = ["validate_inputs", "ensure_partition", "stitch_hour", "validate_output"]
    for upstream, downstream in zip(order, order[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids
    assert {t.task_id for t in dag.tasks} == set(order)


def test_retry_policy(dag):
    for task in dag.tasks:
        assert task.retries >= 1
        assert task.retry_delay <= timedelta(minutes=5)


def test_computation_isolation_only_sql_operators(dag):
    """No PythonOperator / in-worker processing: every task must push work to the database engine."""
    for task in dag.tasks:
        assert isinstance(task, (SQLExecuteQueryOperator, SQLCheckOperator)), task.task_id


def test_stitch_renders_only_its_own_hour():
    sql = render_sql("stitch_hour", datetime(2026, 1, 1, 1))
    assert "lab.gtpc_netflow_stitched_2026010101" in sql
    assert "TIMESTAMP '2026-01-01 01:00:00'" in sql and "TIMESTAMP '2026-01-01 02:00:00'" in sql
    assert "2026010100" not in sql and "2026010102" not in sql


def test_stitch_truncates_before_insert_for_idempotency():
    sql = render_sql("stitch_hour", datetime(2026, 1, 1, 1))
    assert sql.index("TRUNCATE TABLE lab.gtpc_netflow_stitched_2026010101") < sql.index("INSERT INTO")


def test_no_select_star_on_output_columns():
    assert "SELECT *\n    FROM lab.gtpc_netflow_stitched" not in render_sql("stitch_hour", datetime(2026, 1, 1))
