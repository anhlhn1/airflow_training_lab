"""
Lab DAG: lab_gtpc_gtpu_stitching

Purpose:
    Hourly stitching of GTP-U netflow with GTP-C sessions (simplified version of
    iota_gtpc_netflow_stitching) so that every flow is attributed to a device (IMSI).

Schedule / behaviour:
    schedule="@hourly", catchup=False (only the latest interval is scheduled automatically;
    use `airflow dags backfill` or "Trigger DAG w/ config" for historical hours).

Inputs  : lab.netflow, lab.gtpc_session           (PostgreSQL, connection id `lab_postgres`)
Output  : lab.gtpc_netflow_stitched_YYYYMMDDHH     (one partition per hourly batch)

Design rules demonstrated:
    * Idempotency          - a batch only reads/writes the hour given by data_interval_start/end
                             (== {{ execution_date }}); TRUNCATE partition + INSERT in one transaction.
    * Retry                - retries=1 for transient errors; "Clear task" / "Clear DAG run" for manual re-runs.
    * Partition isolation  - each batch owns its own output partition.
    * Computation isolation- ALL data processing is SQL executed by PostgreSQL. No PythonOperator, no pandas.
"""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator

DAG_ID = os.path.splitext(os.path.basename(__file__))[0]
CONN_ID = "lab_postgres"
SQL_DIR = "sql/lab_gtpc_gtpu_stitching"

DEFAULT_ARGS = {
    "owner": "lab-trainee",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id=DAG_ID,
    description="Hourly GTP-U (netflow) / GTP-C stitching in PostgreSQL - training lab",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=2,
    template_searchpath=[os.path.dirname(os.path.abspath(__file__))],
    tags=["lab", "stitching"],
    doc_md=__doc__,
) as dag:
    validate_inputs = SQLCheckOperator(
        task_id="validate_inputs",
        conn_id=CONN_ID,
        sql=f"{SQL_DIR}/validate_inputs.sql",
    )

    ensure_partition = SQLExecuteQueryOperator(
        task_id="ensure_partition",
        conn_id=CONN_ID,
        sql=f"{SQL_DIR}/ensure_partition.sql",
        autocommit=True,
    )

    stitch_hour = SQLExecuteQueryOperator(
        task_id="stitch_hour",
        conn_id=CONN_ID,
        sql=f"{SQL_DIR}/stitch_hour.sql",
        autocommit=False,  # TRUNCATE + INSERT commit together
    )

    validate_output = SQLCheckOperator(
        task_id="validate_output",
        conn_id=CONN_ID,
        sql=f"{SQL_DIR}/validate_output.sql",
    )

    validate_inputs >> ensure_partition >> stitch_hour >> validate_output
