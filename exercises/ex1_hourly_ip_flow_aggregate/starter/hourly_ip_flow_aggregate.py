"""Exercise 1 STARTER: hourly_ip_flow_aggregate.

Copy this file to labs/src/dags/hourly_ip_flow_aggregate.py and the sql folder to
labs/src/dags/sql/hourly_ip_flow_aggregate/, then complete every TODO.
"""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator

DAG_ID = os.path.splitext(os.path.basename(__file__))[0]
CONN_ID = "lab_postgres"
SQL_DIR = "sql/hourly_ip_flow_aggregate"

with DAG(
    dag_id=DAG_ID,
    # TODO 1: default_args with retries + retry_delay, start_date 2026-01-01,
    #         schedule hourly, catchup=False, template_searchpath (see lab_gtpc_gtpu_stitching.py)
) as dag:
    # TODO 2: validate_inputs  -> SQLCheckOperator   (stitched partition of the hour exists and is not empty)
    # TODO 3: ensure_partition -> SQLExecuteQueryOperator (create the hourly partition of your output table)
    # TODO 4: aggregate_hour   -> SQLExecuteQueryOperator (TRUNCATE partition + INSERT, one transaction)
    # TODO 5: validate_output  -> SQLCheckOperator   (sum(flow_count) == matched flows of the hour)
    # TODO 6: chain the 4 tasks in order
    pass
