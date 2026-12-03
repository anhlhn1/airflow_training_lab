"""Exercise 1 acceptance tests. Needs the lab running (`make up && make seed`).
Run:  make test-ex1        (tests your files in labs/src/dags/...)
"""
from datetime import datetime

import psycopg2
import pytest

from tests.conftest import DAGS_DIR, DSN, render_sql

SQL = "sql/hourly_ip_flow_aggregate"
H0, H1 = datetime(2026, 1, 1, 0), datetime(2026, 1, 1, 1)


@pytest.fixture()
def conn():
    c = psycopg2.connect(DSN)
    yield c
    c.close()


def run(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def fetch(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    conn.commit()
    return rows


def prepare_hour(conn, hour):
    for name in ("lab.gtpc_netflow_stitched_%s" % hour.strftime("%Y%m%d%H"),):
        run(conn, f"DROP TABLE IF EXISTS {name}")
    run(conn, render_sql("ensure_partition", hour, "sql/lab_gtpc_gtpu_stitching"))
    run(conn, render_sql("stitch_hour", hour, "sql/lab_gtpc_gtpu_stitching"))


def aggregate(conn, hour):
    run(conn, f"DROP TABLE IF EXISTS lab.hourly_ip_flow_aggregate_{hour:%Y%m%d%H}")
    run(conn, render_sql("ensure_partition", hour, SQL))
    run(conn, render_sql("aggregate_hour", hour, SQL))


def test_dag_file_exists_and_parses():
    from airflow.models import DagBag
    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.dags["hourly_ip_flow_aggregate"]
    assert dag.catchup is False and dag.schedule_interval == "@hourly"
    assert [t.task_id for t in dag.topological_sort()] == \
        ["validate_inputs", "ensure_partition", "aggregate_hour", "validate_output"]


def test_aggregate_values(conn):
    prepare_hour(conn, H0)
    aggregate(conn, H0)
    # 4 devices, each with 60 upstream + 60 downstream flows in the hour
    assert fetch(conn, f"SELECT COUNT(*) FROM lab.hourly_ip_flow_aggregate_{H0:%Y%m%d%H}")[0][0] == 4
    row = fetch(conn, f"""SELECT flow_count, upstream_bytes, downstream_bytes, total_bytes, distinct_remote_ips
                          FROM lab.hourly_ip_flow_aggregate_{H0:%Y%m%d%H} WHERE device_ip = '10.10.0.1'""")[0]
    # device 1: input 1000 + output 800 = 1800 per flow
    assert row == (120, 60 * 1800, 60 * 1800, 120 * 1800, 1)
    assert fetch(conn, render_sql("validate_output", H0, SQL))[0][0] is True


def test_rerun_is_idempotent_and_isolated(conn):
    for h in (H0, H1):
        prepare_hour(conn, h)
        aggregate(conn, h)
    other = fetch(conn, f"SELECT MIN(loaded_at), SUM(total_bytes) FROM lab.hourly_ip_flow_aggregate_{H1:%Y%m%d%H}")
    before = fetch(conn, f"SELECT SUM(total_bytes), COUNT(*) FROM lab.hourly_ip_flow_aggregate_{H0:%Y%m%d%H}")
    run(conn, render_sql("aggregate_hour", H0, SQL))
    run(conn, render_sql("aggregate_hour", H0, SQL))
    assert fetch(conn, f"SELECT SUM(total_bytes), COUNT(*) FROM lab.hourly_ip_flow_aggregate_{H0:%Y%m%d%H}") == before
    assert fetch(conn, f"SELECT MIN(loaded_at), SUM(total_bytes) FROM lab.hourly_ip_flow_aggregate_{H1:%Y%m%d%H}") == other
