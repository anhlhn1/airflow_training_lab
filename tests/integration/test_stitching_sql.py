"""Integration tests: run the rendered DAG SQL against the real lab PostgreSQL (make up first)."""
import hashlib
from datetime import datetime
from pathlib import Path

import psycopg2
import pytest

from tests.conftest import DSN, LAB_DIR, render_sql

H0, H1, H3 = datetime(2026, 1, 1, 0), datetime(2026, 1, 1, 1), datetime(2026, 1, 1, 3)


@pytest.fixture()
def conn():
    c = psycopg2.connect(DSN)
    c.autocommit = False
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


def part(h):
    return f"lab.gtpc_netflow_stitched_{h:%Y%m%d%H}"


def stitch(conn, hour):
    run(conn, render_sql("ensure_partition", hour))
    run(conn, render_sql("stitch_hour", hour))


@pytest.fixture(autouse=True)
def fresh_lab(conn):
    """Reset inputs to the seed state and drop any stitched partitions."""
    for (name,) in fetch(conn, "SELECT inhrelid::regclass::text FROM pg_inherits "
                               "WHERE inhparent = 'lab.gtpc_netflow_stitched'::regclass"):
        run(conn, f"DROP TABLE {name}")
    run(conn, (Path(LAB_DIR) / "sql/seed/01_seed_dummy_data.sql").read_text())


def checksum(conn, h):
    rows = fetch(conn, f"SELECT flow_id, flow_user_name, match_status, teid, matched_ip FROM {part(h)} ORDER BY flow_id")
    return hashlib.md5(repr(rows).encode()).hexdigest(), len(rows)


def test_stitch_results_for_one_hour(conn):
    stitch(conn, H0)
    got = dict(fetch(conn, f"SELECT match_status, COUNT(*) FROM {part(H0)} GROUP BY 1"))
    assert got == {"matched_upstream": 240, "matched_downstream": 240, "unmatched": 5}
    # every input flow appears exactly once
    assert fetch(conn, f"SELECT COUNT(*) = COUNT(DISTINCT flow_id) FROM {part(H0)}")[0][0]
    # device identity is attached in the production format imsi;apn;assigned_ip
    assert fetch(conn, f"SELECT flow_user_name FROM {part(H0)} WHERE source_ip = '10.10.0.1' LIMIT 1")[0][0] \
        == "440100000000001;iot.lab.apn;10.10.0.1"


def test_rerun_is_idempotent(conn):
    stitch(conn, H0)
    first = checksum(conn, H0)
    stitch(conn, H0)
    stitch(conn, H0)
    assert checksum(conn, H0) == first


def test_partition_isolation_between_batches(conn):
    stitch(conn, H0)
    stitch(conn, H1)
    h1_before = checksum(conn, H1)
    loaded_at_before = fetch(conn, f"SELECT MIN(loaded_at) FROM {part(H1)}")[0][0]
    stitch(conn, H0)  # re-run hour 0 only
    assert checksum(conn, H1) == h1_before
    assert fetch(conn, f"SELECT MIN(loaded_at) FROM {part(H1)}")[0][0] == loaded_at_before
    assert fetch(conn, f"SELECT COUNT(*) FROM {part(H0)} WHERE event_hour <> TIMESTAMP '2026-01-01 00:00:00'")[0][0] == 0


def test_late_gtpc_data_blocks_batch_until_it_arrives(conn):
    assert fetch(conn, render_sql("validate_inputs", H3))[0][0] is False  # retry scenario: input not ready
    run(conn, (LAB_DIR / "sql/seed/02_late_gtpc_hour03.sql").read_text())
    assert fetch(conn, render_sql("validate_inputs", H3))[0][0] is True
    stitch(conn, H3)
    got = dict(fetch(conn, f"SELECT match_status, COUNT(*) FROM {part(H3)} GROUP BY 1"))
    assert got == {"matched_upstream": 120, "matched_downstream": 120, "unmatched": 5}
    assert fetch(conn, render_sql("validate_output", H3))[0][0] is True
