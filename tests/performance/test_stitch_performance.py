"""Performance test: stitch ONE hour with a large synthetic volume and assert it stays under a time budget.

Env: PERF_FLOWS (default 300000), PERF_SESSIONS (default 20000), PERF_MAX_SECONDS (default 30).
The data lives in hour 2026-01-02 05:00 and is removed afterwards, so the other lab data is untouched.
"""
import os
import time
from datetime import datetime

import psycopg2
import pytest

from tests.conftest import DSN, render_sql

HOUR = datetime(2026, 1, 2, 5)
FLOWS = int(os.environ.get("PERF_FLOWS", 300_000))
SESSIONS = int(os.environ.get("PERF_SESSIONS", 20_000))
MAX_SECONDS = float(os.environ.get("PERF_MAX_SECONDS", 30))


@pytest.fixture()
def conn():
    c = psycopg2.connect(DSN)
    yield c
    with c.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS lab.gtpc_netflow_stitched_2026010205")
        cur.execute("DELETE FROM lab.netflow WHERE start_time >= '2026-01-02 05:00' AND start_time < '2026-01-02 06:00'")
        cur.execute("DELETE FROM lab.gtpc_session WHERE uuid LIKE 'perf-%'")
    c.commit()
    c.close()


def test_stitch_hour_under_time_budget(conn):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO lab.gtpc_session (uuid, start_time, end_time, gtpu_c2s_teid, gtpu_c2s_ip, gtpu_s2c_teid, gtpu_s2c_ip,
                                          apn, imsi, assigned_ip)
            SELECT 'perf-' || d, TIMESTAMP '2026-01-02 04:00', NULL, 'PU' || d, '62.169.89.1', 'PD' || d, '138.188.1.1',
                   'iot.lab.apn', 'perf-imsi-' || d, '172.20.' || (d / 250) || '.' || (d %% 250)
            FROM generate_series(1, %s) d""", (SESSIONS,))
        cur.execute("""
            INSERT INTO lab.netflow (start_time, source_ip, destination_ip, source_port, destination_port,
                                     input_bytes, output_bytes,
                                     upstream_tunnel_id, downstream_tunnel_id,
                                     untunneled_ipv4_src_addr, untunneled_ipv4_dst_addr)
            SELECT TIMESTAMP '2026-01-02 05:00' + (random() * 3599) * INTERVAL '1 second',
                   '172.20.' || (d / 250) || '.' || (d %% 250), '93.184.216.34', 40000, 443, 1000, 800,
                   'PD' || d, 'PU' || d, '62.169.89.1', '138.188.1.1'
            FROM (SELECT 1 + (i %% %s) AS d FROM generate_series(1, %s) i) x""", (SESSIONS, FLOWS))
        cur.execute("ANALYZE lab.netflow; ANALYZE lab.gtpc_session;")
    conn.commit()

    with conn.cursor() as cur:
        cur.execute(render_sql("ensure_partition", HOUR))
    conn.commit()
    started = time.perf_counter()
    with conn.cursor() as cur:
        cur.execute(render_sql("stitch_hour", HOUR))
    conn.commit()
    elapsed = time.perf_counter() - started

    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE match_status = 'matched_upstream') "
                    "FROM lab.gtpc_netflow_stitched_2026010205")
        total, matched = cur.fetchone()
    print(f"\nstitched {total} flows ({matched} matched) in {elapsed:.2f}s = {total / elapsed:,.0f} rows/s")
    assert total == FLOWS and matched == FLOWS
    assert elapsed < MAX_SECONDS, f"stitch took {elapsed:.1f}s, budget {MAX_SECONDS}s"
