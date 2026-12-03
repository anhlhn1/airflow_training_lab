-- Deterministic dummy data for hours 2026-01-01 00:00 .. 03:59 (UTC). Safe to re-run (clears lab inputs first).
--
-- GTP-C sessions: devices 1-4, open 00:00 -> 02:59:59.
-- Netflow: every minute, each device has 1 upstream + 1 downstream flow, plus 5 unmatched flows per hour.
-- Hour 03:00 netflow belongs to devices 5-6 whose GTP-C sessions are NOT loaded yet
-- (they arrive "late": see 02_late_gtpc_hour03.sql, used by the retry scenario).

TRUNCATE lab.netflow RESTART IDENTITY;
TRUNCATE lab.gtpc_session;

INSERT INTO lab.gtpc_session
    (uuid, start_time, end_time, gtpc_latency_ms, gtpu_c2s_teid, gtpu_c2s_ip, gtpu_s2c_teid, gtpu_s2c_ip,
     apn, imsi, msisdn, imei, assigned_ip, mcc, mnc, tac, cell_id, gtp_version, bearer_id)
SELECT
    'sess-' || d,
    TIMESTAMP '2026-01-01 00:00:00',
    TIMESTAMP '2026-01-01 02:59:59',
    5 + d,
    upper(lpad(to_hex(414330112 + d), 8, '0')), '62.169.89.' || (100 + d),   -- c2s: 18B22D0x
    upper(lpad(to_hex(185988352 + d), 8, '0')), '138.188.1.' || (100 + d),   -- s2c: 0B0EF50x
    'iot.lab.apn',
    '44010000000000' || d,
    '8190000000' || d,
    '35000000000000' || d,
    '10.10.0.' || d,
    '440', '10', '1000' || d, '2000' || d,
    CASE WHEN d % 2 = 0 THEN 2 ELSE 1 END,
    5
FROM generate_series(1, 4) AS d;

-- Matched flows for hours 00-02 (devices 1-4)
INSERT INTO lab.netflow
    (start_time, end_time, protocol, source_ip, destination_ip, source_port, destination_port,
     input_packets, input_bytes, output_packets, output_bytes, upstream_tunnel_id, downstream_tunnel_id,
     untunneled_ipv4_src_addr, untunneled_ipv4_dst_addr)
SELECT
    ts + (d * INTERVAL '5 second'), ts + (d * INTERVAL '5 second') + INTERVAL '2 second', 6,
    CASE WHEN dir = 'up' THEN '10.10.0.' || d ELSE '93.184.216.34' END,
    CASE WHEN dir = 'up' THEN '93.184.216.34' ELSE '10.10.0.' || d END,
    40000 + d, 443,
    10 * d, 1000 * d, 8 * d, 800 * d,
    -- upstream flow:   src=c2s_ip, upstream_tunnel_id=s2c_teid, downstream_tunnel_id=c2s_teid, dst=s2c_ip
    -- downstream flow: src=s2c_ip, upstream_tunnel_id=c2s_teid, downstream_tunnel_id=s2c_teid, dst=c2s_ip
    CASE WHEN dir = 'up' THEN upper(lpad(to_hex(185988352 + d), 8, '0')) ELSE upper(lpad(to_hex(414330112 + d), 8, '0')) END,
    CASE WHEN dir = 'up' THEN upper(lpad(to_hex(414330112 + d), 8, '0')) ELSE upper(lpad(to_hex(185988352 + d), 8, '0')) END,
    CASE WHEN dir = 'up' THEN '62.169.89.' || (100 + d) ELSE '138.188.1.' || (100 + d) END,
    CASE WHEN dir = 'up' THEN '138.188.1.' || (100 + d) ELSE '62.169.89.' || (100 + d) END
FROM generate_series(TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 02:59:00', INTERVAL '1 minute') AS ts,
     generate_series(1, 4) AS d,
     (VALUES ('up'), ('down')) AS dirs(dir);

-- Flows for hour 03 (devices 5-6), waiting for their GTP-C sessions
INSERT INTO lab.netflow
    (start_time, end_time, protocol, source_ip, destination_ip, source_port, destination_port,
     input_packets, input_bytes, output_packets, output_bytes, upstream_tunnel_id, downstream_tunnel_id,
     untunneled_ipv4_src_addr, untunneled_ipv4_dst_addr)
SELECT
    ts + (d * INTERVAL '5 second'), ts + (d * INTERVAL '5 second') + INTERVAL '2 second', 6,
    CASE WHEN dir = 'up' THEN '10.10.0.' || d ELSE '93.184.216.34' END,
    CASE WHEN dir = 'up' THEN '93.184.216.34' ELSE '10.10.0.' || d END,
    40000 + d, 443,
    10 * d, 1000 * d, 8 * d, 800 * d,
    -- upstream flow:   src=c2s_ip, upstream_tunnel_id=s2c_teid, downstream_tunnel_id=c2s_teid, dst=s2c_ip
    -- downstream flow: src=s2c_ip, upstream_tunnel_id=c2s_teid, downstream_tunnel_id=s2c_teid, dst=c2s_ip
    CASE WHEN dir = 'up' THEN upper(lpad(to_hex(185988352 + d), 8, '0')) ELSE upper(lpad(to_hex(414330112 + d), 8, '0')) END,
    CASE WHEN dir = 'up' THEN upper(lpad(to_hex(414330112 + d), 8, '0')) ELSE upper(lpad(to_hex(185988352 + d), 8, '0')) END,
    CASE WHEN dir = 'up' THEN '62.169.89.' || (100 + d) ELSE '138.188.1.' || (100 + d) END,
    CASE WHEN dir = 'up' THEN '138.188.1.' || (100 + d) ELSE '62.169.89.' || (100 + d) END
FROM generate_series(TIMESTAMP '2026-01-01 03:00:00', TIMESTAMP '2026-01-01 03:59:00', INTERVAL '1 minute') AS ts,
     generate_series(5, 6) AS d,
     (VALUES ('up'), ('down')) AS dirs(dir);

-- Unmatched flows (unknown tunnel): 5 per hour, hours 00-03
INSERT INTO lab.netflow
    (start_time, end_time, protocol, source_ip, destination_ip, source_port, destination_port,
     input_packets, input_bytes, output_packets, output_bytes, upstream_tunnel_id, downstream_tunnel_id,
     untunneled_ipv4_src_addr, untunneled_ipv4_dst_addr)
SELECT
    h + (m * INTERVAL '1 minute') + INTERVAL '30 second', h + (m * INTERVAL '1 minute') + INTERVAL '31 second', 17,
    '10.99.0.' || m, '8.8.8.8', 50000 + m, 53,
    1, 100, 1, 100, 'DEADBEEF', 'FEEDFACE', '62.169.89.250', '138.188.1.250'
FROM generate_series(TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 03:00:00', INTERVAL '1 hour') AS h,
     generate_series(0, 4) AS m;

-- Expected after stitching:
--   hours 00,01,02 -> 240 matched_upstream + 240 matched_downstream + 5 unmatched = 485 flows per hour
--   hour 03        -> 120 matched_upstream + 120 matched_downstream + 5 unmatched = 245 flows
--                     (only once the late GTP-C sessions are loaded; until then the DAG fails at validate_inputs)
