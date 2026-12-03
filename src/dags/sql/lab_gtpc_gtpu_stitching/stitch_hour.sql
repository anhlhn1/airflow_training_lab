/*
 * Stitch GTP-U netflow with GTP-C sessions for ONE hour (the batch = data_interval_start .. data_interval_end).
 * Mirrors dags/enrichment/sql/iota_gtpc_netflow_stitching/gtpc_netflow_stitching_stage_1.sql, except that the
 * upstream/downstream caches are built inline from lab.gtpc_session instead of being separate cache tables:
 *   - netflow.tunnel_id          = untunneled_src ; upstream_tunnel_id ; untunneled_dst
 *   - upstream cache tunnel_id   = gtpu_c2s_ip ; gtpu_s2c_teid ; gtpu_s2c_ip
 *   - downstream cache tunnel_id = gtpu_s2c_ip ; gtpu_c2s_teid ; gtpu_c2s_ip
 *   - latest session per (tunnel_id, assigned_ip) wins (ROW_NUMBER ... rn = 1)
 *   - 3 UNION ALL branches: matched_upstream (source_ip = assigned_ip), matched_downstream (destination_ip = assigned_ip),
 *     unmatched (the real DAG re-tries these in stage 2 - not part of this lab)
 *   - GTP control/routing ports 2123, 2152, 3386, 179 are excluded
 *
 * Idempotency: TRUNCATE of ONLY this hour's partition + INSERT run in ONE transaction,
 * so re-running the same hour always yields the same rows and never touches other hours.
 */
{% set hour_start = data_interval_start.strftime('%Y-%m-%d %H:00:00') %}
{% set hour_end = data_interval_end.strftime('%Y-%m-%d %H:00:00') %}
{% set partition = 'lab.gtpc_netflow_stitched_' ~ data_interval_start.strftime('%Y%m%d%H') %}

TRUNCATE TABLE {{ partition }};

INSERT INTO {{ partition }} (
    flow_id, event_hour, start_time, source_ip, destination_ip, source_port, destination_port, protocol,
    input_bytes, output_bytes, flow_user_name, teid, gtp_version, mcc, mnc, tac, cell_id,
    session_start_time, matched_ip, match_status
)
WITH netflow AS (
    SELECT
        flow_id, start_time, source_ip, destination_ip, source_port, destination_port, protocol,
        input_bytes, output_bytes,
        CONCAT(untunneled_ipv4_src_addr, ';', upstream_tunnel_id, ';', untunneled_ipv4_dst_addr) AS tunnel_id
    FROM lab.netflow
    WHERE start_time >= TIMESTAMP '{{ hour_start }}'
      AND start_time <  TIMESTAMP '{{ hour_end }}'
      AND NOT (destination_port IN (2123, 2152, 3386, 179) OR source_port IN (2123, 2152, 3386, 179))
),
sessions AS (
    SELECT *
    FROM lab.gtpc_session
    WHERE start_time < TIMESTAMP '{{ hour_end }}'
      AND (end_time IS NULL OR end_time >= TIMESTAMP '{{ hour_start }}')
),
-- upstream cache: tunnel_id = gtpu_c2s_ip;gtpu_s2c_teid;gtpu_s2c_ip
upstream_cache_raw AS (
    SELECT
        CONCAT(gtpu_c2s_ip, ';', gtpu_s2c_teid, ';', gtpu_s2c_ip) AS tunnel_id,
        apn, imsi, assigned_ip, start_time AS event_time, gtp_version,
        CONCAT(mcc, '-', mnc, '-', tac, '-', cell_id) AS location
    FROM sessions
),
upstream_gtp_cache AS (
    SELECT * FROM (
        SELECT
            tunnel_id, apn, imsi, assigned_ip, event_time, gtp_version,
            split_part(location, '-', 1) AS mcc, split_part(location, '-', 2) AS mnc,
            split_part(location, '-', 3) AS tac, split_part(location, '-', 4) AS cell_id,
            ROW_NUMBER() OVER (PARTITION BY tunnel_id, assigned_ip ORDER BY event_time DESC) AS rn
        FROM upstream_cache_raw
    ) c WHERE rn = 1
),
-- downstream cache: tunnel_id = gtpu_s2c_ip;gtpu_c2s_teid;gtpu_c2s_ip
downstream_cache_raw AS (
    SELECT
        CONCAT(gtpu_s2c_ip, ';', gtpu_c2s_teid, ';', gtpu_c2s_ip) AS tunnel_id,
        apn, imsi, assigned_ip, start_time AS event_time, gtp_version,
        CONCAT(mcc, '-', mnc, '-', tac, '-', cell_id) AS location
    FROM sessions
),
downstream_gtp_cache AS (
    SELECT * FROM (
        SELECT
            tunnel_id, apn, imsi, assigned_ip, event_time, gtp_version,
            split_part(location, '-', 1) AS mcc, split_part(location, '-', 2) AS mnc,
            split_part(location, '-', 3) AS tac, split_part(location, '-', 4) AS cell_id,
            ROW_NUMBER() OVER (PARTITION BY tunnel_id, assigned_ip ORDER BY event_time DESC) AS rn
        FROM downstream_cache_raw
    ) c WHERE rn = 1
),
netflow_ex AS (
    -- First branch: matched upstream
    SELECT
        CONCAT(B.imsi, ';', B.apn, ';', B.assigned_ip) AS flow_user_name,
        B.tunnel_id AS teid, B.gtp_version, B.mcc, B.mnc, B.cell_id, B.tac,
        B.event_time AS session_start_time,
        'source' AS matched_ip, 'matched_upstream' AS match_status,
        A.*
    FROM netflow A
    INNER JOIN upstream_gtp_cache B ON A.tunnel_id = B.tunnel_id AND A.source_ip = B.assigned_ip
    UNION ALL
    -- Second branch: matched downstream
    SELECT
        CONCAT(B.imsi, ';', B.apn, ';', B.assigned_ip) AS flow_user_name,
        B.tunnel_id AS teid, B.gtp_version, B.mcc, B.mnc, B.cell_id, B.tac,
        B.event_time AS session_start_time,
        'destination' AS matched_ip, 'matched_downstream' AS match_status,
        A.*
    FROM netflow A
    INNER JOIN downstream_gtp_cache B ON A.tunnel_id = B.tunnel_id AND A.destination_ip = B.assigned_ip
    UNION ALL
    -- Third branch: flows not joined with either cache
    SELECT
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL::timestamp,
        NULL, 'unmatched' AS match_status,
        A.*
    FROM netflow A
    WHERE NOT EXISTS (
            SELECT 1 FROM upstream_gtp_cache B WHERE A.tunnel_id = B.tunnel_id AND A.source_ip = B.assigned_ip)
      AND NOT EXISTS (
            SELECT 1 FROM downstream_gtp_cache B WHERE A.tunnel_id = B.tunnel_id AND A.destination_ip = B.assigned_ip)
)
SELECT
    flow_id,
    TIMESTAMP '{{ hour_start }}' AS event_hour,
    start_time, source_ip, destination_ip, source_port, destination_port, protocol,
    input_bytes, output_bytes,
    flow_user_name, teid, gtp_version, mcc, mnc, tac, cell_id,
    session_start_time, matched_ip, match_status
FROM netflow_ex;
