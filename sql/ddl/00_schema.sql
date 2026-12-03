-- Lab DDL: simplified PostgreSQL mirror of the Watchtower GTP-C / netflow stitching tables.
-- Column names are a subset of the real BigQuery schemas:
--   lab.netflow                  <- data/table_schema/netflow_external/nprobe_collected_flows_minute.json
--   lab.gtpc_session             <- data/table_schema/gtp_cache/gtpc_cache.json
--   lab.gtpc_netflow_stitched    <- data/table_schema/gtpc_netflow_stitched/gtpc_netflow_stitched.json
-- All timestamps are UTC (timestamp without time zone).

CREATE SCHEMA IF NOT EXISTS lab;

-- Input 1: raw nProbe netflow records (GTP-U side: carries tunnel ids + IPs, but no device identity)
CREATE TABLE IF NOT EXISTS lab.netflow (
    flow_id              BIGSERIAL PRIMARY KEY,
    start_time           TIMESTAMP NOT NULL,
    end_time             TIMESTAMP,
    protocol             SMALLINT,
    source_ip            TEXT      NOT NULL,
    destination_ip       TEXT      NOT NULL,
    source_port          INTEGER,
    destination_port     INTEGER,
    input_packets        BIGINT,
    input_bytes          BIGINT,
    output_packets       BIGINT,
    output_bytes         BIGINT,
    upstream_tunnel_id   TEXT,      -- GTP-U TEID (8-char uppercase hex); with the untunneled IPs it forms the join key
    downstream_tunnel_id TEXT,      -- GTP-U TEID of the opposite direction
    untunneled_ipv4_src_addr TEXT,  -- outer (tunnel) source IP, e.g. gtpu_c2s_ip for an upstream flow
    untunneled_ipv4_dst_addr TEXT   -- outer (tunnel) destination IP, e.g. gtpu_s2c_ip for an upstream flow
);
CREATE INDEX IF NOT EXISTS ix_netflow_start_time ON lab.netflow (start_time);

-- Input 2: GTP-C sessions (device identity <-> assigned IP <-> GTP-U tunnel ids)
CREATE TABLE IF NOT EXISTS lab.gtpc_session (
    uuid            TEXT PRIMARY KEY,
    start_time      TIMESTAMP NOT NULL,
    end_time        TIMESTAMP,          -- NULL = session still open
    gtpc_latency_ms INTEGER,
    gtpu_c2s_teid   TEXT NOT NULL,      -- upstream  (client -> server) tunnel id
    gtpu_c2s_ip     TEXT,
    gtpu_s2c_teid   TEXT NOT NULL,      -- downstream (server -> client) tunnel id
    gtpu_s2c_ip     TEXT,
    apn             TEXT,
    imsi            TEXT NOT NULL,
    msisdn          TEXT,
    imei            TEXT,
    assigned_ip     TEXT NOT NULL,
    mcc             TEXT,
    mnc             TEXT,
    tac             TEXT,
    cell_id         TEXT,
    gtp_version     INTEGER,
    bearer_id       INTEGER
);
CREATE INDEX IF NOT EXISTS ix_gtpc_session_c2s ON lab.gtpc_session (gtpu_c2s_teid, assigned_ip);
CREATE INDEX IF NOT EXISTS ix_gtpc_session_s2c ON lab.gtpc_session (gtpu_s2c_teid, assigned_ip);
CREATE INDEX IF NOT EXISTS ix_gtpc_session_start ON lab.gtpc_session (start_time);

-- Output: one HOURLY PARTITION per batch (partition isolation).
-- Partitions are created by the DAG (task ensure_partition) as lab.gtpc_netflow_stitched_YYYYMMDDHH.
CREATE TABLE IF NOT EXISTS lab.gtpc_netflow_stitched (
    flow_id            BIGINT    NOT NULL,
    event_hour         TIMESTAMP NOT NULL,   -- partition key = date_trunc('hour', start_time)
    start_time         TIMESTAMP NOT NULL,
    source_ip          TEXT,
    destination_ip     TEXT,
    source_port        INTEGER,
    destination_port   INTEGER,
    protocol           SMALLINT,
    input_bytes        BIGINT,
    output_bytes       BIGINT,
    flow_user_name     TEXT,                 -- imsi;apn;assigned_ip (same format as production)
    teid               TEXT,
    gtp_version        INTEGER,
    mcc                TEXT,
    mnc                TEXT,
    tac                TEXT,
    cell_id            TEXT,
    session_start_time TIMESTAMP,
    matched_ip         TEXT,                 -- 'source' | 'destination' | NULL
    match_status       TEXT NOT NULL,        -- matched_upstream | matched_downstream | unmatched
    loaded_at          TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (flow_id, event_hour)
) PARTITION BY RANGE (event_hour);
