-- Creates the hourly partition for this batch if it does not exist (idempotent DDL).
{% set hour_start = data_interval_start.strftime('%Y-%m-%d %H:00:00') %}
{% set hour_end = data_interval_end.strftime('%Y-%m-%d %H:00:00') %}
CREATE TABLE IF NOT EXISTS lab.gtpc_netflow_stitched_{{ data_interval_start.strftime('%Y%m%d%H') }}
    PARTITION OF lab.gtpc_netflow_stitched
    FOR VALUES FROM (TIMESTAMP '{{ hour_start }}') TO (TIMESTAMP '{{ hour_end }}');
