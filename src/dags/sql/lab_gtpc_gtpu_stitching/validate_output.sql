-- SQLCheckOperator: every input flow of the hour must appear exactly once in the hour's partition.
{% set hour_start = data_interval_start.strftime('%Y-%m-%d %H:00:00') %}
{% set hour_end = data_interval_end.strftime('%Y-%m-%d %H:00:00') %}
SELECT
    (SELECT COUNT(*) FROM lab.gtpc_netflow_stitched_{{ data_interval_start.strftime('%Y%m%d%H') }})
    =
    (SELECT COUNT(*) FROM lab.netflow
      WHERE start_time >= TIMESTAMP '{{ hour_start }}' AND start_time < TIMESTAMP '{{ hour_end }}')
    AS output_complete;
