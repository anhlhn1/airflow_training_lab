-- SQLCheckOperator: fails when the batch inputs are not ready (no netflow, or no GTP-C session overlapping the hour).
-- Returns a single row; the task fails if the first column is falsy.
{% set hour_start = data_interval_start.strftime('%Y-%m-%d %H:00:00') %}
{% set hour_end = data_interval_end.strftime('%Y-%m-%d %H:00:00') %}
SELECT
    (SELECT COUNT(*) FROM lab.netflow
      WHERE start_time >= TIMESTAMP '{{ hour_start }}' AND start_time < TIMESTAMP '{{ hour_end }}') > 0
    AND
    (SELECT COUNT(*) FROM lab.gtpc_session
      WHERE start_time < TIMESTAMP '{{ hour_end }}'
        AND (end_time IS NULL OR end_time >= TIMESTAMP '{{ hour_start }}')) > 0
    AS inputs_ready;
