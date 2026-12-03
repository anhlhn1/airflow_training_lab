# Requirement – `hourly_ip_flow_aggregate` (lab edition)

Derived from the production DAG `dags/security/sec_hourly_ip_flow_aggregate.py` and its SQL
(`hourly_ip_flow_aggregate_v2.sql`). Production summarises, per hour, *which device talked to which server, and how much*.
The lab keeps the same idea at **device level**, using only the columns that exist in the lab stitched table.

**Out of scope (production only):** device groups, PCC policy/blocking, location arrays, port/protocol/TCP-flag
breakdown, the NetBIOS noise filter, and the TriggerDagRun of downstream DAGs.

## 1. Purpose
For every hour, for every device (`imsi`, `device_ip`) matched by stitching, summarise its traffic.

## 2. Input
`lab.gtpc_netflow_stitched_YYYYMMDDHH` (partition of the batch hour, written by `lab_gtpc_gtpu_stitching`).
Columns you may use: `flow_id, event_hour, start_time, source_ip, destination_ip, source_port, destination_port,
protocol, input_bytes, output_bytes, flow_user_name (imsi;apn;assigned_ip), matched_ip ('source'|'destination'), match_status`.
Only `match_status IN ('matched_upstream','matched_downstream')` is used – `unmatched` rows have no device.

## 3. Output
Parent table `lab.hourly_ip_flow_aggregate`, `PARTITION BY RANGE (event_hour)`, one partition per hour
(`lab.hourly_ip_flow_aggregate_YYYYMMDDHH`). **Grain / PK:** `(event_hour, imsi, device_ip)`

| column | rule |
|---|---|
| `event_hour` | batch hour (`data_interval_start`) |
| `imsi`, `device_ip` | `split_part(flow_user_name, ';', 1)` and `…, 3` |
| `flow_count` | number of matched flows |
| `upstream_bytes` | `SUM(input_bytes + output_bytes)` of `matched_upstream` flows |
| `downstream_bytes` | `SUM(input_bytes + output_bytes)` of `matched_downstream` flows |
| `total_bytes` | upstream + downstream |
| `distinct_remote_ips` | distinct IPs on the other side of the flow (`destination_ip` if `matched_ip='source'`, else `source_ip`) |
| `loaded_at` | `now()` default |

## 4. Business rules
1. Direction is driven only by `match_status` / `matched_ip` – never swap upstream and downstream bytes.
2. A device with no downstream flow must still appear (downstream_bytes = 0, not NULL).
3. Aggregate with a single `GROUP BY` at the PK grain (production does 2 levels; one is enough here).

## 5. DAG requirements
- `dag_id = hourly_ip_flow_aggregate`, `schedule=@hourly`, `catchup=False`, `max_active_runs=1`, `retries>=1`
- Tasks, in order: `validate_inputs` → `ensure_partition` → `aggregate_hour` → `validate_output`
- `validate_inputs`: the stitched partition exists and is not empty
- `validate_output`: `SUM(flow_count)` equals the number of matched flows of the hour
- Stretch: `ExternalTaskSensor` on `lab_gtpc_gtpu_stitching.validate_output`

## 6. Non-functional requirements
Idempotent (`TRUNCATE` partition + `INSERT` in one transaction), partition isolation per `data_interval_start`,
retry via *Clear task*, computation only in PostgreSQL (no `PythonOperator`/pandas) – same as the main lab.

## 7. Acceptance
- `make test-ex1` passes
- Run hour 01 twice: row count and checksum identical
- Re-running hour 00 does not touch hour 01
- Spot check: for one device, `total_bytes` equals the sum of `input_bytes + output_bytes` of its matched flows

## 8. Deliverables
DDL, DAG file, 4 SQL templates, deploy via `make deploy dag=hourly_ip_flow_aggregate`.
