# Exercise 1 – build the `hourly_ip_flow_aggregate` DAG

**Goal:** add a second hourly DAG that reads the stitched output of the main lab DAG and produces a per-device hourly aggregate – using the same design rules (idempotent, retry-safe, partition-isolated, computation in the database).

> **Full requirement (based on the production `sec_hourly_ip_flow_aggregate` DAG): see [REQUIREMENT.md](REQUIREMENT.md).**
> The summary below matches it; the requirement file is the reference.

## Business requirement
For every hour, for every device (`imsi`, `device_ip`) that was matched by stitching, compute:

| column | definition |
|---|---|
| `event_hour` | batch hour (partition key) |
| `imsi`, `device_ip` | parsed from `flow_user_name` (`imsi;apn;assigned_ip`) |
| `flow_count` | number of matched flows |
| `upstream_bytes` / `downstream_bytes` | `input_bytes + output_bytes` of `matched_upstream` / `matched_downstream` flows |
| `total_bytes` | upstream + downstream |
| `distinct_remote_ips` | number of distinct IPs on the *other* side of the flow |
| `loaded_at` | `now()` default |

`unmatched` flows are excluded. Input: `lab.gtpc_netflow_stitched_YYYYMMDDHH`. Output: `lab.hourly_ip_flow_aggregate_YYYYMMDDHH` (parent table `lab.hourly_ip_flow_aggregate`, PK `(event_hour, imsi, device_ip)`).

## Functional requirements
- `dag_id = hourly_ip_flow_aggregate`, `schedule=@hourly`, `catchup=False`
- Tasks, in order: `validate_inputs` → `ensure_partition` → `aggregate_hour` → `validate_output`
- `validate_inputs`: the stitched partition of the hour exists and is not empty (a **check** task)
- `validate_output`: `SUM(flow_count)` equals the number of matched flows of the hour

## Non-functional requirements (graded)
1. **Idempotent** – `TRUNCATE` this hour's partition + `INSERT` in one transaction; running twice = same result
2. **Partition isolation** – a batch reads/writes only its own hour; re-running hour 00 must not change hour 01
3. **Retry** – `retries >= 1`; demonstrate recovery with *Clear task*
4. **Computation isolation** – only SQL operators; **no** `PythonOperator`, pandas or loops in the worker

## Steps
1. `make up && make seed`, then run the main DAG for hours 00–02: `make backfill`
2. Write the DDL in `exercises/ex1_hourly_ip_flow_aggregate/starter/ddl.sql` and apply it (`make psql`)
3. Copy the starter:
   ```bash
   cp exercises/ex1_hourly_ip_flow_aggregate/starter/hourly_ip_flow_aggregate.py src/dags/
   mkdir -p src/dags/sql/hourly_ip_flow_aggregate     # write the 4 .sql templates here
   ```
   Re-use the Jinja pattern of `src/dags/sql/lab_gtpc_gtpu_stitching/*.sql` (`data_interval_start`, `data_interval_end`).
4. Accept: `make test-ex1` (3 tests must pass)
5. Deploy: `make deploy dag=hourly_ip_flow_aggregate` (pauses an existing copy first)
6. Run hour 01 in the UI, then **Clear task `aggregate_hour`** and show that the result is unchanged

## Hints
- `split_part(flow_user_name, ';', 1)` → imsi, `…, 3` → ip
- `SUM(...) FILTER (WHERE match_status = 'matched_upstream')`
- remote ip: `CASE matched_ip WHEN 'source' THEN destination_ip ELSE source_ip END`
- Partition DDL: `CREATE TABLE IF NOT EXISTS ... PARTITION OF ... FOR VALUES FROM (...) TO (...)`

## Stretch goals
- Add an `ExternalTaskSensor` on `lab_gtpc_gtpu_stitching.validate_output` instead of the check query
- Add a performance test (300k flows) with a time budget, following `tests/performance`
