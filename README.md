# Airflow Onboarding Lab – GTP-U / GTP-C stitching

Hands-on lab for new team members. Everything lives in the repository root. Presentation: [presentation/airflow-lab.html](presentation/airflow-lab.html) (open in a browser, arrow keys to navigate).

## Quick start
```bash
cd airflow_training_lab
make up            # PostgreSQL x2 + Airflow (UI http://<vm-ip>:8080, admin/admin)
make seed          # dummy netflow + GTP-C data
make deploy dag=lab_gtpc_gtpu_stitching
make backfill dag=lab_gtpc_gtpu_stitching   # run hours 00-02 of 2026-01-01
make test          # unit + integration + performance
make help
```
Data warehouse (host): `psql -h <vm-ip> -p 5433 -U lab -d labdw` (password `lab`).

## Contents
| Path | Purpose |
|---|---|
| `docker-compose.yml`, `Makefile` | environment and all commands |
| `sql/ddl`, `sql/seed` | DDL (auto-applied on first start) and dummy-data inserts |
| `src/dags/lab_gtpc_gtpu_stitching.py` + `sql/` | the lab DAG (hourly, `catchup=False`) |
| `Makefile`, `ops/common.sh`, `ops/<folder>/deploy_<dag_id>.sh` | deploy: pause existing DAG → copy → wait for parse → unpause |
| `tests/unit`, `tests/integration`, `tests/performance` | 3 test levels |
| `scenarios/idempotency.sh`, `scenarios/retry.sh` | guided NFR demos (`make scenario-idempotency`, `make scenario-retry`) |
| `exercises/ex1_hourly_ip_flow_aggregate` | trainee exercise with starter (`make test-ex1`) |

## Notes
- **Join logic** mirrors production `gtpc_netflow_stitching_stage_1.sql`: netflow `tunnel_id = untunneled_src;upstream_tunnel_id;untunneled_dst`; upstream cache `gtpu_c2s_ip;gtpu_s2c_teid;gtpu_s2c_ip`, downstream cache `gtpu_s2c_ip;gtpu_c2s_teid;gtpu_c2s_ip`; latest session per `(tunnel_id, assigned_ip)` wins. The caches are built inline from `lab.gtpc_session`; production's stage 2 (retry of unmatched rows) is not included. TEIDs are 8-char uppercase hex like prod. The downstream flow row shape is inferred, not observed in prod.
- `make test` runs unit, integration and performance tests; the Exercise 1 acceptance tests are separate (`make test-ex1`) because they fail until the DAG is implemented.
- After `make reset`, run `make deploy dag=lab_gtpc_gtpu_stitching` before the scenarios (reset removes the deployed DAGs).
- The scheduler also runs the live `@hourly` schedule for the current date; those runs fail by design (no data for today). Pause the DAG while demoing: `docker compose exec airflow-scheduler airflow dags pause lab_gtpc_gtpu_stitching`.
- The batch interval of run with logical date `T` is `[T, T+1h)` for scheduled/backfill runs; a manually triggered run with logical date `T` covers `[T-1h, T)`.
- `make reset` deletes all lab data and deployed DAGs.
