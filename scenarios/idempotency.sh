#!/bin/bash
# Scenario: run the SAME hourly batch twice (and a neighbour hour in between) -> identical result, no cross-hour impact.
set -euo pipefail
source "$(dirname "$0")/_common.sh"
H1=2026010101; H2=2026010102
sig() { SQLQ "SELECT count(*) || ' rows, md5=' || md5(string_agg(flow_id||coalesce(flow_user_name,'-')||match_status, ',' ORDER BY flow_id)) FROM lab.gtpc_netflow_stitched_$1"; }

step "0. Reset inputs and drop existing outputs"
make -s seed >/dev/null
for p in $(SQLQ "SELECT inhrelid::regclass FROM pg_inherits WHERE inhparent='lab.gtpc_netflow_stitched'::regclass"); do SQL "DROP TABLE $p" >/dev/null; done

step "1. Run batch 2026-01-01 01:00 (partition $H1)"
$AF dags backfill $DAG -s 2026-01-01T01:00:00 -e 2026-01-01T01:00:00 --reset-dagruns -y >/dev/null 2>&1
BEFORE=$(sig $H1); echo "hour 01: $BEFORE"

step "2. Run batch 2026-01-01 02:00 (partition $H2)"
$AF dags backfill $DAG -s 2026-01-01T02:00:00 -e 2026-01-01T02:00:00 --reset-dagruns -y >/dev/null 2>&1
OTHER=$(sig $H2); echo "hour 02: $OTHER"

step "3. RE-RUN batch 2026-01-01 01:00 (same {{ execution_date }})"
$AF dags backfill $DAG -s 2026-01-01T01:00:00 -e 2026-01-01T01:00:00 --reset-dagruns -y >/dev/null 2>&1
AFTER=$(sig $H1); echo "hour 01: $AFTER"

step "4. Verdict"
[ "$BEFORE" = "$AFTER" ] && echo "PASS idempotent: re-run of hour 01 gave identical rows" || { echo "FAIL hour 01 changed"; exit 1; }
[ "$OTHER" = "$(sig $H2)" ] && echo "PASS isolation : hour 02 partition untouched by the re-run" || { echo "FAIL hour 02 changed"; exit 1; }
