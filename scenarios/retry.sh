#!/bin/bash
# Scenario: batch 03:00 fails because GTP-C sessions arrive late -> load them -> "Clear task" -> DAG run recovers.
set -euo pipefail
source "$(dirname "$0")/_common.sh"
# A manual run with logical date 04:00 covers the data interval 03:00-04:00 (batch hour 03).
LD=2026-01-01T04:00:00
RUN=retry_demo_h03

step "0. Reset: inputs WITHOUT the late GTP-C sessions of hour 03"
make -s seed >/dev/null
SQL "DROP TABLE IF EXISTS lab.gtpc_netflow_stitched_2026010103" >/dev/null

step "1. Run batch 03:00 -> validate_inputs fails (auto-retry once after 30s, fails again)"
$AF dags delete-run $DAG -r $RUN -y >/dev/null 2>&1 || true
$AF dags trigger $DAG -e $LD -r $RUN >/dev/null 2>&1
for _ in $(seq 1 40); do
  ST=$($AF dags list-runs -d $DAG -o plain 2>/dev/null | awk -v r=$RUN '$2==r{print $3}')
  [ "$ST" = failed ] && break; sleep 3
done
echo "run state: $ST"
$AF tasks states-for-dag-run $DAG $LD 2>/dev/null | cut -c1-110

step "2. Fix the root cause: the late GTP-C sessions arrive"
make -s seed-late >/dev/null; echo "late sessions loaded"

step "3. RETRY = Clear task (UI: Grid -> task -> Clear; CLI below). Clear the failed task only"
$AF tasks clear $DAG -t validate_inputs -s $LD -e $LD -y -d >/dev/null 2>&1; echo "cleared validate_inputs + downstream"
echo "(alternative: UI -> DAG run -> 'Clear existing tasks' = Clear DAG Run, re-runs the whole batch)"

step "4. Wait for the scheduler to re-run the batch"
for _ in $(seq 1 24); do
  ST=$($AF dags list-runs -d $DAG -o plain 2>/dev/null | awk -v r=$RUN '$2==r{print $3}')
  [ "$ST" = success ] && break; sleep 5
done
echo "run state: $ST"; $AF tasks states-for-dag-run $DAG $LD 2>/dev/null | cut -c1-110

step "5. Verdict"
SQL "SELECT match_status, count(*) FROM lab.gtpc_netflow_stitched_2026010103 GROUP BY 1 ORDER BY 1"
