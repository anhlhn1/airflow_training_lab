#!/bin/bash
# Shared deployment helpers - source this from every ops/<folder>/deploy_<dag>.sh (same idea as the production ops/utils.sh).
#
# Inputs (all optional, exported by the Makefile):
#   DRYRUN=true|false        print the commands instead of running them
#   ENV=local                lab environment name (informational)
#   AIRFLOW_SERVICE          compose service that has the airflow CLI   (default: airflow-scheduler)
#   DAGS_DEPLOY_DIR          folder Airflow reads DAGs from             (default: <lab>/deployed/dags)
#   PARSE_TIMEOUT            seconds to wait for the scheduler to parse (default: 120)
set -euo pipefail

OPS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LAB_DIR="$(dirname "$OPS_DIR")"
ENV="${ENV:-local}"
DRYRUN="${DRYRUN:-false}"
COMPOSE_FILE="${COMPOSE_FILE:-$LAB_DIR/docker-compose.yml}"
AIRFLOW_SERVICE="${AIRFLOW_SERVICE:-airflow-scheduler}"
DAGS_DEPLOY_DIR="${DAGS_DEPLOY_DIR:-$LAB_DIR/deployed/dags}"
PARSE_TIMEOUT="${PARSE_TIMEOUT:-120}"
AIRFLOW="docker compose -f $COMPOSE_FILE exec -T $AIRFLOW_SERVICE airflow"

echo_step() { printf '== %s\n' "$*"; }
echo_done() { echo_step "Done: ${DAG_NAME:-deploy}"; }

run() {
  if [ "$DRYRUN" = "true" ]; then echo "[dryrun] $*"; else echo "+ $*"; eval "$@"; fi
}

dag_is_deployed() { $AIRFLOW dags list -o plain 2>/dev/null | awk '{print $1}' | grep -qx "$1"; }

# Step 1 - pause the existing DAG so no new run starts while files are replaced.
pause_existing_dag() {
  local dag="$1"
  if dag_is_deployed "$dag"; then
    echo_step "Step 1: pausing existing DAG $dag"
    run "$AIRFLOW dags pause $dag"
    echo "   Active runs (wait for them to finish before replacing files):"
    $AIRFLOW dags list-runs -d "$dag" --state running -o plain 2>/dev/null || true
  else
    echo_step "Step 1: $dag is not deployed yet - nothing to pause"
  fi
}

# deploy_file <src> <dest relative to DAGS_DEPLOY_DIR>
deploy_file() {
  [ -f "$1" ] || { echo "ERROR: $1 not found"; exit 1; }
  run "mkdir -p $(dirname "$DAGS_DEPLOY_DIR/$2")"
  run "cp $1 $DAGS_DEPLOY_DIR/$2"
}

# deploy_dir <src dir> <dest relative to DAGS_DEPLOY_DIR>  (rsync --delete keeps removed files out)
deploy_dir() {
  [ -d "$1" ] || { echo "ERROR: $1 not found"; exit 1; }
  run "mkdir -p $DAGS_DEPLOY_DIR/$2"
  run "rsync -a --delete $1/ $DAGS_DEPLOY_DIR/$2/"
}

# Steps 3-4 - wait until the scheduler has parsed the new version, then unpause.
wait_and_unpause_dag() {
  local dag="$1"
  if [ "$DRYRUN" = "true" ]; then
    echo "[dryrun] wait for parse, then: airflow dags unpause $dag"
    return
  fi
  echo_step "Step 3: waiting for the scheduler to parse $dag (max ${PARSE_TIMEOUT}s)"
  for _ in $(seq 1 $((PARSE_TIMEOUT / 5))); do
    dag_is_deployed "$dag" && break
    sleep 5
  done
  $AIRFLOW dags list-import-errors 2>/dev/null || true
  echo_step "Step 4: unpausing $dag"
  $AIRFLOW dags unpause "$dag"
}
