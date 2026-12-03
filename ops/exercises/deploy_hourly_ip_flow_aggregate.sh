#!/bin/bash
# Deploy DAG hourly_ip_flow_aggregate (Exercise 1): pause existing -> copy DAG + SQL -> wait for parse -> unpause.
# Usage: make deploy dag=hourly_ip_flow_aggregate [dryrun=true]
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
. "$(dirname "$SCRIPT_DIR")/common.sh"

# Change these 2 variables to match your DAG configuration
DAG_NAME="hourly_ip_flow_aggregate"
SRC_DIR="$LAB_DIR/src/dags"
# end of change

echo_step "Configuration: DAG_NAME=$DAG_NAME SRC_DIR=$SRC_DIR DEST=$DAGS_DEPLOY_DIR ENV=$ENV DRYRUN=$DRYRUN"

pause_existing_dag "$DAG_NAME"

echo_step "Step 2: deploying files"
deploy_file "$SRC_DIR/$DAG_NAME.py" "$DAG_NAME.py"
deploy_dir "$SRC_DIR/sql/$DAG_NAME" "sql/$DAG_NAME"

wait_and_unpause_dag "$DAG_NAME"
echo_done
