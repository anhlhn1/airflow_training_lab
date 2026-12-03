# Shared helpers for the guided scenarios (source this file).
cd "$(dirname "${BASH_SOURCE[0]}")/.."
DAG="${DAG:-lab_gtpc_gtpu_stitching}"
AIRFLOW_SERVICE="${AIRFLOW_SERVICE:-airflow-scheduler}"
DB_SERVICE="${DB_SERVICE:-lab-db}"
DB_USER="${DB_USER:-lab}"
DB_NAME="${DB_NAME:-labdw}"
AF="docker compose exec -T $AIRFLOW_SERVICE airflow"
SQL() { docker compose exec -T "$DB_SERVICE" psql -U "$DB_USER" -d "$DB_NAME" -c "$1"; }
SQLQ() { docker compose exec -T "$DB_SERVICE" psql -U "$DB_USER" -d "$DB_NAME" -Atc "$1"; }
step() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; }
