# Makefile - common entry point for the lab: environment, data, tests and DAG deployment.
#
# DAG deployment follows the same convention as the production repo:
#   every DAG has its own  ops/<folder>/deploy_<dag_id>.sh  (DAG-specific details live ONLY there);
#   shared helpers live in ops/common.sh; this Makefile just finds and runs the scripts.
#
# Deployment usage:
#   make deploy dag=<dag_id> [folder=<folder>] [dryrun=true]   deploy one DAG (folder is auto-detected if omitted)
#   make <folder> [dryrun=true]                                deploy every DAG of ops/<folder>/
#   make all [dryrun=true]                                     deploy every DAG of every folder
#
# Everything environment specific is a variable and can be overridden on the command line,
# e.g.  make psql DB_NAME=other   or   make deploy dag=my_dag ENV=local

ENV ?= local
dryrun ?= false
folder ?=
dag ?=

# ---- environment (docker compose service / database names) ----
COMPOSE ?= docker compose
AIRFLOW_SERVICE ?= airflow-scheduler
DB_SERVICE ?= lab-db
DB_USER ?= lab
DB_NAME ?= labdw
TEST_SERVICE ?= lab-tests

# ---- layout ----
OPS_DIR ?= ops
DAGS_DEPLOY_DIR ?= deployed/dags
SEED_DIR ?= sql/seed
SEED_FILE ?= $(SEED_DIR)/01_seed_dummy_data.sql
SEED_LATE_FILE ?= $(SEED_DIR)/02_late_gtpc_hour03.sql
SCENARIO_DIR ?= scenarios
TEST_DIR ?= tests
EXERCISE_TEST ?= $(TEST_DIR)/integration/test_exercise_ex1.py

# ---- backfill window (used by `make backfill dag=<dag_id>`) ----
START ?= 2026-01-01T00:00:00
END ?= 2026-01-01T02:00:00

FOLDERS := $(notdir $(patsubst %/,%,$(wildcard $(OPS_DIR)/*/)))

PSQL := $(COMPOSE) exec -T $(DB_SERVICE) psql -U $(DB_USER) -d $(DB_NAME) -v ON_ERROR_STOP=1
AIRFLOW := $(COMPOSE) exec -T $(AIRFLOW_SERVICE) airflow
PYTEST := $(COMPOSE) run --rm $(TEST_SERVICE) python -m pytest

# Variables the deploy scripts and scenarios read from the environment
export ENV
export AIRFLOW_SERVICE
export DB_SERVICE
export DB_USER
export DB_NAME
export DAGS_DEPLOY_DIR := $(abspath $(DAGS_DEPLOY_DIR))
export DRYRUN := $(dryrun)

.PHONY: help all deploy $(FOLDERS) up down reset seed seed-late psql backfill \
        test test-unit test-int test-perf test-ex1

help: ## Show this help
	@grep -E '^[a-zA-Z_%-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-24s %s\n",$$1,$$2}'
	@echo "Deploy folders: $(FOLDERS)"

# ---------------- deployment ----------------
deploy: ## Deploy one DAG: make deploy dag=<dag_id> [folder=<folder>] [dryrun=true]
	@[ -n "$(dag)" ] || { echo "Usage: make deploy dag=<dag_id> [folder=<folder>] [dryrun=true]"; exit 1; }
	@script="$(if $(folder),$(OPS_DIR)/$(folder)/deploy_$(dag).sh,$(firstword $(wildcard $(OPS_DIR)/*/deploy_$(dag).sh)))"; \
	[ -f "$$script" ] || { echo "ERROR: no deploy script found for dag=$(dag) (expected $(OPS_DIR)/<folder>/deploy_$(dag).sh)"; exit 1; }; \
	echo "Running $$script (ENV=$(ENV) dryrun=$(dryrun))"; \
	bash "$$script"

$(FOLDERS): ## Deploy every DAG of ops/<folder>/
	@set -e; for script in $(wildcard $(OPS_DIR)/$@/deploy_*.sh); do \
		echo "Running $$script (ENV=$(ENV) dryrun=$(dryrun))"; bash "$$script"; \
	done

all: $(FOLDERS) ## Deploy every DAG of every folder

# ---------------- environment ----------------
up: ## Start Postgres + Airflow (UI http://localhost:8080 admin/admin)
	@mkdir -p $(DAGS_DEPLOY_DIR)
	$(COMPOSE) up -d
	@echo "Waiting for the Airflow scheduler..."; sleep 20; $(COMPOSE) ps

down: ## Stop containers (keep data)
	$(COMPOSE) down

reset: ## Stop containers and DELETE all data/volumes + deployed DAGs
	$(COMPOSE) down -v
	rm -rf $(DAGS_DEPLOY_DIR)/*

# ---------------- data ----------------
seed: ## Load dummy data (resets lab inputs): make seed [SEED_FILE=...]
	$(PSQL) < $(SEED_FILE)

seed-late: ## Load the late GTP-C sessions for hour 03 (retry scenario)
	$(PSQL) < $(SEED_LATE_FILE)

psql: ## Open a psql shell on the lab data warehouse
	$(COMPOSE) exec $(DB_SERVICE) psql -U $(DB_USER) -d $(DB_NAME)

backfill: ## Backfill a DAG: make backfill dag=<dag_id> [START=...] [END=...]
	@[ -n "$(dag)" ] || { echo "Usage: make backfill dag=<dag_id> [START=...] [END=...]"; exit 1; }
	$(AIRFLOW) dags backfill $(dag) -s $(START) -e $(END) --reset-dagruns -y

# ---------------- tests ----------------
test-unit: ## Unit tests (no DB needed)
	$(PYTEST) $(TEST_DIR)/unit -v

test-int: ## Integration tests (needs lab-db up; excludes the exercise tests)
	$(PYTEST) $(TEST_DIR)/integration -v --ignore=$(EXERCISE_TEST)

test-perf: ## Performance test (needs lab-db up)
	$(PYTEST) $(TEST_DIR)/performance -v -s

test-ex1: ## Acceptance tests for Exercise 1 (your files in src/dags)
	$(PYTEST) $(EXERCISE_TEST) -v

test: test-unit test-int test-perf ## All test suites

# ---------------- scenarios ----------------
scenario-%: ## Guided demo: make scenario-<name> runs scenarios/<name>.sh (idempotency, retry)
	bash $(SCENARIO_DIR)/$*.sh
