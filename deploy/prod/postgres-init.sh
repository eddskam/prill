#!/bin/sh
# Runs once, when the database volume is first created: one database and
# login per service, each able to reach only its own database.
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE ROLE catalog LOGIN PASSWORD '$CATALOG_DB_PASSWORD';
CREATE DATABASE catalog OWNER catalog;
REVOKE ALL ON DATABASE catalog FROM PUBLIC;

CREATE ROLE orchestrator LOGIN PASSWORD '$ORCH_DB_PASSWORD';
CREATE DATABASE orchestrator OWNER orchestrator;
REVOKE ALL ON DATABASE orchestrator FROM PUBLIC;

CREATE ROLE results LOGIN PASSWORD '$RESULTS_DB_PASSWORD';
CREATE DATABASE results OWNER results;
REVOKE ALL ON DATABASE results FROM PUBLIC;
SQL
