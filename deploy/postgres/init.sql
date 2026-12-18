-- One Postgres server, one database + login per service (database-per-service).
-- A service's credentials can only connect to its own database, so services
-- physically cannot read each other's tables. Dev-only passwords.

CREATE ROLE catalog LOGIN PASSWORD 'catalog_dev';
CREATE DATABASE catalog OWNER catalog;
REVOKE ALL ON DATABASE catalog FROM PUBLIC;

CREATE ROLE orchestrator LOGIN PASSWORD 'orchestrator_dev';
CREATE DATABASE orchestrator OWNER orchestrator;
REVOKE ALL ON DATABASE orchestrator FROM PUBLIC;

CREATE ROLE results LOGIN PASSWORD 'results_dev';
CREATE DATABASE results OWNER results;
REVOKE ALL ON DATABASE results FROM PUBLIC;
