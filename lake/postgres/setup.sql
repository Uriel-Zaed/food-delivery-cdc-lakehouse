-- Iceberg catalog database, next to the app database in the same Postgres. Idempotent.
-- Run as the database owner: `make lake-setup` (called by `make lake-up`).
--
-- Why a separate database and role: the catalog is infrastructure, not app data. The REST
-- catalog can create its own tables in its own database, and cannot read or change the app.
-- Debezium captures only the `app` schema of the app database, so catalog writes are not CDC'd.
\set ON_ERROR_STOP on

SELECT 'CREATE ROLE iceberg WITH LOGIN'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'iceberg') \gexec
ALTER ROLE iceberg WITH LOGIN PASSWORD :'iceberg_password';

SELECT 'CREATE DATABASE iceberg_catalog OWNER iceberg'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'iceberg_catalog') \gexec
REVOKE ALL ON DATABASE iceberg_catalog FROM PUBLIC;
GRANT CONNECT ON DATABASE iceberg_catalog TO iceberg;

\echo 'Lake setup done: role iceberg, database iceberg_catalog'
