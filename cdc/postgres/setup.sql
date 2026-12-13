-- CDC setup for Debezium. Run as the database owner: `make cdc-setup`. Idempotent.
--
-- Why a separate role: the connector only needs to READ the WAL and SELECT tables (for the
-- initial snapshot). It must not be able to change app data or schema. Least privilege.
\set ON_ERROR_STOP on

-- 1. Login role with the REPLICATION attribute (needed to open a logical replication stream).
SELECT 'CREATE ROLE debezium WITH LOGIN REPLICATION'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium') \gexec
ALTER ROLE debezium WITH LOGIN REPLICATION PASSWORD :'dbz_password';
SELECT format('GRANT CONNECT ON DATABASE %I TO debezium', current_database()) \gexec

-- 2. Read access for the initial snapshot, including tables added by future migrations.
GRANT USAGE ON SCHEMA app TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO debezium;

-- 3. Heartbeat table. A replication slot only advances when the connector confirms an LSN,
--    and it only gets LSNs for tables in the publication. If the captured tables go quiet
--    while other tables stay busy, the slot holds WAL forever and the disk fills up.
--    Debezium writes here every few seconds, so there is always something to confirm.
CREATE SCHEMA IF NOT EXISTS cdc;
CREATE TABLE IF NOT EXISTS cdc.heartbeat (
    id       integer PRIMARY KEY,
    beat_at  timestamptz NOT NULL
);
GRANT USAGE ON SCHEMA cdc TO debezium;
GRANT SELECT, INSERT, UPDATE ON cdc.heartbeat TO debezium;

-- 4. Publication: WHICH tables pgoutput streams. Created here by an admin (the connector is
--    not allowed to create it). FOR TABLES IN SCHEMA picks up new app tables automatically.
SELECT 'CREATE PUBLICATION dbz_app FOR TABLES IN SCHEMA app, TABLE cdc.heartbeat'
WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_app') \gexec

\echo 'CDC setup done: role debezium, publication dbz_app, table cdc.heartbeat'
