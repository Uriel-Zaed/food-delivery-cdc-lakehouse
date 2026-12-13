-- Monitoring role for postgres_exporter. Run as the database owner: `make observe-up` does it.
-- Idempotent: safe to run again.
--
-- Least privilege: the exporter must be able to READ statistics and the replication-slot view,
-- and nothing else. It gets the built-in `pg_monitor` role (read all pg_stat_* views and
-- settings, no data access), plus SELECT on the one table it needs: the CDC heartbeat.
-- It cannot read app data, cannot write anything, and cannot open a replication stream.
\set ON_ERROR_STOP on

SELECT 'CREATE ROLE monitor WITH LOGIN'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'monitor') \gexec
ALTER ROLE monitor WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION
    CONNECTION LIMIT 3 PASSWORD :'monitor_password';
-- A runaway exporter query must not hold locks or a connection for long.
ALTER ROLE monitor SET statement_timeout = '5s';

SELECT format('GRANT CONNECT ON DATABASE %I TO monitor', current_database()) \gexec
GRANT pg_monitor TO monitor;

-- Seconds since the last Debezium heartbeat. The table is created by `make cdc-setup`;
-- if CDC is not set up yet, skip the grant (run `make observe-up` again after `make cdc-up`).
SELECT 'GRANT USAGE ON SCHEMA cdc TO monitor'
WHERE to_regclass('cdc.heartbeat') IS NOT NULL \gexec
SELECT 'GRANT SELECT ON cdc.heartbeat TO monitor'
WHERE to_regclass('cdc.heartbeat') IS NOT NULL \gexec
SELECT CASE WHEN to_regclass('cdc.heartbeat') IS NULL
            THEN 'WARNING: cdc.heartbeat not found: run `make cdc-up`, then `make observe-up` again'
            ELSE 'Monitoring setup done: role monitor (pg_monitor + SELECT cdc.heartbeat)' END AS result \gset
\echo :result
