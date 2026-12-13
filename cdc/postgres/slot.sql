-- `make cdc-slot`: is the replication slot keeping up?
-- retained_wal = WAL Postgres must keep on disk because the slot has not confirmed it yet.
-- If it only grows, the connector is down or stuck, and the disk WILL fill up.
\pset footer off
SELECT slot_name,
       active,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))         AS retained_wal,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS not_yet_confirmed,
       wal_status
FROM pg_replication_slots;
SELECT now() - beat_at AS since_last_heartbeat FROM cdc.heartbeat;
