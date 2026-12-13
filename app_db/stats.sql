-- `make stats`: what is the app doing right now?
\pset footer off
\echo
\echo '== Orders by status =='
SELECT status, count(*) AS orders, max(updated_at)::timestamp(0) AS last_change
FROM app.orders
GROUP BY status
ORDER BY array_position(ARRAY['placed', 'accepted', 'picked_up', 'delivered', 'cancelled'], status);

\echo '== Row changes since the database started (pg_stat_user_tables) =='
\echo '   Inserts, updates AND deletes: this is what CDC will capture in Phase 2.'
SELECT relname AS table_name,
       n_live_tup AS live_rows,
       n_tup_ins  AS inserts,
       n_tup_upd  AS updates,
       n_tup_del  AS deletes
FROM pg_stat_user_tables
WHERE schemaname = 'app'
ORDER BY n_tup_ins + n_tup_upd + n_tup_del DESC;

\echo '== Last 5 minutes =='
SELECT count(*) FILTER (WHERE placed_at    > now() - interval '5 minutes') AS placed,
       count(*) FILTER (WHERE delivered_at > now() - interval '5 minutes') AS delivered,
       count(*) FILTER (WHERE cancelled_at > now() - interval '5 minutes') AS cancelled,
       round(avg(extract(epoch FROM delivered_at - placed_at) / 60)
             FILTER (WHERE delivered_at > now() - interval '5 minutes'), 1) AS avg_delivery_min
FROM app.orders;
