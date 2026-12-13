-- 002: promo codes on orders.
--
-- A deliberately ADDITIVE change: a new NULLABLE column with no default.
-- * Old rows are untouched (no table rewrite, instant on large tables).
-- * Debezium emits a new Avro schema version where promo_code is optional with default null,
--   which is compatible in both directions (FULL): old consumers ignore it, new consumers
--   read old events as promo_code = null.
-- The contract (contracts/orders.yaml) gained the field in the same change.
ALTER TABLE app.orders ADD COLUMN promo_code text;
