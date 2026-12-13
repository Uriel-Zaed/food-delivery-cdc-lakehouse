-- 001: initial schema for the food delivery app.
--
-- Design notes (see docs/data-model.md for the full story):
-- * The app keeps CURRENT STATE only. There are no history tables: the change history
--   is recovered downstream from the WAL with CDC (Phase 2). That is the point of the project.
-- * Business timestamps (placed_at, delivered_at, ...) are EVENT TIME, written by the app.
--   updated_at is SYSTEM TIME, set by a trigger from the database clock. Keeping both lets us
--   talk about event time vs processing time in the streaming phase.
-- * CHECK constraints are the first, cheapest data contract: bad data never gets in.

CREATE SCHEMA IF NOT EXISTS app;

CREATE OR REPLACE FUNCTION app.set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

-- ---------------------------------------------------------------------------
-- Reference data
-- ---------------------------------------------------------------------------
CREATE TABLE app.zones (
    zone_id     integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        text NOT NULL UNIQUE,
    city        text NOT NULL,
    center_lat  double precision NOT NULL,
    center_lon  double precision NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE app.customers (
    customer_id  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    full_name    text NOT NULL,
    email        text NOT NULL UNIQUE,
    phone        text,
    zone_id      integer NOT NULL REFERENCES app.zones (zone_id),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE app.restaurants (
    restaurant_id  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name           text NOT NULL,
    cuisine        text NOT NULL,
    zone_id        integer NOT NULL REFERENCES app.zones (zone_id),
    lat            double precision NOT NULL,
    lon            double precision NOT NULL,
    rating         numeric(2, 1) NOT NULL CHECK (rating BETWEEN 1.0 AND 5.0),
    is_open        boolean NOT NULL DEFAULT true,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE app.menu_items (
    menu_item_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    restaurant_id  bigint NOT NULL REFERENCES app.restaurants (restaurant_id) ON DELETE CASCADE,
    name           text NOT NULL,
    category       text NOT NULL,
    price_cents    integer NOT NULL CHECK (price_cents > 0),
    is_available   boolean NOT NULL DEFAULT true,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX menu_items_restaurant_idx ON app.menu_items (restaurant_id);

CREATE TABLE app.couriers (
    courier_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    full_name     text NOT NULL,
    vehicle_type  text NOT NULL CHECK (vehicle_type IN ('bicycle', 'scooter', 'car')),
    zone_id       integer NOT NULL REFERENCES app.zones (zone_id),
    status        text NOT NULL DEFAULT 'offline'
                  CHECK (status IN ('offline', 'idle', 'to_pickup', 'to_dropoff')),
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

-- One row per courier, overwritten many times a minute. Downstream this is the
-- "last write wins" / deduplication test case.
CREATE TABLE app.courier_locations (
    courier_id   bigint PRIMARY KEY REFERENCES app.couriers (courier_id) ON DELETE CASCADE,
    lat          double precision NOT NULL,
    lon          double precision NOT NULL,
    recorded_at  timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Transactions
-- ---------------------------------------------------------------------------
CREATE TABLE app.orders (
    order_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- ON DELETE SET NULL: a GDPR account deletion removes the person but keeps the
    -- order, because orders are financial records.
    customer_id         bigint REFERENCES app.customers (customer_id) ON DELETE SET NULL,
    restaurant_id       bigint NOT NULL REFERENCES app.restaurants (restaurant_id),
    courier_id          bigint REFERENCES app.couriers (courier_id),
    status              text NOT NULL DEFAULT 'placed'
                        CHECK (status IN ('placed', 'accepted', 'picked_up', 'delivered', 'cancelled')),
    subtotal_cents      integer NOT NULL CHECK (subtotal_cents >= 0),
    delivery_fee_cents  integer NOT NULL CHECK (delivery_fee_cents >= 0),
    tip_cents           integer NOT NULL DEFAULT 0 CHECK (tip_cents >= 0),
    delivery_lat        double precision NOT NULL,
    delivery_lon        double precision NOT NULL,
    placed_at           timestamptz NOT NULL,
    accepted_at         timestamptz,
    picked_up_at        timestamptz,
    delivered_at        timestamptz,
    cancelled_at        timestamptz,
    cancel_reason       text CHECK (cancel_reason IN (
                            'customer_cancelled', 'restaurant_rejected', 'restaurant_cancelled',
                            'no_courier', 'delivery_failed')),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    -- The lifecycle timestamps must agree with the status.
    CONSTRAINT orders_cancel_consistent CHECK (
        (status = 'cancelled') = (cancelled_at IS NOT NULL AND cancel_reason IS NOT NULL)),
    CONSTRAINT orders_delivered_consistent CHECK (
        (status = 'delivered') = (delivered_at IS NOT NULL)),
    CONSTRAINT orders_courier_before_pickup CHECK (
        picked_up_at IS NULL OR courier_id IS NOT NULL)
);
CREATE INDEX orders_customer_idx   ON app.orders (customer_id);
CREATE INDEX orders_restaurant_idx ON app.orders (restaurant_id);
CREATE INDEX orders_courier_idx    ON app.orders (courier_id);
-- Partial index: the app only ever looks up orders that are still in flight.
CREATE INDEX orders_active_idx ON app.orders (status) WHERE status IN ('placed', 'accepted', 'picked_up');

CREATE TABLE app.order_items (
    order_item_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id          bigint NOT NULL REFERENCES app.orders (order_id) ON DELETE CASCADE,
    -- A dish can be removed from the menu later; the order line keeps its own copy of
    -- name and price, so it stays correct after the menu changes.
    menu_item_id      bigint REFERENCES app.menu_items (menu_item_id) ON DELETE SET NULL,
    item_name         text NOT NULL,
    quantity          integer NOT NULL CHECK (quantity > 0),
    unit_price_cents  integer NOT NULL CHECK (unit_price_cents >= 0),
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX order_items_order_idx ON app.order_items (order_id);
CREATE INDEX order_items_menu_item_idx ON app.order_items (menu_item_id);

-- ---------------------------------------------------------------------------
-- updated_at triggers (system time comes from the database, never from the app)
-- ---------------------------------------------------------------------------
CREATE TRIGGER customers_updated_at   BEFORE UPDATE ON app.customers   FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();
CREATE TRIGGER restaurants_updated_at BEFORE UPDATE ON app.restaurants FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();
CREATE TRIGGER menu_items_updated_at  BEFORE UPDATE ON app.menu_items  FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();
CREATE TRIGGER couriers_updated_at    BEFORE UPDATE ON app.couriers    FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();
CREATE TRIGGER courier_locations_updated_at BEFORE UPDATE ON app.courier_locations FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();
CREATE TRIGGER orders_updated_at      BEFORE UPDATE ON app.orders      FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();
CREATE TRIGGER order_items_updated_at BEFORE UPDATE ON app.order_items FOR EACH ROW EXECUTE FUNCTION app.set_updated_at();

-- ---------------------------------------------------------------------------
-- REPLICA IDENTITY FULL: on UPDATE and DELETE, write the whole old row to the WAL,
-- not only the primary key. Without it, a CDC delete event says "row 42 was deleted"
-- but not what row 42 was. We pay for it with more WAL, so it is only on the tables
-- that get deletes or whose before-image we need for SCD2.
-- ---------------------------------------------------------------------------
ALTER TABLE app.customers   REPLICA IDENTITY FULL;
ALTER TABLE app.menu_items  REPLICA IDENTITY FULL;
ALTER TABLE app.orders      REPLICA IDENTITY FULL;
ALTER TABLE app.order_items REPLICA IDENTITY FULL;
