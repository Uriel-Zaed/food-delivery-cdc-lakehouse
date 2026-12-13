# Data model and event catalog

The app database (`app` schema in Postgres) stores **current state only**, like most production
OLTP systems. It has no history or audit tables. Every past state of a row lives only in the
write-ahead log (WAL), and CDC (Phase 2) is how we recover it. That is the core idea of the project.

## ERD

```mermaid
erDiagram
    zones ||--o{ customers : "lives in"
    zones ||--o{ restaurants : "located in"
    zones ||--o{ couriers : "home zone"
    restaurants ||--o{ menu_items : offers
    restaurants ||--o{ orders : receives
    customers |o--o{ orders : "places (SET NULL on delete)"
    couriers |o--o{ orders : delivers
    couriers ||--|| courier_locations : "current position"
    orders ||--|{ order_items : contains
    menu_items |o--o{ order_items : "ordered as (SET NULL on delete)"

    orders {
        bigint order_id PK
        bigint customer_id FK "nullable: GDPR delete"
        bigint restaurant_id FK
        bigint courier_id FK "set at assignment"
        text status "placed|accepted|picked_up|delivered|cancelled"
        int subtotal_cents
        int delivery_fee_cents
        int tip_cents
        timestamptz placed_at "event time"
        timestamptz accepted_at
        timestamptz picked_up_at
        timestamptz delivered_at
        timestamptz cancelled_at
        text cancel_reason
        timestamptz updated_at "system time (trigger)"
    }
    order_items {
        bigint order_item_id PK
        bigint order_id FK
        bigint menu_item_id FK "nullable"
        text item_name "copied at order time"
        int quantity
        int unit_price_cents "copied at order time"
    }
    menu_items {
        bigint menu_item_id PK
        bigint restaurant_id FK
        text name
        int price_cents "changes: SCD2 later"
        bool is_available
    }
    customers {
        bigint customer_id PK
        text email UK
        int zone_id FK "changes: SCD2 later"
    }
    couriers {
        bigint courier_id PK
        text vehicle_type
        text status "offline|idle|to_pickup|to_dropoff"
    }
    courier_locations {
        bigint courier_id PK
        float lat
        float lon
        timestamptz recorded_at
    }
```

## Design choices worth knowing

| Choice | Why |
|---|---|
| **Two kinds of time.** Business timestamps (`placed_at`, `delivered_at`…) are written by the app. `updated_at` is set by a trigger from the DB clock. | Event time vs processing time. Streaming windows use event time; freshness checks use system time. A late-synced delivery has an old `delivered_at` but a new `updated_at`. |
| **CHECK constraints** on statuses, amounts and lifecycle consistency (e.g. `status='delivered'` ⇔ `delivered_at IS NOT NULL`). | The cheapest data contract is the one the source enforces. Bad states never get in. |
| **`order_items` copies `item_name` and `unit_price_cents`.** | Menus change. The line must keep the price the customer paid. Downstream we can still join to the right SCD2 version of the dish. |
| **`ON DELETE SET NULL`** for `orders.customer_id` and `order_items.menu_item_id`. | A GDPR deletion removes the person, not the financial record. Note: this makes one DELETE cause UPDATEs on other tables, and CDC sees both. |
| **`REPLICA IDENTITY FULL`** on `customers`, `menu_items`, `orders`, `order_items`. | By default, UPDATE/DELETE WAL records carry only the primary key of the old row. FULL writes the whole old row, so a CDC delete event says *what* was deleted, and updates carry a complete before-image. The cost is more WAL, so it is only on tables that need it. |
| **`courier_locations` is one row per courier, overwritten.** | The highest-volume change in the app. Downstream it is the "keep only the latest version per key" (dedup) test case. |
| **Partial index** `orders_active_idx WHERE status IN (...)`. | The app only looks up in-flight orders. The index stays small however many delivered orders pile up. |
| **Forward-only, checksummed migrations** (`app_db/migrations`). | An applied migration never changes. Schema changes become a new file, which is also what Phase 2's schema-evolution demo uses. |
| **Migration 002 adds `orders.promo_code` (nullable, no default).** | The model additive change: no table rewrite, old rows untouched, and a CDC schema that stays compatible in both directions. The simulator uses the column only once it exists. |

## Event catalog: what the simulator writes

| Actor | Event | SQL | Rate (default) |
|---|---|---|---|
| Orders | order placed | INSERT `orders` + 1–4 INSERT `order_items` | Poisson, 4/min at peak × daily curve |
| | restaurant accepts | UPDATE `orders` (status, accepted_at) | 1–4 min after placed |
| | courier assigned | UPDATE `orders.courier_id`, UPDATE `couriers.status` | nearest idle courier, retried every minute |
| | picked up | UPDATE `orders`, UPDATE `couriers` | 5–15 min after accepted |
| | delivered | UPDATE `orders`, UPDATE `couriers`, UPSERT location | 5–20 min after pickup |
| | cancelled | UPDATE `orders` (status, cancelled_at, cancel_reason) | ~5% customer, ~5% rejected, ~3% after accept, ~1% failed delivery, or no courier within 30 min |
| | cart edited | UPDATE `orders.subtotal`, **DELETE** `order_items`, sometimes INSERT | 10% of multi-item orders, before acceptance |
| Couriers | shift start / end | UPDATE `couriers.status` | 2–6 h on, 0.5–3 h off |
| | location ping | UPSERT `courier_locations` | every 30 s while moving |
| Menus | price change | UPDATE `menu_items.price_cents` | 40 menu events/h (60% of them) |
| | availability toggle | UPDATE `menu_items.is_available` | 25% |
| | new dish | INSERT `menu_items` | 8% |
| | dish removed | **DELETE** `menu_items` (→ UPDATE `order_items` via SET NULL) | 7% |
| Customers | sign-up | INSERT `customers` | 20/h |
| | moved zone | UPDATE `customers.zone_id` | 10/h |
| | account deleted | **DELETE** `customers` (→ UPDATE `orders` via SET NULL) | 4/h |
| Restaurants | open / close | UPDATE `restaurants.is_open` | 10 events/h (70%) |
| | rating drift | UPDATE `restaurants.rating` | 30% |

### Chaos knobs (for later phases)
- `SIM_LATE_SYNC_PCT`: the "delivered" write lands 2–20 min late but keeps the true `delivered_at`. That is **late data** for the streaming watermark.
- `SIM_POISON_PCT`: a tip of 50× the subtotal. It passes the DB constraints but breaks a business rule, so the **data contract** must catch it and route it to the DLQ.
- `SIM_BURST_MULTIPLIER`: a traffic spike. Couriers run out, `no_courier` cancellations rise, and consumer lag should alert.
- `SIM_PROMO_CODE_PCT`: share of orders with a promo code, once migration `002` added the column (the schema-evolution demo).

## Invariants (tested)
`simulator/tests/integration/test_simulation_invariants.py` runs the simulator against real
Postgres and checks, with SQL, that:
lifecycle timestamps are in order · delivered orders went through every step with a courier ·
every order has at least one line · subtotal = sum of lines · no courier works two orders ·
every busy courier has an active order. These same rules become dbt tests in Phase 4.

## Change topics (Phase 2)
Every table in the `app` schema becomes a topic `cdc.app.<table>` with 3 partitions, keyed by
primary key, holding Avro-encoded Debezium envelopes. The fields and guarantees per dataset are
in the [data contracts](../contracts/README.md).
