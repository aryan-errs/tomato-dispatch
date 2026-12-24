-- Users of every role. Restaurants and riders have an extra row in their own table.
CREATE TABLE users (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    role        text NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name        text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE restaurants (
    id   uuid PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    lat  double precision NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng  double precision NOT NULL CHECK (lng BETWEEN -180 AND 180)
);

-- active_load = orders currently assigned and not yet delivered.
-- The CHECK makes over-capacity impossible even if application code has a bug.
CREATE TABLE riders (
    id           uuid PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    capacity     int NOT NULL DEFAULT 2 CHECK (capacity BETWEEN 1 AND 5),
    active_load  int NOT NULL DEFAULT 0,
    online       boolean NOT NULL DEFAULT false,
    last_seen_at timestamptz,
    CHECK (active_load >= 0 AND active_load <= capacity)
);

CREATE TABLE orders (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     uuid NOT NULL REFERENCES users (id),
    restaurant_id   uuid NOT NULL REFERENCES restaurants (id),
    rider_id        uuid REFERENCES riders (id),
    status          text NOT NULL DEFAULT 'PLACED'
                    CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status  text NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'PAID')),
    items           jsonb NOT NULL,
    total           numeric(12, 2) NOT NULL CHECK (total > 0),
    currency        text NOT NULL DEFAULT 'INR',
    dropoff_lat     double precision NOT NULL CHECK (dropoff_lat BETWEEN -90 AND 90),
    dropoff_lng     double precision NOT NULL CHECK (dropoff_lng BETWEEN -180 AND 180),
    cancel_reason   text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    paid_at         timestamptz,
    accepted_at     timestamptz,
    ready_at        timestamptz,
    assigned_at     timestamptz,
    picked_up_at    timestamptz,
    delivered_at    timestamptz,
    cancelled_at    timestamptz,
    -- A rider can only be attached once the order is at least READY.
    CHECK (rider_id IS NULL OR status IN ('READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED'))
);
CREATE INDEX orders_customer_idx ON orders (customer_id, created_at DESC);
CREATE INDEX orders_restaurant_idx ON orders (restaurant_id, created_at DESC);
CREATE INDEX orders_rider_active_idx ON orders (rider_id) WHERE status IN ('READY', 'PICKED_UP');
-- Used by the reconciler: READY orders still waiting for a rider.
CREATE INDEX orders_unassigned_ready_idx ON orders (ready_at) WHERE status = 'READY' AND rider_id IS NULL;

-- Idempotent order creation: one row per (customer, key), written in the same transaction as the order.
CREATE TABLE idempotency_keys (
    customer_id   uuid NOT NULL REFERENCES users (id),
    key           text NOT NULL,
    request_hash  text NOT NULL,
    order_id      uuid NOT NULL REFERENCES orders (id),
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, key)
);

-- Timeline of everything that happened to an order. AI support and delay classification read this.
CREATE TABLE order_events (
    id          bigserial PRIMARY KEY,
    order_id    uuid NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    type        text NOT NULL,
    from_status text,
    to_status   text,
    actor_role  text,
    actor_id    uuid,
    data        jsonb NOT NULL DEFAULT '{}',
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX order_events_order_idx ON order_events (order_id, id);

CREATE TABLE dispatch_offers (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id      uuid NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    rider_id      uuid NOT NULL REFERENCES riders (id),
    status        text NOT NULL DEFAULT 'PENDING'
                  CHECK (status IN ('PENDING', 'ACCEPTED', 'EXPIRED', 'CANCELLED')),
    distance_m    double precision NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL,
    responded_at  timestamptz
);
-- The two guarantees behind "never two riders for one order":
CREATE UNIQUE INDEX dispatch_offers_one_pending_per_order ON dispatch_offers (order_id) WHERE status = 'PENDING';
CREATE UNIQUE INDEX dispatch_offers_one_accepted_per_order ON dispatch_offers (order_id) WHERE status = 'ACCEPTED';
CREATE INDEX dispatch_offers_expiry_idx ON dispatch_offers (expires_at) WHERE status = 'PENDING';
CREATE INDEX dispatch_offers_rider_pending_idx ON dispatch_offers (rider_id) WHERE status = 'PENDING';
CREATE INDEX dispatch_offers_order_idx ON dispatch_offers (order_id);

-- Payment webhook events, keyed by the provider's event id: a replayed event is a no-op.
CREATE TABLE payment_events (
    event_id     text PRIMARY KEY,
    type         text NOT NULL,
    order_id     uuid,
    amount       numeric(12, 2),
    outcome      text NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now()
);
