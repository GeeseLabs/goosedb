-- Seed OLTP schema for the Zero-Catalog Lakehouse Quickstart.
-- PostgreSQL 16 runs with wal_level = logical so Postberg can stream
-- committed inserts, updates, and deletes straight into Apache Iceberg v3.

CREATE TABLE IF NOT EXISTS customers (
    customer_id BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    region TEXT NOT NULL,
    tier TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    order_id BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES customers(customer_id),
    status TEXT NOT NULL,
    amount_cents INTEGER NOT NULL
);

-- Seed initial dimension & fact rows before Postberg starts its consistent backfill.
INSERT INTO customers (customer_id, name, region, tier) VALUES
    (1, 'Ada Lovelace', 'us-east', 'enterprise'),
    (2, 'Grace Hopper', 'us-west', 'enterprise'),
    (3, 'Edsger Dijkstra', 'eu-central', 'growth'),
    (4, 'Barbara Liskov', 'us-east', 'enterprise'),
    (5, 'Ken Thompson', 'ap-northeast', 'starter')
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO orders (order_id, customer_id, status, amount_cents) VALUES
    (1001, 1, 'paid', 24500),
    (1002, 2, 'paid', 18900),
    (1003, 3, 'paid', 9500),
    (1004, 4, 'paid', 41000),
    (1005, 5, 'pending', 7200),
    (1006, 1, 'paid', 15500)
ON CONFLICT (order_id) DO NOTHING;

-- Single logical publication replicated by Postberg (zero Kafka / zero Debezium).
CREATE PUBLICATION postberg_pub FOR TABLE customers, orders;
