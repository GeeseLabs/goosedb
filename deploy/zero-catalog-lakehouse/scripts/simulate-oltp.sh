#!/usr/bin/env bash
# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Sends live INSERT, UPDATE, and DELETE OLTP transactions into PostgreSQL 16
# so Postberg captures them via logical replication and publishes new Iceberg v3
# snapshots with data files + deletion vectors.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-${SCRIPT_DIR}/../docker-compose.yml}"

echo "==> Applying live OLTP changes (INSERT + UPDATE + DELETE) to PostgreSQL 16..."
docker compose -f "$COMPOSE_FILE" exec -T postgres psql -U postgres -d shop -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;

-- 1. Insert a new customer and two new paid orders.
INSERT INTO customers (customer_id, name, region, tier)
VALUES (6, 'Margaret Hamilton', 'eu-central', 'enterprise')
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO orders (order_id, customer_id, status, amount_cents) VALUES
    (1007, 6, 'paid', 32000),
    (1008, 2, 'paid', 27500)
ON CONFLICT (order_id) DO NOTHING;

-- 2. Promote pending order 1005 to paid with updated amount (triggers Iceberg DV/delete + append).
UPDATE orders
SET status = 'paid', amount_cents = 12800
WHERE order_id = 1005;

-- 3. Delete order 1006 (triggers Iceberg position delete / deletion vector).
DELETE FROM orders
WHERE order_id = 1006;

COMMIT;

SELECT
  c.region,
  COUNT(*) AS paid_orders,
  SUM(o.amount_cents) AS paid_cents
FROM orders AS o
JOIN customers AS c ON o.customer_id = c.customer_id
WHERE o.status = 'paid'
GROUP BY c.region
ORDER BY c.region;
SQL

echo "Done. Postberg flushes these changes into Apache Iceberg v3 within ~1 second."
