CREATE FLOW TABLE curated.default.clean_orders
  FRESHNESS = '5 seconds'
AS SELECT * FROM raw.public.orders WHERE status = 'paid';

CREATE FLOW TABLE curated.default.regional_revenue
  FRESHNESS = '5 seconds'
AS SELECT c.region, c.tier, COUNT(*) AS paid_orders, SUM(o.amount_cents) AS revenue_cents
FROM curated.default.clean_orders AS o
JOIN raw.public.customers AS c ON o.customer_id = c.customer_id
GROUP BY c.region, c.tier;

CREATE VIEW curated.default.regional_revenue_view AS
SELECT region, tier, paid_orders, revenue_cents
FROM curated.default.regional_revenue;
