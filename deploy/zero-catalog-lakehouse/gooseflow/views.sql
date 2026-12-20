CREATE VIEW curated.default.regional_revenue_view AS
SELECT region, tier, paid_orders, revenue_cents FROM curated.default.regional_revenue;
