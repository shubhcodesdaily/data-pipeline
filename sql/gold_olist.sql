-- Gold layer for Olist: documented views an analyst or Power BI can query directly.
-- Recreated after every Olist run by pipeline.publish_gold. Delivered items only, revenue in US dollars.
CREATE SCHEMA IF NOT EXISTS gold;

DROP VIEW IF EXISTS gold.orders, gold.revenue_by_state, gold.fulfilment_status,
  gold.delivery_time_by_state, gold.revenue_by_category, gold.monthly_revenue;

CREATE VIEW gold.orders AS SELECT * FROM public.orders_enriched;
COMMENT ON VIEW gold.orders IS 'One row per order item with delivery days and the US dollar price. All statuses.';

CREATE VIEW gold.revenue_by_state AS
SELECT customer_state,
       COUNT(*) AS items,
       ROUND(SUM(price_usd)::numeric, 2) AS revenue_usd,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_items
FROM public.orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY customer_state;
COMMENT ON VIEW gold.revenue_by_state IS 'Where does revenue come from? Delivered items and USD revenue per customer state.';

CREATE VIEW gold.fulfilment_status AS
SELECT delivery_status,
       COUNT(*) AS items,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM public.orders_enriched
GROUP BY delivery_status;
COMMENT ON VIEW gold.fulfilment_status IS 'How reliably are orders fulfilled? Share of items delivered, in progress or not fulfilled.';

CREATE VIEW gold.delivery_time_by_state AS
SELECT customer_state,
       ROUND(AVG(delivery_days)::numeric, 1) AS avg_days,
       COUNT(*) AS items,
       COUNT(*) >= 500 AS reliable_sample
FROM public.orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY customer_state;
COMMENT ON VIEW gold.delivery_time_by_state IS 'Where do customers wait longest? reliable_sample is false below 500 items: ignore those states.';

CREATE VIEW gold.revenue_by_category AS
SELECT category,
       COUNT(*) AS items,
       ROUND(SUM(price_usd)::numeric, 2) AS revenue_usd,
       ROUND(100.0 * SUM(price_usd)::numeric / SUM(SUM(price_usd)::numeric) OVER (), 1) AS pct_revenue,
       ROUND((SUM(price_usd) / COUNT(*))::numeric, 2) AS avg_per_item
FROM public.orders_enriched
WHERE delivery_status = 'delivered'
GROUP BY category;
COMMENT ON VIEW gold.revenue_by_category IS 'Which categories drive revenue? USD revenue, share of revenue and average price per item.';

CREATE VIEW gold.monthly_revenue AS
WITH monthly AS (
  SELECT DATE_TRUNC('month', purchased_at)::date AS month, SUM(price_usd)::numeric AS revenue
  FROM public.orders_enriched
  WHERE delivery_status = 'delivered'
  GROUP BY 1
), spine AS (  -- one row per month, so LAG never skips a gap
  SELECT generate_series(MIN(month), MAX(month), interval '1 month')::date AS month FROM monthly
)
SELECT s.month,
       ROUND(COALESCE(m.revenue, 0), 2) AS revenue_usd,
       ROUND(100.0 * (COALESCE(m.revenue, 0) - LAG(COALESCE(m.revenue, 0)) OVER (ORDER BY s.month))
             / NULLIF(LAG(COALESCE(m.revenue, 0)) OVER (ORDER BY s.month), 0), 1) AS mom_growth_pct
FROM spine s LEFT JOIN monthly m ON m.month = s.month;
COMMENT ON VIEW gold.monthly_revenue IS 'How did revenue grow? USD revenue per month and growth against the previous month.';