-- Gold layer for NHS England A&E. Recreated after every NHS run by pipeline.publish_gold.
CREATE SCHEMA IF NOT EXISTS gold;

DROP VIEW IF EXISTS gold.nhs_ae_performance, gold.nhs_ae_national,
  gold.nhs_ae_trusts_below_target, gold.nhs_ae_outlook;

CREATE VIEW gold.nhs_ae_performance AS SELECT * FROM public.nhs_ae_gold;
COMMENT ON VIEW gold.nhs_ae_performance IS 'One row per trust per month: attendances (booked included), patients over 4 hours, percent within 4 hours, Type 1 figures, admissions, 12-hour waits.';

CREATE VIEW gold.nhs_ae_national AS
SELECT period_start,
       SUM(attendances) AS attendances,
       SUM(over_4h) AS over_4h,
       ROUND(100.0 * (SUM(attendances) - SUM(over_4h)) / NULLIF(SUM(attendances), 0), 1) AS pct_within_4h
FROM public.nhs_ae_gold
GROUP BY period_start;
COMMENT ON VIEW gold.nhs_ae_national IS 'Is the four-hour standard being met? National percent within 4 hours per month (standard 95%, planning target 82% by March 2027).';

CREATE VIEW gold.nhs_ae_trusts_below_target AS
SELECT org_code, org_name, period_start, pct_within_4h,
       82 AS target_pct,
       ROUND((82 - pct_within_4h)::numeric, 1) AS points_below_target
FROM public.nhs_ae_gold
WHERE period_start = (SELECT MAX(period_start) FROM public.nhs_ae_gold)
  AND type1_attendances > 0              -- acute trusts only
  AND pct_within_4h < 82;
COMMENT ON VIEW gold.nhs_ae_trusts_below_target IS 'Which acute trusts are below the 82% target in the latest month, and by how many points.';

CREATE VIEW gold.nhs_ae_outlook AS SELECT * FROM public.nhs_ae_forecast;
COMMENT ON VIEW gold.nhs_ae_outlook IS 'Next three months per acute trust: forecast percent within 4 hours (repeat-last-month baseline), the target, and below_target flag.';