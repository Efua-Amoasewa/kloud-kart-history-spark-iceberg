-- Rest-of-day check: on each flash sale's day, the promoted category's net
-- revenue OUTSIDE the sale's hours, against the same hours on the ordinary
-- days the promotion's baseline uses (same weekday, 1-4 weeks either side,
-- no promotion running). If sales were only pulled forward from the rest of
-- the day, the rest of the day would be below normal.
WITH flash AS (
  SELECT promo_code, category, starts_at, ends_at FROM lake.curated.promotions
  WHERE promo_code NOT LIKE 'BLACKFRI%'),
offsets AS (SELECT explode(array(-4,-3,-2,-1,0,1,2,3,4)) AS week),
candidate AS (
  SELECT f.promo_code, f.category, o.week,
         date(f.starts_at) + o.week * 7 AS day,
         f.starts_at + make_interval(0,0,0,o.week*7,0,0,0) AS w_start,
         f.ends_at + make_interval(0,0,0,o.week*7,0,0,0) AS w_end
  FROM flash f CROSS JOIN offsets o),
clean AS (
  SELECT c.* FROM candidate c
  WHERE c.week = 0 OR NOT EXISTS (
    SELECT 1 FROM lake.curated.promotions p
    WHERE date(p.starts_at) <= c.day AND date(p.ends_at - INTERVAL 1 SECOND) >= c.day)),
rest AS (
  SELECT c.promo_code, c.week, SUM(h.net_revenue_ghs) AS rest_of_day_net, SUM(h.orders) AS rest_of_day_orders
  FROM clean c JOIN lake.marts.hourly_activity h
    ON h.category = c.category AND date(h.hour_ts) = c.day
   AND NOT (h.hour_ts >= c.w_start AND h.hour_ts < c.w_end)
  GROUP BY c.promo_code, c.week)
SELECT 'rest_of_day' AS measure,
       ROUND(SUM(CASE WHEN week = 0 THEN rest_of_day_net END)) AS promo_days,
       ROUND(SUM(CASE WHEN week = 0 THEN NULL END)) AS unused,
       COUNT(DISTINCT promo_code) AS promotions
FROM rest
UNION ALL
SELECT 'rest_of_day_baseline_median_sum', ROUND(SUM(med)), NULL, COUNT(*)
FROM (SELECT promo_code, percentile(rest_of_day_net, 0.5) AS med FROM rest WHERE week <> 0 GROUP BY promo_code);

-- Discount and net revenue in promotion windows going to the one bulk account.
SELECT ROUND(SUM(l.discount_ghs)) AS window_discount_all,
       ROUND(SUM(CASE WHEN l.customer_id = 100001 THEN l.discount_ghs ELSE 0 END)) AS window_discount_bulk,
       ROUND(SUM(l.net_revenue_ghs)) AS window_net_all,
       ROUND(SUM(CASE WHEN l.customer_id = 100001 THEN l.net_revenue_ghs ELSE 0 END)) AS window_net_bulk
FROM lake.curated.promotions p JOIN lake.curated.order_lines l
  ON (p.category = 'ALL' OR l.category = p.category)
 AND l.order_ts >= p.starts_at AND l.order_ts < p.ends_at
WHERE l.status IN ('delivered', 'pending');
