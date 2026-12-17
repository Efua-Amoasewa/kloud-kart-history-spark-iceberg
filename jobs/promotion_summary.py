"""
promotion_summary.py -- the promotion figures client_memo.md quotes.

    spark-submit /home/jovyan/work/jobs/promotion_summary.py

Run after run_pipeline.py. Reads the promotion mart, the hourly mart and the
curated tables, and writes evidence/analysis/promotion_summary.json:

    flash_sales     every promotion except the Black Fridays: how many, the
                    median ratio of window orders to baseline orders, and the
                    summed extra net revenue and discount
    black_fridays   each Black Friday's order lift against its baseline
    rest_of_day     on each flash sale's day, the promoted category's net
                    revenue outside the sale hours, against the median of the
                    same hours on its ordinary comparison days (same weekday,
                    1-4 weeks either side, no promotion that day, not a
                    cut-over day). If sales were only pulled forward, the rest
                    of the day would be below normal.
    bulk_account    the bulk buyer's share of discount and net revenue inside
                    promotion windows (data_findings.md F-07)

Every figure in the memo's "What I found" section comes from this file.
"""

import argparse
import json
import statistics
from pathlib import Path

import settings
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

EVIDENCE_FILE = Path(settings.WORK_ROOT) / "evidence" / "analysis" / "promotion_summary.json"
PERCENT = 100

FLASH_SALES_SQL = f"""
    SELECT promo_code, orders, baseline_orders, extra_net_revenue_ghs, discount_ghs,
           lift_orders_pct
    FROM {settings.PROMO_PERFORMANCE_TABLE}
"""

# The rest-of-day check, in Spark SQL. {flash_filter} keeps the flash sales;
# the cut-over days and days with any promotion running are never comparison days.
REST_OF_DAY_SQL = """
WITH flash AS (
  SELECT promo_code, category, starts_at, ends_at FROM {promotions}
  WHERE NOT promo_code LIKE '{black_friday}%'),
offsets AS (SELECT explode(sequence(-{weeks}, {weeks})) AS week),
candidate AS (
  SELECT f.promo_code, f.category, o.week,
         date_add(date(f.starts_at), o.week * 7) AS day,
         f.starts_at + make_interval(0, 0, 0, o.week * 7, 0, 0, 0) AS window_start,
         f.ends_at + make_interval(0, 0, 0, o.week * 7, 0, 0, 0) AS window_end
  FROM flash f CROSS JOIN offsets o),
ordinary AS (
  SELECT c.* FROM candidate c
  WHERE c.week = 0
     OR (c.day NOT IN ({cutover_days})
         AND NOT EXISTS (
           SELECT 1 FROM {promotions} p
           WHERE date(p.starts_at) <= c.day
             AND date(p.ends_at - INTERVAL 1 SECOND) >= c.day))),
rest AS (
  SELECT o.promo_code, o.week, SUM(h.net_revenue_ghs) AS rest_of_day_net
  FROM ordinary o JOIN {hourly} h
    ON h.category = o.category AND date(h.hour_ts) = o.day
   AND NOT (h.hour_ts >= o.window_start AND h.hour_ts < o.window_end)
  GROUP BY o.promo_code, o.week)
SELECT
  (SELECT SUM(rest_of_day_net) FROM rest WHERE week = 0) AS sale_days_net,
  (SELECT SUM(median_net) FROM (
     SELECT promo_code, percentile(rest_of_day_net, 0.5) AS median_net
     FROM rest WHERE week <> 0 GROUP BY promo_code)) AS ordinary_days_median_net,
  (SELECT COUNT(DISTINCT promo_code) FROM rest WHERE week = 0) AS promotions
"""

BULK_SQL = """
SELECT SUM(l.discount_ghs) AS window_discount_all,
       SUM(CASE WHEN l.customer_id = {bulk_id} THEN l.discount_ghs ELSE 0 END)
         AS window_discount_bulk,
       SUM(l.net_revenue_ghs) AS window_net_all,
       SUM(CASE WHEN l.customer_id = {bulk_id} THEN l.net_revenue_ghs ELSE 0 END)
         AS window_net_bulk
FROM {promotions} p JOIN {order_lines} l
  ON (p.category = '{all_categories}' OR l.category = p.category)
 AND l.order_ts >= p.starts_at AND l.order_ts < p.ends_at
WHERE l.status IN ({revenue_statuses})
"""


def flash_sales_and_black_fridays(spark):
    """Flash-sale totals and each Black Friday's lift, from the promotion mart."""
    rows = spark.sql(FLASH_SALES_SQL).collect()
    flash = [row for row in rows
             if not row["promo_code"].startswith(settings.BLACK_FRIDAY_PREFIX)]
    ratios = [row["orders"] / row["baseline_orders"] for row in flash
              if row["baseline_orders"]]
    summary = {
        "flash_sales": {
            "count": len(flash),
            "with_a_baseline": len(ratios),
            "more_orders_than_baseline": sum(ratio > 1 for ratio in ratios),
            "median_orders_ratio": round(statistics.median(ratios), 1),
            "extra_net_revenue_ghs": round(sum(row["extra_net_revenue_ghs"] or 0
                                               for row in flash), 2),
            "discount_ghs": round(float(sum(row["discount_ghs"] for row in flash)), 2),
        },
        "black_fridays": {
            row["promo_code"]: {"lift_orders_pct": round(row["lift_orders_pct"], 1),
                                "orders_ratio": round(row["orders"] / row["baseline_orders"],
                                                      2)}
            for row in rows if row["promo_code"].startswith(settings.BLACK_FRIDAY_PREFIX)
        },
    }
    return summary, {"flash_sales": len(flash)}


def rest_of_day(spark):
    """Sale-day net revenue outside the sale hours, against ordinary days."""
    cutover_days = ", ".join(f"DATE '{day}'" for day in settings.CUTOVER_DAYS)
    row = spark.sql(REST_OF_DAY_SQL.format(
        promotions=settings.PROMOTIONS_TABLE, hourly=settings.HOURLY_ACTIVITY_TABLE,
        black_friday=settings.BLACK_FRIDAY_PREFIX, weeks=settings.BASELINE_WEEKS_EACH_SIDE,
        cutover_days=cutover_days)).first()
    sale_days = float(row["sale_days_net"])
    ordinary = float(row["ordinary_days_median_net"])
    result = {"promotions": row["promotions"],
              "sale_days_net_ghs": round(sale_days, 2),
              "ordinary_days_median_net_ghs": round(ordinary, 2),
              "difference_pct": round((sale_days / ordinary - 1) * PERCENT, 1)}
    return result, {"promotions": row["promotions"]}


def bulk_account(spark):
    """The bulk buyer's share of what happened inside promotion windows."""
    statuses = ", ".join(f"'{status}'" for status in settings.REVENUE_STATUSES)
    row = spark.sql(BULK_SQL.format(
        bulk_id=settings.BULK_CUSTOMER_ID, promotions=settings.PROMOTIONS_TABLE,
        order_lines=settings.ORDER_LINES_TABLE, all_categories=settings.ALL_CATEGORIES,
        revenue_statuses=statuses)).first()
    totals = {name: float(row[name]) for name in row.asDict()}
    result = {**{name: round(value, 2) for name, value in totals.items()},
              "discount_share_pct": round(totals["window_discount_bulk"]
                                          / totals["window_discount_all"] * PERCENT, 1),
              "net_revenue_share_pct": round(totals["window_net_bulk"]
                                             / totals["window_net_all"] * PERCENT, 1)}
    return result, {}


def write_summary(summary):
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return {}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="The promotion figures the memo quotes.")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("promotion-summary")
    run_log = RunLog(run_id, {"job": "promotion_summary"}, quiet=args.quiet)
    spark = None
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}")
        summary, _ = run_stage(run_log, "flash_sales_and_black_fridays",
                               flash_sales_and_black_fridays, spark)
        summary["rest_of_day"], _ = run_stage(run_log, "rest_of_day", rest_of_day, spark)
        summary["bulk_account"], _ = run_stage(run_log, "bulk_account", bulk_account, spark)
        summary["run_id"] = run_id
        run_stage(run_log, "write_summary", write_summary, summary)
    except Exception:
        run_log.finish("failed")
        raise
    finally:
        if spark is not None:
            spark.stop()      # release the driver's memory and the UI port
    run_log.finish("succeeded")
    return summary


if __name__ == "__main__":
    run(parse_args())
