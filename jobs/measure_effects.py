"""
measure_effects.py -- what each data problem would have done to Nana's numbers.

    spark-submit /home/jovyan/work/jobs/measure_effects.py

For data_findings.md's "effect on the client's number". Each function
recomputes promotion figures twice: once as the pipeline does, once as if
one problem had been left in (the recorded clock instead of the corrected
one, the export's discount instead of Finance's, every November copy
instead of the latest). Read-only, against the curated tables, which keep
both versions of every corrected value. Results: evidence/analysis/*.csv
and a summary.json.
"""

import argparse
import json
from pathlib import Path

import settings
from runlog import RunLog, new_run_id, run_stage
from spark_session import build_spark

EVIDENCE_DIR = Path(settings.WORK_ROOT) / "evidence" / "analysis"
BULK_CUSTOMER_ID = 100_001        # the one account found by evidence/diagnosis/*/bulk_buyers.csv
WINDOW_MARGIN_HOURS = 2           # order lines read around each window (the clock error is 1 h)

PROMO_LINES = f"""
    SELECT p.promo_code, p.category AS promo_category, p.starts_at, p.ends_at,
           l.order_id, l.customer_id, l.order_ts, l.order_ts_recorded, l.status,
           l.net_revenue_ghs, l.gross_ghs, l.discount_ghs, l.discount_ghs_recorded,
           l.clock_corrected
    FROM {settings.PROMOTIONS_TABLE} p
    JOIN {settings.ORDER_LINES_TABLE} l
      ON (p.category = 'ALL' OR l.category = p.category)
     AND l.order_ts_recorded >= p.starts_at - INTERVAL {WINDOW_MARGIN_HOURS} HOURS
     AND l.order_ts_recorded <  p.ends_at + INTERVAL {WINDOW_MARGIN_HOURS} HOURS
"""


def in_window(column):
    return f"{column} >= starts_at AND {column} < ends_at"


def clock_error_effect(spark):
    """Orders and net revenue per promotion with the corrected and the recorded clock."""
    spark.sql(PROMO_LINES).createOrReplaceTempView("promo_lines")
    return spark.sql(f"""
        SELECT promo_code, starts_at,
               COUNT(DISTINCT CASE WHEN {in_window('order_ts')} THEN order_id END) AS orders_corrected,
               COUNT(DISTINCT CASE WHEN {in_window('order_ts_recorded')} THEN order_id END)
                   AS orders_recorded_clock,
               SUM(CASE WHEN {in_window('order_ts')} THEN net_revenue_ghs END) AS net_corrected,
               SUM(CASE WHEN {in_window('order_ts_recorded')} THEN net_revenue_ghs END)
                   AS net_recorded_clock
        FROM promo_lines WHERE status IN ('delivered', 'pending')
        GROUP BY promo_code, starts_at
        HAVING SUM(CASE WHEN clock_corrected THEN 1 ELSE 0 END) > 0
        ORDER BY starts_at
    """)


def correction_effect(spark):
    """Which promotion Finance's corrections belong to and how much discount they add."""
    return spark.sql(f"""
        SELECT promo_code, COUNT(*) AS corrected_lines,
               SUM(discount_ghs - discount_ghs_recorded) AS extra_discount_ghs,
               MIN(order_ts) AS first_order, MAX(order_ts) AS last_order,
               COUNT(DISTINCT channel) AS channels, MIN(channel) AS channel
        FROM {settings.ORDER_LINES_TABLE}
        WHERE discount_ghs <> discount_ghs_recorded
        GROUP BY promo_code
    """)


def bulk_buyer_effect(spark):
    """Each promotion's net revenue with and without the one bulk-buying account."""
    return spark.sql(f"""
        SELECT promo_code, starts_at,
               SUM(net_revenue_ghs) AS net_all,
               SUM(CASE WHEN customer_id = {BULK_CUSTOMER_ID} THEN net_revenue_ghs ELSE 0 END)
                   AS net_bulk_account
        FROM promo_lines
        WHERE status IN ('delivered', 'pending') AND {in_window('order_ts')}
        GROUP BY promo_code, starts_at ORDER BY starts_at
    """)


def status_effect(spark):
    """Window revenue counting only delivered, delivered+pending, and also returned lines."""
    return spark.sql(f"""
        SELECT promo_code, starts_at,
               SUM(CASE WHEN status = 'delivered' THEN net_revenue_ghs ELSE 0 END) AS net_delivered,
               SUM(CASE WHEN status = 'pending' THEN net_revenue_ghs ELSE 0 END) AS net_pending,
               SUM(CASE WHEN status = 'returned' THEN net_revenue_ghs ELSE 0 END) AS net_returned
        FROM promo_lines WHERE {in_window('order_ts')}
        GROUP BY promo_code, starts_at ORDER BY starts_at
    """)


def vocabulary_effect(spark):
    """Promotions after the cut-over, where the old event names no longer appear."""
    return spark.sql(f"""
        SELECT promo_code, starts_at, views, cart_adds, purchases
        FROM {settings.PROMO_PERFORMANCE_TABLE}
        WHERE starts_at >= TIMESTAMP '2025-07-14' ORDER BY starts_at
    """)


def reexport_effect(spark):
    """Black Friday 2025 as the pipeline counts it (the re-export would add a second copy)."""
    return spark.sql(f"""
        SELECT promo_code, starts_at, ends_at, orders, net_revenue_ghs
        FROM {settings.PROMO_PERFORMANCE_TABLE} WHERE promo_code = 'BLACKFRI25'
    """)


def resend_effect(spark):
    """Promotions overlapping the re-sent days (9-13 February 2026)."""
    return spark.sql(f"""
        SELECT promo_code, starts_at, ends_at, views, cart_adds, purchases
        FROM {settings.PROMO_PERFORMANCE_TABLE}
        WHERE starts_at < TIMESTAMP '2026-02-14' AND ends_at > TIMESTAMP '2026-02-09'
    """)


CHECKS = [clock_error_effect, correction_effect, bulk_buyer_effect, status_effect,
          vocabulary_effect, reexport_effect, resend_effect]


def save(check, spark):
    rows = check(spark).toPandas()
    rows.to_csv(EVIDENCE_DIR / f"{check.__name__}.csv", index=False)
    return {"rows": len(rows)}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Effects of each data problem on promotions.")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("effects")
    run_log = RunLog(run_id, {"job": "measure_effects"}, quiet=args.quiet)
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}")
        for check in CHECKS:
            run_stage(run_log, check.__name__, save, check, spark)
    except Exception:
        run_log.finish("failed")
        raise
    (EVIDENCE_DIR / "summary.json").write_text(json.dumps({"run_id": run_id}, indent=2),
                                               encoding="utf-8")
    run_log.finish("succeeded")
    return run_log.record


if __name__ == "__main__":
    run(parse_args())
