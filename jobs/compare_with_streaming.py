"""
compare_with_streaming.py -- do two independent implementations agree?

    spark-submit /home/jovyan/work/jobs/compare_with_streaming.py \
        --streaming-report evidence/baseline/<stamp>_streaming_history_report.csv

The promotion table is computed twice, by separate code:
    * the Spark pipeline (curated tables -> marts.promo_performance), and
    * baseline/streaming_promo_report.py, which reads the raw exports itself
      with pyarrow and pandas on the 2 GB laptop.
They share only the business rules in settings.py. This joins the two
promotion by promotion and reports where they differ, so an error in either
would show. Result: evidence/analysis/streaming_vs_spark.csv plus a summary
in the run log.
"""

import argparse
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.types import StructField
from pyspark.sql.types import StructType

import settings
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

EVIDENCE_FILE = Path(settings.WORK_ROOT) / "evidence" / "analysis" / "streaming_vs_spark.csv"
COUNT_METRICS = ("views", "cart_adds", "purchases", "orders")
# The two compute money differently (decimal in Spark, floating point in the
# streaming script), so revenue may differ by rounding: one cedi is allowed.
MONEY_TOLERANCE_GHS = 1.0


def read_streaming(spark, path):
    """The streaming script's CSV, read with an explicit schema (all text), then typed."""
    with open(path, encoding="utf-8") as handle:
        header = handle.readline().strip().split(",")
    text_schema = StructType([StructField(name, StringType()) for name in header])
    raw = spark.read.schema(text_schema).option("header", True).csv(path)
    counts = [F.col(metric).cast("double").alias(f"{metric}_streaming")
              for metric in COUNT_METRICS]
    return raw.select("promo_code", *counts,
                      F.col("net_revenue_ghs").cast("double").alias("net_streaming"))


def compare(spark, streaming_path):
    spark_counts = [F.col(metric).cast("double").alias(f"{metric}_spark")
                    for metric in COUNT_METRICS]
    spark_side = spark.table(settings.PROMO_PERFORMANCE_TABLE).select(
        "promo_code", *spark_counts, F.col("net_revenue_ghs").cast("double").alias("net_spark"))
    joined = spark_side.join(read_streaming(spark, streaming_path), "promo_code", "full")
    differs = None
    for metric in COUNT_METRICS:
        test = ~F.col(f"{metric}_spark").eqNullSafe(F.col(f"{metric}_streaming"))
        differs = test if differs is None else (differs | test)
    differs = differs | (F.abs(F.col("net_spark") - F.col("net_streaming"))
                         > MONEY_TOLERANCE_GHS)
    result = joined.withColumn("differs", differs).orderBy("promo_code")
    rows = result.toPandas()
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    rows.to_csv(EVIDENCE_FILE, index=False)
    return {"promotions": len(rows), "promotions_that_differ": int(rows["differs"].sum()),
            "total_orders_spark": float(rows["orders_spark"].sum()),
            "total_orders_streaming": float(rows["orders_streaming"].sum()),
            "total_net_spark": round(float(rows["net_spark"].sum()), 2),
            "total_net_streaming": round(float(rows["net_streaming"].sum()), 2)}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Compare the two promotion tables.")
    parser.add_argument("--streaming-report", required=True,
                        help="path under the repository, e.g. evidence/baseline/..._report.csv")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("compare-streaming")
    run_log = RunLog(run_id, {"job": "compare_with_streaming",
                              "streaming_report": args.streaming_report}, quiet=args.quiet)
    spark = None
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}")
        run_stage(run_log, "compare", compare, spark,
                  str(Path(settings.WORK_ROOT) / args.streaming_report))
    except Exception:
        run_log.finish("failed")
        raise
    finally:
        if spark is not None:
            spark.stop()      # release the driver's memory and the UI port
    run_log.finish("succeeded")
    return run_log.record


if __name__ == "__main__":
    run(parse_args())
