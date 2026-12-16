"""
check_month_matches_full.py -- prove a single-month run gives the same result
as the full rebuild, and leaves every other month untouched.

    spark-submit /home/jovyan/work/jobs/check_month_matches_full.py \
        --before <snapshot id of curated.events before the month run> \
        --before-lines <snapshot id of curated.order_lines before it> --month 2026-02

Run it after `run_pipeline.py --month`. It reads both tables at the given
earlier snapshots (time travel) and as they are now, and compares, month by
month, a fingerprint of every row: the row count and the sum of a 64-bit hash
of all the row's values. Equal fingerprints for the reprocessed month mean,
with overwhelming probability (a 64-bit hash; this is a fingerprint, not a
row-by-row diff), the same rows with the same values; equal fingerprints for
every other month mean they were not touched. Columns that legitimately
differ between runs (the source file path is identical, so none today) would
be listed in
IGNORED_COLUMNS. Results go to evidence/equivalence/<run_id>.json.
"""

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

import settings
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

EVIDENCE_DIR = Path(settings.WORK_ROOT) / "evidence" / "equivalence"
IGNORED_COLUMNS = ()
# Written into every result file, so a reader of the JSON alone knows what
# "identical" means here.
COMPARISON_BASIS = ("per-month row count and sum of 64-bit xxhash64 row hashes: a "
                    "fingerprint, not a row-by-row diff")


def fingerprints(frame, time_column):
    """Per month: rows and the sum of a hash of every column (order-independent)."""
    columns = [column for column in frame.columns if column not in IGNORED_COLUMNS]
    # Hash sums can exceed a 64-bit integer, so they are added up as decimals.
    row_hash = F.xxhash64(*columns).cast("decimal(38,0)")
    per_month = (frame.groupBy(F.date_format(time_column, "yyyy-MM").alias("month"))
                 .agg(F.count(F.lit(1)).alias("rows"),
                      F.sum(row_hash).cast("string").alias("fingerprint")))
    result = {}
    for row in per_month.collect():
        result[row["month"]] = (row["rows"], row["fingerprint"])
    return result


def compare(spark, table, time_column, before_snapshot, month):
    """Fingerprints at the earlier snapshot and now, with the verdict per month."""
    before = fingerprints(spark.read.option("versionAsOf", before_snapshot).table(table),
                          time_column)
    after = fingerprints(spark.table(table), time_column)
    months = sorted(set(before) | set(after))
    differing = [period for period in months if before.get(period) != after.get(period)]
    return {"table": table, "before_snapshot": before_snapshot,
            "reprocessed_month": month,
            "reprocessed_month_identical": before.get(month) == after.get(month),
            "rows_in_reprocessed_month": after.get(month, (0, None))[0],
            "other_months_checked": len(months) - 1,
            "months_that_differ": differing}


def write_result(result):
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / f"{result['run_id']}.json").write_text(json.dumps(result, indent=2),
                                                           encoding="utf-8")
    return {}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Compare a month run with the full rebuild.")
    parser.add_argument("--month", required=True)
    parser.add_argument("--before", required=True, type=int,
                        help="curated.events snapshot id before the month run")
    parser.add_argument("--before-lines", required=True, type=int,
                        help="curated.order_lines snapshot id before the month run")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id(f"equivalence-{args.month}")
    run_log = RunLog(run_id, {"job": "check_month_matches_full", "month": args.month},
                     quiet=args.quiet)
    spark = None
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}")
        events = run_stage(run_log, "compare_events", compare, spark, settings.EVENTS_TABLE,
                           "event_ts", args.before, args.month)
        lines = run_stage(run_log, "compare_order_lines", compare, spark,
                          settings.ORDER_LINES_TABLE, "order_ts", args.before_lines, args.month)
        result = {"run_id": run_id, "basis": COMPARISON_BASIS, "events": events,
                  "order_lines": lines}
        run_stage(run_log, "write_result", write_result, result)
    except Exception:
        run_log.finish("failed")
        raise
    finally:
        if spark is not None:
            spark.stop()      # release the driver's memory and the UI port
    passed = all(part["reprocessed_month_identical"] and not part["months_that_differ"]
                 for part in (events, lines))
    run_log.finish("succeeded" if passed else "failed")
    if not passed:
        raise SystemExit(f"single-month run does not match the full rebuild: {result}")
    return result


if __name__ == "__main__":
    run(parse_args())
