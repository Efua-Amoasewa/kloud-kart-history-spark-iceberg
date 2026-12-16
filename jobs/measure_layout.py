"""
measure_layout.py -- file-layout experiments behind ADR-002 and runtime_report.md.

    spark-submit /home/jovyan/work/jobs/measure_layout.py

Copies the history's last three months of curated events (1 July to 30
September 2026, the end of the history; Adwoa's "last 90 days") into
experiment tables that differ in one layout choice at a time:
partitioning, sort order and compression. For each it records what it costs
to write and what Adwoa's two typical questions cost to read. Bytes and files
read come from Iceberg's own scan metrics in the Spark UI, so the "bytes
scanned" figures are measured, not estimated.

It also times reading one month of the raw export as delivered (thousands of
tiny micro-batch files) against the same rows after compaction.

Experiment tables live in lake.experiments and are dropped at the end;
results go to evidence/layout/<run_id>.json.
"""

import argparse
import json
import time
import urllib.request
from pathlib import Path

from pyspark.sql import functions as F

import raw_sources
import settings
import transform_events
from runlog import RunLog
from runlog import environment
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

EXPERIMENT_NS = f"{settings.CATALOG}.experiments"
EVIDENCE_DIR = Path(settings.WORK_ROOT) / "evidence" / "layout"
WINDOW_START = "2026-07-01"          # the history's last three months (92 days)
WINDOW_END = "2026-10-01"
# Each query runs this many times and the median is reported. There is no
# separate warm-up run: the first of the three is usually the slowest.
QUERY_REPEATS = 3
# The first full month of the early platform exporter's micro-batch files.
RAW_SMALL_FILES_MONTH = "2025-08"

# One row per variant: (name, partition clause, write order, compression).
VARIANTS = [
    ("unpartitioned", "", None, "zstd"),
    ("by_month", "PARTITIONED BY (months(event_ts))", None, "zstd"),
    ("by_month_category_sorted", "PARTITIONED BY (months(event_ts), category)",
     "event_ts", "zstd"),
    ("by_day", "PARTITIONED BY (days(event_ts))", None, "zstd"),
    ("by_month_snappy", "PARTITIONED BY (months(event_ts))", None, "snappy"),
    ("by_month_gzip", "PARTITIONED BY (months(event_ts))", None, "gzip"),
]

# Adwoa's typical new question: one category, every day of the last 90 days.
# Both queries are kept exactly as measured, so the evidence can be rerun.
# The daily query covers 90 days (2 July to 29 September 2026) of one
# category, Fashion; the promotion query is a two-hour evening window
# (19:00-21:00, when promotions run) on a day inside the same months.
DAILY_CATEGORY_QUERY = """
    SELECT event_date, COUNT_IF(event_type = 'view') AS views,
           COUNT_IF(event_type = 'cart_add') AS cart_adds,
           COUNT_IF(event_type = 'purchase') AS purchases
    FROM {table}
    WHERE event_ts >= TIMESTAMP '2026-07-02' AND event_ts < TIMESTAMP '2026-09-30'
      AND category = 'Fashion'
    GROUP BY event_date
"""

# The promotion question: two hours, every category.
PROMO_WINDOW_QUERY = """
    SELECT category, COUNT(*) AS events FROM {table}
    WHERE event_ts >= TIMESTAMP '2026-09-15 19:00:00'
      AND event_ts <  TIMESTAMP '2026-09-15 21:00:00'
    GROUP BY category
"""


def ui_url(spark):
    return spark.sparkContext.uiWebUrl.replace("0.0.0.0", "127.0.0.1")


def last_scan_metrics(spark):
    """
    Iceberg scan metrics of the most recent SQL execution, from the Spark UI's
    REST API: bytes and files the query actually read.
    """
    app_id = spark.sparkContext.applicationId
    # The API lists executions oldest first; ask for enough to include the newest.
    url = f"{ui_url(spark)}/api/v1/applications/{app_id}/sql?details=true&length=100000"
    executions = json.loads(urllib.request.urlopen(url).read())
    latest = max(executions, key=lambda execution: execution["id"])
    # Metric names as Iceberg 1.11 reports them on its BatchScan node.
    wanted = {"total data file size (bytes)": "bytes_read",
              "number of result data files": "files_read",
              "number of skipped data files": "files_skipped"}
    found = {}
    for node in latest.get("nodes", []):
        for metric in node.get("metrics", []):
            if metric["name"] in wanted:
                # The UI formats numbers with thousands separators ("50,473,735").
                found[wanted[metric["name"]]] = int(metric["value"].replace(",", ""))
    return found


def timed_query(spark, sql):
    """Median wall time of QUERY_REPEATS runs, plus the scan metrics of the last one."""
    seconds = []
    for _ in range(QUERY_REPEATS):
        started = time.perf_counter()
        spark.sql(sql).collect()
        seconds.append(time.perf_counter() - started)
    seconds.sort()
    return {"median_seconds": round(seconds[len(seconds) // 2], 2),
            "runs_seconds": [round(value, 2) for value in seconds],
            **last_scan_metrics(spark)}


def table_files(spark, table):
    row = spark.sql(f"SELECT COUNT(*) AS files, SUM(file_size_in_bytes) AS bytes "
                    f"FROM {table}.files").first()
    return {"data_files": int(row["files"]), "bytes": int(row["bytes"] or 0)}


def build_variant(spark, source, name, partition_clause, write_order, compression):
    """Write the window into one experiment table and measure the write and two reads."""
    table = f"{EXPERIMENT_NS}.events_{name}"
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"""CREATE TABLE {table} USING iceberg {partition_clause}
                  TBLPROPERTIES ('format-version'='2',
                                 'write.parquet.compression-codec'='{compression}',
                                 'write.target-file-size-bytes'='{settings.TARGET_FILE_SIZE_BYTES}')
                  AS SELECT * FROM {source} WHERE 1 = 0""")
    if write_order:
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY {write_order}")
    rows = spark.table(source).filter(
        (F.col("event_ts") >= F.lit(WINDOW_START).cast("timestamp"))
        & (F.col("event_ts") < F.lit(WINDOW_END).cast("timestamp")))
    try:
        started = time.perf_counter()
        rows.writeTo(table).append()
        write_seconds = round(time.perf_counter() - started, 1)
        daily_query = DAILY_CATEGORY_QUERY.format(table=table)
        promo_query = PROMO_WINDOW_QUERY.format(table=table)
        return {"variant": name, "partitioning": partition_clause or "none",
                "write_order": write_order, "compression": compression,
                "write_seconds": write_seconds, **table_files(spark, table),
                "daily_category_query": timed_query(spark, daily_query),
                "promo_window_query": timed_query(spark, promo_query)}
    finally:
        # Experiment tables never outlive their step, even if it fails.
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")


def full_read(frame):
    """(rows, total length of event ids): forces every file's event_id column to be read."""
    row = frame.agg(F.count(F.lit(1)).alias("rows"),
                    F.sum(F.length("event_id")).alias("checksum")).first()
    return int(row["rows"]), int(row["checksum"])


def raw_small_files(spark, dataset):
    """
    One micro-batch month of raw clickstream (as exported) read twice: from
    its thousands of small files, then from a compacted copy of the same rows.
    """
    root = raw_sources.dataset_root(dataset)
    month = raw_sources.Month.parse(RAW_SMALL_FILES_MONTH)
    files = raw_sources.platform_event_files(root, month)
    # Both reads sum the length of every event id, so both must read a real
    # column: a bare count(*) is answered from file metadata, which would
    # time the bookkeeping rather than the read.
    started = time.perf_counter()
    raw_rows, raw_checksum = full_read(transform_events.read_platform(spark, files))
    raw_seconds = time.perf_counter() - started
    compacted = f"{EXPERIMENT_NS}.raw_compacted"
    spark.sql(f"DROP TABLE IF EXISTS {compacted} PURGE")
    try:
        transform_events.read_platform(spark, files).writeTo(compacted).using("iceberg").create()
        started = time.perf_counter()
        compacted_rows, compacted_checksum = full_read(spark.table(compacted))
        compacted_seconds = time.perf_counter() - started
        return {"month": str(month), "raw_files": len(files), "raw_rows": raw_rows,
                "raw_read_seconds": round(raw_seconds, 1),
                "compacted": table_files(spark, compacted), "compacted_rows": compacted_rows,
                "compacted_read_seconds": round(compacted_seconds, 1),
                "same_content": raw_checksum == compacted_checksum}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {compacted} PURGE")


def curated_queries(spark, label):
    """Adwoa's two typical questions against the live curated table, as it is now."""
    table = settings.EVENTS_TABLE
    return {"label": label, **table_files(spark, table),
            "daily_category_query": timed_query(spark, DAILY_CATEGORY_QUERY.format(table=table)),
            "promo_window_query": timed_query(spark, PROMO_WINDOW_QUERY.format(table=table))}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="File layout experiments.")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET)
    parser.add_argument("--raw-only", action="store_true",
                        help="only the raw small-files experiment")
    parser.add_argument("--curated-only", metavar="LABEL",
                        help="only time the two queries on the live curated table "
                             "(e.g. before / after the mid-lab change)")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("layout")
    run_log = RunLog(run_id, {"job": "measure_layout", "dataset": args.dataset},
                     quiet=args.quiet)
    results = {"run_id": run_id, "window": [WINDOW_START, WINDOW_END],
               "environment": environment(), "variants": []}
    spark = None
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        if args.curated_only:
            results["curated"] = run_stage(run_log, "curated_queries", curated_queries,
                                           spark, args.curated_only)
            run_stage(run_log, "write_results", write_results, results)
            run_log.finish("succeeded")
            return results
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {EXPERIMENT_NS}")
        variants = [] if args.raw_only else VARIANTS
        for name, partition_clause, write_order, compression in variants:
            outcome = run_stage(run_log, f"variant_{name}", build_variant, spark,
                                settings.EVENTS_TABLE, name, partition_clause,
                                write_order, compression)
            results["variants"].append(outcome)
        results["raw_small_files"] = run_stage(run_log, "raw_small_files", raw_small_files,
                                               spark, args.dataset)
        run_stage(run_log, "write_results", write_results, results)
    except Exception:
        run_log.finish("failed")
        raise
    finally:
        if spark is not None:
            spark.stop()      # release the driver's memory and the UI port
    run_log.finish("succeeded")
    return results


def write_results(results):
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / f"{results['run_id']}.json").write_text(json.dumps(results, indent=2),
                                                            encoding="utf-8")
    return {}


if __name__ == "__main__":
    run(parse_args())
