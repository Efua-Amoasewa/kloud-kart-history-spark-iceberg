"""
maintain_tables.py -- keep the curated tables fast and tidy.

    spark-submit /home/jovyan/work/jobs/maintain_tables.py
    spark-submit /home/jovyan/work/jobs/maintain_tables.py --orphans-older-than-hours 1

For each curated table, in this order:
    1. compact      rewrite small data files into ~128 MB ones (rewrite_data_files)
    2. manifests    merge small manifest files (rewrite_manifests)
    3. expire       drop snapshots older than the retention, keeping the last
                    few and every tagged snapshot (the Finance before/after tags)
    4. orphans      delete files no snapshot refers to (what a killed write
                    leaves behind), only if older than the safety margin

Each step's before/after file count and bytes are written to the run log, so
the effect of maintenance is shown, not claimed. Never run it at the same
time as run_pipeline.py: the orphan step could delete a file the running
job has written but not yet committed (hence the safety margin).
"""

import argparse
import datetime as dt

import settings
from runlog import RunLog, new_run_id, run_stage
from spark_session import build_spark

MAINTAINED_TABLES = [settings.EVENTS_TABLE, settings.ORDER_LINES_TABLE,
                     settings.HOURLY_ACTIVITY_TABLE, settings.QUARANTINE_TABLE]

SNAPSHOT_RETENTION_DAYS = 7     # time travel window kept for audits
SNAPSHOTS_ALWAYS_KEPT = 5       # never expire the most recent few
DEFAULT_ORPHAN_AGE_HOURS = 24   # a running job's uncommitted files are younger


def table_footprint(spark, table):
    """Live data files, their bytes, and the snapshot count of a table."""
    files = spark.sql(f"""
        SELECT COUNT(*) AS files, COALESCE(SUM(file_size_in_bytes), 0) AS bytes
        FROM {table}.files
    """).first()
    snapshots = spark.sql(f"SELECT COUNT(*) AS n FROM {table}.snapshots").first()["n"]
    return {"data_files": int(files["files"]), "bytes": int(files["bytes"]),
            "snapshots": int(snapshots)}


def short_name(table):
    """'lake.curated.events' -> 'curated.events', as the procedures expect."""
    return table.split(".", 1)[1]


def compact(spark, table):
    before = table_footprint(spark, table)
    result = spark.sql(f"""
        CALL {settings.CATALOG}.system.rewrite_data_files(
            table => '{short_name(table)}',
            options => map('target-file-size-bytes', '{settings.TARGET_FILE_SIZE_BYTES}',
                           'min-input-files', '2'))
    """).first()
    after = table_footprint(spark, table)
    return {"before": before, "after": after,
            "files_rewritten": int(result["rewritten_data_files_count"]),
            "files_added": int(result["added_data_files_count"])}


def rewrite_manifests(spark, table):
    result = spark.sql(f"""
        CALL {settings.CATALOG}.system.rewrite_manifests(table => '{short_name(table)}')
    """).first()
    return {"manifests_rewritten": int(result["rewritten_manifests_count"]),
            "manifests_added": int(result["added_manifests_count"])}


def expire_snapshots(spark, table):
    before = table_footprint(spark, table)
    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=SNAPSHOT_RETENTION_DAYS)
    result = spark.sql(f"""
        CALL {settings.CATALOG}.system.expire_snapshots(
            table => '{short_name(table)}',
            older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}',
            retain_last => {SNAPSHOTS_ALWAYS_KEPT})
    """).first()
    after = table_footprint(spark, table)
    return {"before": before, "after": after,
            "data_files_deleted": int(result["deleted_data_files_count"])}


def remove_orphans(spark, table, older_than_hours, dry_run):
    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=older_than_hours)
    removed = spark.sql(f"""
        CALL {settings.CATALOG}.system.remove_orphan_files(
            table => '{short_name(table)}',
            older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}',
            dry_run => {str(dry_run).lower()})
    """).collect()
    return {"orphan_files": len(removed), "dry_run": dry_run,
            "examples": [row["orphan_file_location"] for row in removed[:5]]}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Compact, expire and clean the curated tables.")
    parser.add_argument("--orphans-older-than-hours", type=float,
                        default=DEFAULT_ORPHAN_AGE_HOURS,
                        help="only delete unreferenced files older than this "
                             f"(default {DEFAULT_ORPHAN_AGE_HOURS}); use 1 after a "
                             "failed run once nothing else is running")
    parser.add_argument("--dry-run-orphans", action="store_true",
                        help="list orphan files without deleting them")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET,
                        help="whose tables to work on (history, or dev's separate warehouse)")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("maintenance")
    run_log = RunLog(run_id, {"job": "maintain_tables"}, quiet=args.quiet)
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        for table in MAINTAINED_TABLES:
            name = short_name(table)
            run_stage(run_log, f"compact_{name}", compact, spark, table)
            run_stage(run_log, f"manifests_{name}", rewrite_manifests, spark, table)
            run_stage(run_log, f"expire_{name}", expire_snapshots, spark, table)
            run_stage(run_log, f"orphans_{name}", remove_orphans, spark, table,
                      args.orphans_older_than_hours, args.dry_run_orphans)
    except Exception:
        run_log.finish("failed")
        raise
    run_log.finish("succeeded")
    return run_log.record


if __name__ == "__main__":
    run(parse_args())
