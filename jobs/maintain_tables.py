"""
maintain_tables.py -- keep the curated tables fast and tidy.

    spark-submit /home/jovyan/work/jobs/maintain_tables.py
    spark-submit /home/jovyan/work/jobs/maintain_tables.py --orphans-older-than-hours 1

For every table the pipeline owns (tables.ALL_TABLES), in this order:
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
import tables
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark


SNAPSHOTS_ALWAYS_KEPT = 5       # never expire the most recent few
DEFAULT_ORPHAN_AGE_HOURS = 24   # a running job's uncommitted files are younger
MIN_INPUT_FILES = 2             # compact a partition only if it has at least 2 files
ORPHAN_EXAMPLES_SHOWN = 5       # orphan file paths quoted in the run log

# Compaction sorts these tables by time while it rewrites them, so files end
# up covering short, separate time ranges and a day filter can skip most of
# them. The pipeline itself writes unsorted (sorting there doubled its counts
# and slowed writes, ADR-004/ADR-005); doing it here costs Adwoa nothing.
SORTED_COMPACTION = {settings.EVENTS_TABLE: "event_ts ASC NULLS LAST"}


def table_footprint(spark, table):
    """Live data files, their bytes, and the snapshot count of a table."""
    files = spark.sql(f"""
        SELECT COUNT(*) AS files, COALESCE(SUM(file_size_in_bytes), 0) AS bytes
        FROM {table}.files
    """).first()
    snapshots = spark.sql(f"SELECT COUNT(*) AS n FROM {table}.snapshots").first()["n"]
    retained = spark.sql(f"""
        SELECT COUNT(DISTINCT file_path) AS files, COALESCE(SUM(file_size_in_bytes), 0) AS bytes
        FROM (SELECT DISTINCT file_path, file_size_in_bytes FROM {table}.all_data_files)
    """).first()
    return {"data_files": int(files["files"]), "bytes": int(files["bytes"]),
            "snapshots": int(snapshots),
            # every file any kept snapshot still needs (what time travel costs on disk)
            "retained_files": int(retained["files"]), "retained_bytes": int(retained["bytes"])}


def compact(spark, table):
    """Rewrite small files into ~128 MB ones (sorted by time for SORTED_COMPACTION tables)."""
    before = table_footprint(spark, table)
    sort_order = SORTED_COMPACTION.get(table)
    strategy = f", strategy => 'sort', sort_order => '{sort_order}'" if sort_order else ""
    result = spark.sql(f"""
        CALL {settings.CATALOG}.system.rewrite_data_files(
            table => '{tables.table_without_catalog(table)}'{strategy},
            options => map('target-file-size-bytes', '{settings.TARGET_FILE_SIZE_BYTES}',
                           'min-input-files', '{MIN_INPUT_FILES}'))
    """).first()
    after = table_footprint(spark, table)
    return {"before": before, "after": after,
            "files_rewritten": int(result["rewritten_data_files_count"]),
            "files_added": int(result["added_data_files_count"])}


def rewrite_manifests(spark, table):
    result = spark.sql(f"""
        CALL {settings.CATALOG}.system.rewrite_manifests(table => '{tables.table_without_catalog(table)}')
    """).first()
    return {"manifests_rewritten": int(result["rewritten_manifests_count"]),
            "manifests_added": int(result["added_manifests_count"])}


def expire_snapshots(spark, table, older_than_hours):
    """Drop snapshots older than the window (tagged ones and the last few are always kept)."""
    before = table_footprint(spark, table)
    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=older_than_hours)
    result = spark.sql(f"""
        CALL {settings.CATALOG}.system.expire_snapshots(
            table => '{tables.table_without_catalog(table)}',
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
            table => '{tables.table_without_catalog(table)}',
            older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}',
            dry_run => {str(dry_run).lower()})
    """).collect()
    return {"orphan_files": len(removed), "dry_run": dry_run,
            "examples": [row["orphan_file_location"] for row in removed[:ORPHAN_EXAMPLES_SHOWN]]}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Compact, expire and clean the curated tables.")
    parser.add_argument("--orphans-older-than-hours", type=float,
                        default=DEFAULT_ORPHAN_AGE_HOURS,
                        help="only delete unreferenced files older than this "
                             f"(default {DEFAULT_ORPHAN_AGE_HOURS}); use 1 after a "
                             "failed run once nothing else is running")
    parser.add_argument("--expire-older-than-hours", type=float,
                        default=settings.SNAPSHOT_RETENTION_HOURS,
                        help="expire snapshots older than this (default "
                             f"{settings.SNAPSHOT_RETENTION_HOURS}, "
                             "one week); tagged snapshots and the last "
                             f"{SNAPSHOTS_ALWAYS_KEPT} are always kept")
    parser.add_argument("--dry-run-orphans", action="store_true",
                        help="list orphan files without deleting them")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET,
                        help="whose tables to work on (history, or dev's separate warehouse)")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("maintenance")
    run_log = RunLog(run_id, {"job": "maintain_tables", "dataset": args.dataset},
                     quiet=args.quiet)
    spark = None
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        for table in tables.ALL_TABLES:
            name = tables.table_without_catalog(table)
            run_stage(run_log, f"compact_{name}", compact, spark, table)
            run_stage(run_log, f"manifests_{name}", rewrite_manifests, spark, table)
            run_stage(run_log, f"expire_{name}", expire_snapshots, spark, table,
                      args.expire_older_than_hours)
            run_stage(run_log, f"orphans_{name}", remove_orphans, spark, table,
                      args.orphans_older_than_hours, args.dry_run_orphans)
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
