"""
evolve_tables.py -- the mid-lab requirement changes, applied to the existing tables.

    spark-submit /home/jovyan/work/jobs/evolve_tables.py

Part-way through, two requests changed what the tables must do. Both are
applied here as metadata changes on the tables that already exist: no table
is dropped or recreated, and no month of history is rewritten.

1. Finance: every corrected order line must say why it was corrected.
   -> ADD COLUMNS correction_reason, corrected_on to curated.order_lines.
      Existing files are not touched (the new columns read as null in them);
      corrections.py then fills the reason on the corrected lines only, so
      the next MERGE rewrites only the files holding those lines.

2. Adwoa: most questions now cover the last 90 days, by day and by category.
   -> the partition spec of curated.events gains category, and both curated
      tables are written sorted by time, so a 90-day, one-category query
      reads a fraction of the files (measured in runtime_report.md). Iceberg
      keeps the old spec for files already written; new and reprocessed
      months use the new one. Nothing is rewritten to apply it.

Each change checks whether it is already in place, so running this twice
is harmless, and run_pipeline.py calls it after create_tables so a clean
clone ends up with the same tables by the same route.
"""

import argparse

import settings
from runlog import RunLog, new_run_id, run_stage
from spark_session import build_spark


def columns_of(spark, table):
    return set(spark.table(table).columns)


def partition_fields(spark, table):
    """
    Names of every partition field the table has had, e.g.
    {'event_ts_month', 'category'}, from Iceberg's partitions metadata table.
    """
    partition_type = spark.table(f"{table}.partitions").schema["partition"].dataType
    return set(partition_type.fieldNames())


def add_correction_reason(spark):
    """Finance's change: two nullable columns on order_lines (metadata only)."""
    present = columns_of(spark, settings.ORDER_LINES_TABLE)
    added = []
    if "correction_reason" not in present:
        spark.sql(f"""ALTER TABLE {settings.ORDER_LINES_TABLE} ADD COLUMNS (
            correction_reason STRING COMMENT 'Why Finance corrected this line (null = not corrected)',
            corrected_on DATE COMMENT 'Date Finance raised the correction')""")
        added = ["correction_reason", "corrected_on"]
    return {"columns_added": len(added)}


def partition_events_by_category(spark):
    """Adwoa's change: category joins the events partition spec (metadata only)."""
    fields = partition_fields(spark, settings.EVENTS_TABLE)
    changed = 0
    if "category" not in fields:
        spark.sql(f"ALTER TABLE {settings.EVENTS_TABLE} ADD PARTITION FIELD category")
        changed += 1
    return {"partition_fields_added": changed}


def sort_by_time(spark):
    """New files are written in time order, so per-file min/max lets day filters skip files."""
    spark.sql(f"ALTER TABLE {settings.EVENTS_TABLE} WRITE ORDERED BY event_ts")
    spark.sql(f"ALTER TABLE {settings.ORDER_LINES_TABLE} WRITE ORDERED BY order_ts")
    return {"tables_sorted": 2}


CHANGES = [add_correction_reason, partition_events_by_category, sort_by_time]


def apply_all(run_log, spark):
    """Apply every change in order (each is a no-op if already applied)."""
    for change in CHANGES:
        run_stage(run_log, f"evolve_{change.__name__}", change, spark)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Apply the mid-lab table changes.")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET,
                        help="whose tables to work on (history, or dev's separate warehouse)")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("evolve")
    run_log = RunLog(run_id, {"job": "evolve_tables"}, quiet=args.quiet)
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        apply_all(run_log, spark)
    except Exception:
        run_log.finish("failed")
        raise
    run_log.finish("succeeded")
    return run_log.record


if __name__ == "__main__":
    run(parse_args())
