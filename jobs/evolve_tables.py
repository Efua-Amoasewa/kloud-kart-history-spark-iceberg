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
   -> the partition spec of curated.events gains category, so a 90-day,
      one-category query reads only that category's files (measured in
      runtime_report.md). Iceberg keeps the old spec for files already
      written; new and reprocessed months use the new one. Nothing is
      rewritten to apply it.

   A time sort order was tried as well and taken out: sorting makes Spark
   run each write's input twice, which doubled the pipeline's in-write row
   counts. The balance check caught it and rolled the months back
   (evidence/drills/2026-12-15_sort_order_double_count.md).

Each change checks whether it is already in place, so running this twice
is harmless, and run_pipeline.py calls it after create_tables so a clean
clone ends up with the same tables by the same route.
"""

import argparse

import settings
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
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
            correction_reason STRING COMMENT 'Why Finance corrected it (null: not corrected)',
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


def keep_writes_unordered(spark):
    """
    No table-level sort order (see the module docstring for why it was
    removed). Re-stating it is a metadata no-op when already unordered.
    """
    curated_tables = (settings.EVENTS_TABLE, settings.ORDER_LINES_TABLE)
    for table in curated_tables:
        spark.sql(f"ALTER TABLE {table} WRITE UNORDERED")
    return {"tables_unordered": len(curated_tables)}


CHANGES = [add_correction_reason, partition_events_by_category, keep_writes_unordered]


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
    run_log = RunLog(run_id, {"job": "evolve_tables", "dataset": args.dataset},
                     quiet=args.quiet)
    spark = None
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        apply_all(run_log, spark)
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
