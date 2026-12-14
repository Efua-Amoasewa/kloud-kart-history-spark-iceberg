"""
stages.py -- the pipeline's stages, one named function each.

run_pipeline.py calls these in order and times them; each returns a dict of
counts for the run log. A stage receives everything it needs as arguments
(the Spark session, the dataset folder, the month, the run id) and returns
what the next stage needs: nothing is passed through module globals or
re-read from disk behind the caller's back.
"""

import pyarrow.parquet as pq
from pyspark.sql import functions as F

import contracts
import corrections
import marts
import raw_sources
import reference
import schemas
import settings
import tables
import transform_events
import transform_orders


# ------------------------------------------------------------------ helpers
def latest_added_records(spark, table):
    """Rows the table's most recent commit added, from its snapshot summary."""
    row = spark.sql(f"""
        SELECT summary['added-records'] AS added
        FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1
    """).first()
    return int(row["added"]) if row and row["added"] is not None else 0


def month_condition(column, month):
    """Spark condition: column falls inside the month (used for atomic overwrites)."""
    return ((F.col(column) >= F.lit(month.first_day).cast("timestamp"))
            & (F.col(column) < F.lit(month.next_first_day).cast("timestamp")))


def write_quarantine(rows, source, period, key_column, run_id):
    """Replace the quarantine rows of one source and period with `rows`."""
    quarantined = rows.select(
        F.lit(source).alias("source"),
        F.lit(period).alias("period"),
        "quarantine_reason",
        key_column.alias("row_key"),
        "source_file",
        F.to_json(F.struct(*[c for c in rows.columns if c != "quarantine_reason"]))
         .alias("raw_row"),
        F.lit(run_id).alias("run_id"))
    condition = (F.col("source") == source) & (F.col("period") == period)
    quarantined.writeTo(settings.QUARANTINE_TABLE).overwrite(condition)


def record_counts(spark, source, period, counts, run_id):
    """Append this run's counts for one source and period to the reconciliation table."""
    rows = [(source, period, stage, int(value), run_id) for stage, value in counts.items()]
    frame = (spark.createDataFrame(rows, "source string, period string, stage string, "
                                         "row_count long, run_id string")
             .withColumn("recorded_at", F.current_timestamp()))
    frame.writeTo(settings.RECONCILIATION_TABLE).append()


def check_balance(source, period, counts, removed_keys):
    """Stop if rows in != rows out: every raw row must be accounted for."""
    accounted = counts["written"] + sum(counts[key] for key in removed_keys)
    if accounted != counts["raw_in_period"]:
        raise ValueError(
            f"{source} {period}: {counts['raw_in_period']:,} raw rows but "
            f"{accounted:,} accounted for ({counts}). Nothing downstream should trust "
            f"this month until the gap is explained.")


# ------------------------------------------------------------------- stages
def check_raw_contracts(root, months, every_file):
    """
    Footer check of every raw file the run will read (stops on any mismatch).

    every_file=True (full rebuilds) checks every file in the export, including
    folders no month reads, such as arrivals from before the history starts.
    """
    if every_file:
        legacy_events = raw_sources.legacy_event_files(root)
        platform_events = raw_sources.platform_event_files(root)
        legacy_orders, platform_orders = raw_sources.order_export_folders(root)
    else:
        legacy_events, platform_events = [], []
        for month in months:
            legacy_events += raw_sources.legacy_event_files(root, month)
            platform_events += raw_sources.platform_event_files(root, month)
        legacy_orders, platform_orders = raw_sources.order_export_folders(root, months[0])
    checked = contracts.check_parquet_files(sorted(set(legacy_events)),
                                            schemas.LEGACY_EVENTS_SCHEMA,
                                            "legacy clickstream")
    checked += contracts.check_parquet_files(sorted(set(platform_events)),
                                             schemas.PLATFORM_EVENTS_SCHEMA,
                                             "platform clickstream")
    checked += contracts.check_parquet_files(legacy_orders,
                                             schemas.LEGACY_ORDERS_SCHEMA,
                                             "legacy order export")
    checked += contracts.check_parquet_files(platform_orders,
                                             schemas.PLATFORM_ORDERS_SCHEMA,
                                             "platform order export")
    return {"files_checked": checked,
            "unrecognised_folders": len(raw_sources.unexpected_folders(root))}


def create_tables(spark):
    tables.create_all(spark)
    return {}


def load_reference(spark, root, run_id):
    """Products and promotions, replaced whole; bad promotion rows quarantined."""
    products = reference.check_products(reference.read_products(spark, root)).cache()
    parsed = reference.parse_promotions(reference.read_promotions(spark, root), products).cache()
    promotions = reference.curated_promotions(parsed)
    reference.write_reference(products, promotions)
    bad = parsed.filter(F.col("quarantine_reason").isNotNull())
    write_quarantine(bad, "promotions", "ALL", F.col("promo_code"), run_id)
    counts = {"products": products.count(),
              "promotions": spark.table(settings.PROMOTIONS_TABLE).count(),
              "promotions_quarantined": bad.count()}
    parsed.unpersist()
    return products, counts


def build_month_events(spark, root, month, products, run_id):
    """One month of curated events, replaced atomically."""
    legacy_files = raw_sources.legacy_event_files(root, month)
    platform_files = raw_sources.platform_event_files(root, month)
    legacy = transform_events.read_legacy(spark, legacy_files) if legacy_files else None
    platform = transform_events.read_platform(spark, platform_files) if platform_files else None
    unified = transform_events.unify(legacy, platform)
    labelled = transform_events.label_problems(transform_events.add_category(unified, products))
    month_rows = transform_events.in_window(labelled, month.first_day,
                                            month.next_first_day).persist()
    raw_in_period = month_rows.count()
    quarantined = month_rows.filter(F.col("quarantine_reason").isNotNull())
    valid = month_rows.filter(F.col("quarantine_reason").isNull())
    valid_count = valid.count()
    curated = transform_events.curated_columns(transform_events.drop_exact_resends(valid))
    curated.writeTo(settings.EVENTS_TABLE).overwrite(month_condition("event_ts", month))
    written = latest_added_records(spark, settings.EVENTS_TABLE)
    write_quarantine(quarantined, "events", str(month), F.col("event_id"), run_id)
    month_rows.unpersist()
    counts = {"raw_in_period": raw_in_period,
              "quarantined": raw_in_period - valid_count,
              "duplicates_removed": valid_count - written,
              "written": written}
    check_balance("events", str(month), counts, ("quarantined", "duplicates_removed"))
    record_counts(spark, "events", str(month), counts, run_id)
    return counts


def build_month_order_lines(spark, root, month, products, run_id):
    """One month of curated order lines (by corrected order time), replaced atomically."""
    legacy_files, platform_files = raw_sources.order_export_folders(root, month)
    legacy = transform_orders.read_legacy(spark, legacy_files) if legacy_files else None
    platform = transform_orders.read_platform(spark, platform_files) if platform_files else None
    clocked = transform_orders.correct_gateway_clock(transform_orders.unify(legacy, platform))
    month_rows = transform_orders.in_window(clocked, month.first_day,
                                            month.next_first_day).persist()
    raw_in_period = month_rows.count()
    kept, superseded = transform_orders.keep_latest_export(month_rows)
    superseded_count = superseded.count()
    labelled = transform_orders.label_problems(transform_orders.add_category(
        transform_orders.add_money_columns(kept), products))
    quarantined = labelled.filter(F.col("quarantine_reason").isNotNull())
    valid = labelled.filter(F.col("quarantine_reason").isNull())
    curated = transform_orders.curated_columns(valid)
    curated.writeTo(settings.ORDER_LINES_TABLE).overwrite(month_condition("order_ts", month))
    written = latest_added_records(spark, settings.ORDER_LINES_TABLE)
    key = F.concat_ws(":", "order_id", "line_no")
    write_quarantine(quarantined, "order_lines", str(month), key, run_id)
    quarantined_count = spark.table(settings.QUARANTINE_TABLE).filter(
        (F.col("source") == "order_lines") & (F.col("period") == str(month))).count()
    month_rows.unpersist()
    counts = {"raw_in_period": raw_in_period,
              "superseded_by_reexport": superseded_count,
              "quarantined": quarantined_count,
              "written": written}
    check_balance("order_lines", str(month), counts, ("superseded_by_reexport", "quarantined"))
    record_counts(spark, "order_lines", str(month), counts, run_id)
    return counts


def quarantine_outside_history(spark, root, products, run_id):
    """
    Events stamped before 1 Oct 2024 or after 30 Sep 2026 (sessions that
    straddle midnight at either end of the export). They are real but outside
    the brief's window, so they are kept in quarantine with that reason
    rather than silently left out. Full rebuilds only.
    """
    legacy_files = raw_sources.legacy_event_files(root)
    platform_files = raw_sources.platform_event_files(root)
    legacy = transform_events.read_legacy(spark, legacy_files) if legacy_files else None
    platform = transform_events.read_platform(spark, platform_files) if platform_files else None
    unified = transform_events.add_category(transform_events.unify(legacy, platform), products)
    history_start = F.lit(settings.HISTORY_START).cast("timestamp")
    history_end = F.date_add(F.lit(settings.HISTORY_END), 1).cast("timestamp")
    outside = (unified.filter((F.col("event_ts") < history_start)
                              | (F.col("event_ts") >= history_end))
               .withColumn("quarantine_reason", F.lit("outside_history_window")))
    write_quarantine(outside, "events", "ALL", F.col("event_id"), run_id)
    count = spark.table(settings.QUARANTINE_TABLE).filter(
        (F.col("source") == "events") & (F.col("period") == "ALL")).count()
    return {"events_outside_history": count}


def footer_row_count(files):
    """Rows in a list of Parquet files, from their footers (no data is read)."""
    return sum(pq.ParquetFile(path).metadata.num_rows for path in files)


def reconcile_totals(spark, root):
    """
    Full rebuilds only: every raw row in every export file, counted from the
    file footers independently of Spark, must equal the rows this run placed
    in a month plus the rows outside the history window. Stops on any gap.
    """
    legacy_orders, platform_orders = raw_sources.order_export_folders(root)
    raw_events = footer_row_count(raw_sources.legacy_event_files(root)
                                  + raw_sources.platform_event_files(root))
    raw_lines = footer_row_count(legacy_orders + platform_orders)
    latest_run = spark.sql(f"""
        SELECT source, SUM(row_count) AS rows FROM {settings.RECONCILIATION_TABLE}
        WHERE stage = 'raw_in_period'
          AND run_id = (SELECT MAX(run_id) FROM {settings.RECONCILIATION_TABLE})
        GROUP BY source
    """).collect()
    placed = {row["source"]: int(row["rows"]) for row in latest_run}
    outside = spark.table(settings.QUARANTINE_TABLE).filter(
        (F.col("source") == "events") & (F.col("period") == "ALL")).count()
    totals = {"raw_event_rows": raw_events,
              "event_rows_in_months": placed.get("events", 0),
              "event_rows_outside_history": outside,
              "raw_order_line_rows": raw_lines,
              "order_line_rows_in_months": placed.get("order_lines", 0)}
    if raw_events != totals["event_rows_in_months"] + outside:
        raise ValueError(f"events do not reconcile: {totals}")
    if raw_lines != totals["order_line_rows_in_months"]:
        raise ValueError(f"order lines do not reconcile: {totals}")
    return totals


def apply_finance_corrections(spark, root, run_id):
    return corrections.apply(spark, root, run_id)


def build_hourly_activity(spark, months):
    """Hourly activity for the months just rebuilt, replaced month by month."""
    rows_written = 0
    for month in months:
        events = spark.table(settings.EVENTS_TABLE).filter(month_condition("event_ts", month))
        lines = spark.table(settings.ORDER_LINES_TABLE).filter(month_condition("order_ts", month))
        activity = marts.hourly_activity(events, lines)
        activity.writeTo(settings.HOURLY_ACTIVITY_TABLE).overwrite(
            month_condition("hour_ts", month))
        rows_written += latest_added_records(spark, settings.HOURLY_ACTIVITY_TABLE)
    return {"hourly_rows_written": rows_written}


def build_promo_performance(spark):
    """Every promotion's window against its ordinary-day baseline, replaced whole."""
    promotions = spark.table(settings.PROMOTIONS_TABLE)
    activity = spark.table(settings.HOURLY_ACTIVITY_TABLE)
    performance = marts.promo_performance(promotions, activity)
    performance.writeTo(settings.PROMO_PERFORMANCE_TABLE).overwrite(F.lit(True))
    return {"promotions_scored": spark.table(settings.PROMO_PERFORMANCE_TABLE).count()}
