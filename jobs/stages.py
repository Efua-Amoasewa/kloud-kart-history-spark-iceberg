"""
stages.py -- the pipeline's stages, one named function each.

run_pipeline.py calls these in order and times them; each returns a dict of
counts for the run log. A stage receives everything it needs as arguments
(the Spark session, the dataset folder, the month, the run id) and returns
what the next stage needs: nothing is passed through module globals or
re-read from disk behind the caller's back.
"""

import datetime as dt

import pyarrow.parquet as pq
from pyspark.sql import Observation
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
    """
    Spark condition: column falls inside the month or Period (used for atomic
    overwrites: everything matching it is replaced in one commit).
    """
    return ((F.col(column) >= F.lit(month.first_day).cast("timestamp"))
            & (F.col(column) < F.lit(month.next_first_day).cast("timestamp")))


def current_snapshot_id(spark, table):
    """
    The snapshot readers see now: the head of the table's main branch (None
    for a table never written). Not "the newest commit": right after a
    rollback the newest commit is the one rolled back, not the current one.
    """
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return row["snapshot_id"] if row else None


def rollback(spark, table, snapshot_id):
    """
    Put a table back on snapshot_id, the version it had before a write that
    failed (or failed its checks). The bad commit stays in the history (it is
    not deleted), so what happened can still be inspected; readers see the
    previous version again.

    snapshot_id None means the table was empty before the write: its rows
    are deleted, which is that empty version. If the write never committed,
    the table is still on snapshot_id and nothing is done.
    """
    if current_snapshot_id(spark, table) == snapshot_id:
        return
    if snapshot_id is None:
        spark.sql(f"DELETE FROM {table}")
        return
    spark.sql(f"CALL {settings.CATALOG}.system.rollback_to_snapshot("
              f"'{tables.table_without_catalog(table)}', {snapshot_id})")


def write_quarantine(spark, rows, source, periods, key_column, run_id, time_column=None):
    """
    Replace the quarantine rows of one source for the given periods with `rows`.

    periods: the month labels ("2026-02") the run covers, or ["ALL"] for
    rows that belong to no month. Each quarantined row is filed under the
    month of its own time_column, so a quarter-sized full-rebuild batch and a
    later single-month rerun replace exactly the same rows.
    rows=None means there are no quarantined rows: old ones are cleared
    without reading the period again.
    """
    labels = ", ".join(f"'{label}'" for label in periods)
    if rows is None:
        spark.sql(f"DELETE FROM {settings.QUARANTINE_TABLE} "
                  f"WHERE source = '{source}' AND period IN ({labels})")
        return
    period_column = (F.date_format(time_column, "yyyy-MM") if time_column
                     else F.lit(periods[0]))
    quarantined = rows.select(
        F.lit(source).alias("source"),
        period_column.alias("period"),
        "quarantine_reason",
        key_column.alias("row_key"),
        "source_file",
        F.to_json(F.struct(*[column for column in rows.columns
                             if column != "quarantine_reason"]))
         .alias("raw_row"),
        F.lit(run_id).alias("run_id"))
    condition = (F.col("source") == source) & F.col("period").isin(*periods)
    quarantined.writeTo(settings.QUARANTINE_TABLE).overwrite(condition)


def record_counts(spark, source, period, counts, run_id):
    """Append this run's counts for one source and period to the reconciliation table."""
    rows = [(source, period, stage, int(value), run_id) for stage, value in counts.items()]
    frame = (spark.createDataFrame(rows, "source string, period string, stage string, "
                                         "row_count long, run_id string")
             .withColumn("recorded_at", F.current_timestamp()))
    frame.writeTo(settings.RECONCILIATION_TABLE).append()


class QuarantineAlarm(RuntimeError):
    """Too many rows failed the checks: the export has probably changed."""


def check_quarantine_share(source, period, quarantined, raw_in_period):
    """
    Stop before writing if more than settings.QUARANTINE_ALARM_SHARE of the
    month's rows fail the value checks (see settings.py for why).
    """
    if raw_in_period and quarantined / raw_in_period > settings.QUARANTINE_ALARM_SHARE:
        raise QuarantineAlarm(
            f"{source} {period}: {quarantined:,} of {raw_in_period:,} rows "
            f"({quarantined / raw_in_period:.1%}) fail the value checks, above the "
            f"{settings.QUARANTINE_ALARM_SHARE:.0%} alarm. The export has probably changed "
            f"meaning. The table keeps its previous version of this period (order lines "
            f"are checked before writing, events are rolled back after); see "
            f"runbooks/recovery.md section 5.")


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
                                            "legacy clickstream", "event_ts")
    checked += contracts.check_parquet_files(sorted(set(platform_events)),
                                             schemas.PLATFORM_EVENTS_SCHEMA,
                                             "platform clickstream", "event_ts")
    checked += contracts.check_parquet_files(legacy_orders,
                                             schemas.LEGACY_ORDERS_SCHEMA,
                                             "legacy order export", "order_ts")
    checked += contracts.check_parquet_files(platform_orders,
                                             schemas.PLATFORM_ORDERS_SCHEMA,
                                             "platform order export", "order_ts")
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
    write_quarantine(spark, bad, "promotions", ["ALL"], F.col("promo_code"), run_id)
    counts = {"products": products.count(),
              "promotions": spark.table(settings.PROMOTIONS_TABLE).count(),
              "promotions_quarantined": bad.count()}
    parsed.unpersist()
    return products, counts


def build_period_events(spark, root, month, products, run_id, spread_legacy_row_groups):
    """
    One month (or a Period of months) of curated events, replaced in one
    atomic commit. `month` is a raw_sources.Month or raw_sources.Period.

    spread_legacy_row_groups: the legacy exporter wrote row groups of about a
    million rows, which Spark cannot split, so one task got a million rows and
    another a few thousand. True deals the legacy rows out evenly across
    settings.SHUFFLE_PARTITIONS tasks before the heavy work (one extra
    round-robin shuffle). Measured both ways in runtime_report.md.
    """
    legacy_files = raw_sources.legacy_event_files(root, month)
    platform_files = raw_sources.platform_event_files(root, month)
    period = (month.first_day, month.next_first_day)
    legacy = (transform_events.read_legacy(spark, legacy_files, *period)
              if legacy_files else None)
    if legacy is not None and spread_legacy_row_groups:
        legacy = legacy.repartition(settings.SHUFFLE_PARTITIONS)
    platform = (transform_events.read_platform(spark, platform_files, *period)
                if platform_files else None)
    unified = transform_events.unify(legacy, platform)
    labelled = transform_events.label_problems(reference.add_category(unified, products))
    month_rows = transform_events.in_window(labelled, month.first_day, month.next_first_day)
    is_valid = F.col("quarantine_reason").isNull()

    # The month is read twice: once to find repeated ids (only the id and
    # file name are shuffled, but the validity filter needs the checked
    # columns and the catalogue join) and once to write. The repeated ids
    # stay inside Spark: collecting them into the driver worked at today's
    # volume (429,495 ids) but at twice the volume (859k) the container ran
    # out of memory and the kernel killed the job
    # (evidence/drills/2026-12-15_2x_driver_out_of_memory.md). Raw and
    # quarantined rows are counted *during* the write with an Observation.
    repeated = transform_events.repeated_event_ids(month_rows.filter(is_valid)).persist()
    extra_copies = repeated.agg(F.sum(F.col("copies") - 1).alias("extra")).first()["extra"]
    duplicates_removed = int(extra_copies or 0)     # None when there are no repeats
    observation = Observation(f"events_{month}")
    observed = month_rows.observe(observation,
                                  F.count(F.lit(1)).alias("raw_in_period"),
                                  F.count("quarantine_reason").alias("quarantined"))
    curated = transform_events.curated_columns(
        transform_events.drop_exact_resends(observed.filter(is_valid), repeated))
    previous_snapshot = current_snapshot_id(spark, settings.EVENTS_TABLE)
    try:
        curated.writeTo(settings.EVENTS_TABLE).overwrite(month_condition("event_ts", month))
        seen = observation.get
        counts = {"raw_in_period": int(seen["raw_in_period"]),
                  "quarantined": int(seen["quarantined"]),
                  "duplicates_removed": duplicates_removed,
                  "written": latest_added_records(spark, settings.EVENTS_TABLE)}
        check_quarantine_share("events", str(month), counts["quarantined"],
                               counts["raw_in_period"])
        check_balance("events", str(month), counts, ("quarantined", "duplicates_removed"))
    except Exception:
        # The period's new version failed, or failed its checks: put the
        # previous one back. Readers could see the new version only in the
        # seconds between its commit and this rollback.
        rollback(spark, settings.EVENTS_TABLE, previous_snapshot)
        raise
    finally:
        repeated.unpersist()      # released whether or not the write succeeded
    bad_rows = month_rows.filter(~is_valid) if counts["quarantined"] else None
    write_quarantine(spark, bad_rows, "events", [str(each) for each in month.months],
                     F.col("event_id"), run_id, time_column="event_ts")
    record_counts(spark, "events", str(month), counts, run_id)
    return counts


def build_period_order_lines(spark, root, month, products, run_id):
    """
    One month (or Period) of curated order lines, by corrected order time,
    replaced in one atomic commit.
    """
    legacy_files, platform_files = raw_sources.order_export_folders(root, month)
    period = (month.first_day, month.next_first_day)
    legacy = (transform_orders.read_legacy(spark, legacy_files, *period)
              if legacy_files else None)
    platform = (transform_orders.read_platform(spark, platform_files, *period)
                if platform_files else None)
    clocked = transform_orders.correct_gateway_clock(transform_orders.unify(legacy, platform))
    month_rows = transform_orders.in_window(clocked, month.first_day,
                                            month.next_first_day).persist()
    labelled = None
    try:
        raw_in_period = month_rows.count()
        kept, superseded = transform_orders.keep_latest_export(month_rows)
        superseded_count = superseded.count()
        labelled = transform_orders.label_problems(reference.add_category(
            transform_orders.add_money_columns(kept), products)).persist()
        quarantined = labelled.filter(F.col("quarantine_reason").isNotNull())
        valid = labelled.filter(F.col("quarantine_reason").isNull())
        quarantined_count = quarantined.count()
        check_quarantine_share("order_lines", str(month), quarantined_count,
                               raw_in_period - superseded_count)
        curated = transform_orders.curated_columns(valid)
        previous_snapshot = current_snapshot_id(spark, settings.ORDER_LINES_TABLE)
        try:
            curated.writeTo(settings.ORDER_LINES_TABLE).overwrite(
                month_condition("order_ts", month))
            counts = {"raw_in_period": raw_in_period,
                      "superseded_by_reexport": superseded_count,
                      "quarantined": quarantined_count,
                      "written": latest_added_records(spark, settings.ORDER_LINES_TABLE)}
            check_balance("order_lines", str(month), counts,
                          ("superseded_by_reexport", "quarantined"))
        except Exception:
            # Same rule as for events: a version that does not balance is taken back.
            rollback(spark, settings.ORDER_LINES_TABLE, previous_snapshot)
            raise
        # Written while the labelled rows are still cached; with no
        # quarantined rows (every period of the history) nothing is re-read.
        bad_rows = quarantined if quarantined_count else None
        key = F.concat_ws(":", "order_id", "line_no")
        write_quarantine(spark, bad_rows, "order_lines",
                         [str(each) for each in month.months], key, run_id,
                         time_column="order_ts")
    finally:
        if labelled is not None:
            labelled.unpersist()
        month_rows.unpersist()
    record_counts(spark, "order_lines", str(month), counts, run_id)
    return counts


def outside_history(frame, column):
    """Rows of frame whose `column` falls before or after the history window."""
    history_start = F.lit(settings.HISTORY_START).cast("timestamp")
    history_end = F.date_add(F.lit(settings.HISTORY_END), 1).cast("timestamp")
    return (frame.filter((F.col(column) < history_start) | (F.col(column) >= history_end))
            .withColumn("quarantine_reason", F.lit("outside_history_window")))


def quarantine_outside_history(spark, root, products, run_id):
    """
    Rows stamped before 1 Oct 2024 or after 30 Sep 2026: events from sessions
    that straddle midnight at either end of the export, and any order line a
    later export adds beyond the history. They are real but outside the
    brief's window, so they are kept in quarantine with that reason rather
    than silently left out. Full rebuilds only.
    """
    # Filtering on the raw timestamps, in their own types, lets Spark skip
    # every Parquet row group whose min/max times lie inside the history:
    # almost all of them. The exact test is outside_history() below.
    history_end = settings.HISTORY_END + dt.timedelta(days=1)
    edge_files = set(raw_sources.edge_event_files(root))
    legacy_files = [path for path in raw_sources.legacy_event_files(root) if path in edge_files]
    platform_files = [path for path in raw_sources.platform_event_files(root)
                      if path in edge_files]
    legacy = (transform_events.read_legacy(spark, legacy_files).filter(
        ~transform_events.raw_time_filter("event_ts", settings.HISTORY_START, history_end,
                                          zoned=False)) if legacy_files else None)
    platform = (transform_events.read_platform(spark, platform_files).filter(
        ~transform_events.raw_time_filter("event_ts", settings.HISTORY_START, history_end,
                                          zoned=True)) if platform_files else None)
    events = reference.add_category(transform_events.unify(legacy, platform), products)
    write_quarantine(spark, outside_history(events, "event_ts"), "events", ["ALL"],
                     F.col("event_id"), run_id)

    # Order times move by at most the gateway error, so only lines recorded
    # within that margin of either end of the history can end up outside it.
    inner_start = settings.HISTORY_START + dt.timedelta(days=1)
    inner_end = settings.HISTORY_END
    legacy_order_files, platform_order_files = raw_sources.order_export_folders(root)
    legacy_lines = (transform_orders.read_legacy(spark, legacy_order_files).filter(
        ~transform_orders.near_period(inner_start, inner_end))
        if legacy_order_files else None)
    platform_lines = (transform_orders.read_platform(spark, platform_order_files).filter(
        ~transform_orders.near_period(inner_start, inner_end))
        if platform_order_files else None)
    lines = transform_orders.correct_gateway_clock(
        transform_orders.unify(legacy_lines, platform_lines))
    write_quarantine(spark, outside_history(lines, "order_ts"), "order_lines", ["ALL"],
                     F.concat_ws(":", "order_id", "line_no"), run_id)
    return {source: outside_count(spark, source) for source in ("events", "order_lines")}


def outside_count(spark, source):
    """Rows of one source quarantined as outside the history window."""
    return spark.table(settings.QUARANTINE_TABLE).filter(
        (F.col("source") == source) & (F.col("period") == "ALL")).count()


def footer_row_count(files):
    """Rows in a list of Parquet files, from their footers (no data is read)."""
    return sum(pq.ParquetFile(path).metadata.num_rows for path in files)


def reconcile_totals(spark, root, run_id):
    """
    Full rebuilds only: every raw row in every export file, counted from the
    file footers independently of Spark, must equal the rows this run
    (run_id) placed in a period plus the rows outside the history window.
    Stops on any gap.
    """
    legacy_orders, platform_orders = raw_sources.order_export_folders(root)
    raw_events = footer_row_count(raw_sources.legacy_event_files(root)
                                  + raw_sources.platform_event_files(root))
    raw_lines = footer_row_count(legacy_orders + platform_orders)
    latest_run = spark.sql(f"""
        SELECT source, SUM(row_count) AS rows FROM {settings.RECONCILIATION_TABLE}
        WHERE stage = 'raw_in_period' AND run_id = '{run_id}'
        GROUP BY source
    """).collect()
    placed = {row["source"]: int(row["rows"]) for row in latest_run}
    totals = {"raw_event_rows": raw_events,
              "event_rows_in_months": placed.get("events", 0),
              "event_rows_outside_history": outside_count(spark, "events"),
              "raw_order_line_rows": raw_lines,
              "order_line_rows_in_months": placed.get("order_lines", 0),
              "order_line_rows_outside_history": outside_count(spark, "order_lines")}
    if raw_events != totals["event_rows_in_months"] + totals["event_rows_outside_history"]:
        raise ValueError(f"events do not reconcile: {totals}")
    if raw_lines != (totals["order_line_rows_in_months"]
                     + totals["order_line_rows_outside_history"]):
        raise ValueError(f"order lines do not reconcile: {totals}")
    return totals


def apply_finance_corrections(spark, root, run_id):
    return corrections.apply(spark, root, run_id)


def build_hourly_activity(spark, periods, every_month):
    """
    Hourly activity for the months just rebuilt. A full rebuild computes it
    in one pass over both tables and replaces the table in one commit; a
    single-month run replaces only its month.
    """
    if every_month:
        activity = marts.hourly_activity(spark.table(settings.EVENTS_TABLE),
                                         spark.table(settings.ORDER_LINES_TABLE))
        activity.writeTo(settings.HOURLY_ACTIVITY_TABLE).overwrite(F.lit(True))
        return {"hourly_rows_written": latest_added_records(spark,
                                                            settings.HOURLY_ACTIVITY_TABLE)}
    rows_written = 0
    months = []
    for period in periods:
        months.extend(period.months)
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
