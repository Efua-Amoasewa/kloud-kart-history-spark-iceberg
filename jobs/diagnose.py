"""
diagnose.py -- the checks behind data_findings.md, run on the raw exports.

    spark-submit /home/jovyan/work/jobs/diagnose.py --dataset history

Read-only: it reads the raw exports with their explicit schemas and writes
one CSV per check plus a summary.json to evidence/diagnosis/<dataset>/. Every
number quoted in data_findings.md comes from these files, so the findings can
be re-checked by rerunning this job. Each check is a named function returning
a small DataFrame; none of them changes any data.
"""

import argparse
import json
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

import raw_sources
import schemas
import settings
import transform_events
import transform_orders
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

EVIDENCE_ROOT = Path(settings.WORK_ROOT) / "evidence" / "diagnosis"
# Heuristic cut-off, not a verified customer type: a line of 20+ units is
# called a bulk buy. The check's output says so in its `basis` column.
BULK_QUANTITY = 20
TOP_PRODUCTS = 10                # how many of the busiest products the skew check lists
SHA2_BITS = 256                  # content hash length for comparing duplicate copies


def read_raw(spark, root):
    """Every raw source in its own schema, plus a unified events/orders view."""
    legacy_events = transform_events.read_legacy(spark, raw_sources.legacy_event_files(root))
    platform_events = transform_events.read_platform(spark, raw_sources.platform_event_files(root))
    legacy_orders_files, platform_orders_files = raw_sources.order_export_folders(root)
    legacy_orders = transform_orders.read_legacy(spark, legacy_orders_files)
    platform_orders = transform_orders.read_platform(spark, platform_orders_files)
    events = transform_events.unify(legacy_events, platform_events)
    orders = transform_orders.unify(legacy_orders, platform_orders)
    products = spark.read.schema(schemas.PRODUCTS_SCHEMA).parquet(
        str(root / settings.PRODUCTS_FILE))
    return {"legacy_events": legacy_events, "platform_events": platform_events,
            "legacy_orders": legacy_orders, "platform_orders": platform_orders,
            "events": events, "orders": orders, "products": products}


# ---------------------------------------------------------------- the checks
def raw_volumes(raw):
    """Rows per source system, the starting point of the reconciliation."""
    parts = [raw[name].select(F.lit(name).alias("source"))
             for name in ("legacy_events", "platform_events", "legacy_orders", "platform_orders")]
    combined = parts[0]
    for part in parts[1:]:
        combined = combined.unionByName(part)
    return combined.groupBy("source").count()


def event_type_vocabulary(raw):
    """Event type spellings per system (the platform renamed two of them)."""
    return (raw["events"].groupBy("source_system", "event_type_raw", "event_type")
            .count().orderBy("source_system", "event_type_raw"))


def duplicate_event_ids(raw):
    """Event ids seen more than once: where the copies sit and whether they differ."""
    events = raw["events"]
    folder = F.regexp_extract("source_file", r"(ingest_date=[^/]+|year=\d{4}/month=\d{2})", 1)
    content = F.sha2(F.concat_ws("|", "session_id", F.col("customer_id").cast("string"),
                                 F.col("product_id").cast("string"), "event_type_raw",
                                 F.col("event_ts").cast("string"),
                                 F.col("price_ghs").cast("string")), SHA2_BITS)
    per_id = (events.withColumn("folder", folder).withColumn("content", content)
              .groupBy("event_id")
              .agg(F.count("*").alias("copies"),
                   F.countDistinct("content").alias("distinct_contents"),
                   F.min("event_date").alias("event_date"),
                   F.collect_set("folder").alias("folders"))
              .filter(F.col("copies") > 1))
    return (per_id.groupBy("event_date", "copies", "distinct_contents",
                           F.array_join(F.array_sort("folders"), " + ").alias("folders"))
            .count().orderBy("event_date"))


def arrival_lag(raw):
    """How long platform events took to reach the export (ingest day - event day)."""
    platform = raw["platform_events"]
    ingest_day = F.to_date(F.regexp_extract(F.col("source_file"),
                                            r"ingest_date=(\d{4}-\d{2}-\d{2})", 1))
    lag_days = F.datediff(ingest_day, F.to_date("event_ts"))
    return (platform.select(lag_days.alias("lag_days")).groupBy("lag_days").count()
            .orderBy("lag_days"))


def legacy_month_spill(raw):
    """Legacy events filed under a later month than the one they happened in."""
    legacy = raw["legacy_events"]
    folder_month = F.regexp_extract(F.col("source_file"),
                                    r"year=(\d{4})/month=(\d{2})", 0)
    event_month = F.date_format("event_ts", "'year='yyyy'/month='MM")
    return (legacy.select((folder_month != event_month).alias("filed_in_later_month"))
            .groupBy("filed_in_later_month").count())


def reexported_order_lines(raw):
    """Order lines present in more than one export, and how their status changed."""
    orders = raw["orders"].withColumn(
        "export", F.regexp_extract("source_file", r"export_date=(\d{4}-\d{2}-\d{2})", 1))
    copies = (orders.groupBy("order_id", "line_no")
              .agg(F.count("*").alias("copies"),
                   F.sort_array(F.collect_list(F.struct("export", "status")))
                    .alias("history"))
              .filter(F.col("copies") > 1))
    first_status = F.col("history")[0]["status"]
    last_status = F.element_at("history", -1)["status"]
    return (copies.groupBy(F.col("history")[0]["export"].alias("first_export"),
                           F.element_at("history", -1)["export"].alias("last_export"),
                           first_status.alias("status_first"),
                           last_status.alias("status_last"))
            .count().orderBy("first_export", "status_first", "status_last"))


def gateway_clock_offset(raw):
    """
    Seconds between a shopper's purchase click and the order time the order
    system recorded, by channel and month. A shopper clicks "buy" seconds
    before the order is stamped, so the offset should be small and positive.
    """
    purchases = (raw["events"].filter(F.col("event_type") == "purchase")
                 .groupBy("order_id").agg(F.max("event_ts").alias("click_ts")))
    lines = (raw["orders"].groupBy("order_id", "channel")
             .agg(F.min("order_ts").cast("timestamp").alias("order_ts")))
    joined = lines.join(purchases, on="order_id")
    offset = F.unix_timestamp("order_ts") - F.unix_timestamp("click_ts")
    return (joined.withColumn("offset_seconds", offset)
            .groupBy(F.date_format("order_ts", "yyyy-MM").alias("month"), "channel")
            .agg(F.count("*").alias("orders"),
                 F.percentile_approx("offset_seconds", 0.5).alias("median_offset_s"),
                 F.min("offset_seconds").alias("min_offset_s"),
                 F.max("offset_seconds").alias("max_offset_s"))
            .orderBy("month", "channel"))


def pending_by_day_of_month(raw):
    """Share of lines exported as 'pending', by how close to month-end they were ordered."""
    orders = raw["orders"]
    days_to_month_end = F.datediff(F.last_day("order_ts"), F.to_date("order_ts"))
    return (orders.withColumn("days_to_month_end", days_to_month_end)
            .groupBy("days_to_month_end")
            .agg(F.count("*").alias("lines"),
                 F.avg((F.col("status") == "pending").cast("double")).alias("pending_share"))
            .orderBy("days_to_month_end"))


def customer_id_formats(raw):
    """How each system writes customers, including anonymous shoppers."""
    legacy_events = raw["legacy_events"].select(
        F.lit("legacy events").alias("source"),
        F.when(F.col("customer_id").isNull(), "null").otherwise("number").alias("form"))
    platform_events = raw["platform_events"].select(
        F.lit("platform events").alias("source"),
        F.when(F.col("customer_id") == 0, "zero").otherwise("number").alias("form"))
    platform_orders = raw["platform_orders"].select(
        F.lit("platform orders").alias("source"),
        F.when(F.col("customer_id").rlike(transform_orders.PLATFORM_CUSTOMER_PATTERN),
               "C + 7 digits").otherwise(F.col("customer_id")).alias("form"))
    legacy_orders = raw["legacy_orders"].select(
        F.lit("legacy orders").alias("source"),
        F.when(F.col("customer_id").isNull(), "null").otherwise("number").alias("form"))
    return (legacy_events.unionByName(platform_events).unionByName(platform_orders)
            .unionByName(legacy_orders).groupBy("source", "form").count())


def price_units(raw):
    """Shown price against list price, per system: are both in cedis?"""
    products = raw["products"].select("product_id", "list_price_ghs")
    views = raw["events"].filter(F.col("event_type") == "view").join(products, "product_id")
    ratio = F.when(F.col("list_price_ghs") > 0, F.col("price_ghs") / F.col("list_price_ghs"))
    return (views.groupBy("source_system")
            .agg(F.percentile_approx(ratio, 0.5).alias("median_shown_over_list"),
                 F.min(ratio).alias("min_ratio"), F.max(ratio).alias("max_ratio")))


def hour_of_day_by_system(raw):
    """Hour-of-day shape either side of the cut-over (a time-zone shift would move it)."""
    return (raw["events"].groupBy("source_system", F.hour("event_ts").alias("hour"))
            .count().orderBy("source_system", "hour"))


def events_per_day(raw):
    """Daily event counts (the cut-over weekend shows as missing days)."""
    return raw["events"].groupBy("event_date").count().orderBy("event_date")


def files_per_folder(raw):
    """File count and size per export folder: the small-files picture."""
    files = (raw["events"].select("source_file").distinct()
             .withColumn("folder", F.regexp_extract(
                 "source_file", r"(ingest_date=[^/]+|year=\d{4}/month=\d{2})", 1))
             .withColumn("microbatch", F.col("source_file").contains("/mb-")))
    return files.groupBy("folder", "microbatch").count().orderBy("folder")


def bulk_buyers(raw):
    """Customers buying 20+ units on a line: one account, how much of revenue."""
    orders = raw["orders"]
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    bulk = (orders.filter(F.col("quantity") >= BULK_QUANTITY)
            .groupBy("customer_id")
            .agg(F.count("*").alias("bulk_lines"), F.sum(line_value).alias("bulk_value_ghs")))
    total = orders.agg(F.sum(line_value).alias("all_value_ghs"))
    basis = F.lit(f"heuristic: lines of {BULK_QUANTITY}+ units; a cut-off, "
                  "not a known customer type")
    return (bulk.crossJoin(total).withColumn("basis", basis)
            .orderBy(F.desc("bulk_lines"), "customer_id"))


def zero_price_lines(raw):
    """Lines with a unit price of zero, by promo code."""
    return (raw["orders"].filter(F.col("unit_price_ghs") == 0)
            .groupBy("promo_code").count())


def product_skew(raw):
    """Events per product: how far the best-seller is ahead (task skew)."""
    per_product = raw["events"].filter(F.col("product_id").isNotNull()).groupBy(
        "product_id").count()
    ranked = per_product.withColumn(
        "rank", F.row_number().over(Window.orderBy(F.desc("count"), "product_id")))
    total = per_product.agg(F.sum("count").alias("all_events"))
    return (ranked.filter(F.col("rank") <= TOP_PRODUCTS).crossJoin(total)
            .withColumn("share", F.when(F.col("all_events") > 0,
                                        F.col("count") / F.col("all_events")))
            .orderBy("rank"))


def outside_history(raw):
    """Events stamped outside 1 Oct 2024 - 30 Sep 2026."""
    events = raw["events"]
    before = F.col("event_date") < F.lit(settings.HISTORY_START)
    after = F.col("event_date") > F.lit(settings.HISTORY_END)
    return (events.filter(before | after)
            .groupBy("event_date", "event_type").count().orderBy("event_date"))


def cities(raw):
    """Cities in the orders (Lagos is outside Ghana)."""
    return raw["orders"].groupBy("city").count().orderBy(F.desc("count"))


CHECKS = [raw_volumes, event_type_vocabulary, duplicate_event_ids, arrival_lag,
          legacy_month_spill, reexported_order_lines, gateway_clock_offset,
          pending_by_day_of_month, customer_id_formats, price_units, hour_of_day_by_system,
          events_per_day, files_per_folder, bulk_buyers, zero_price_lines, product_skew,
          outside_history, cities]


def save(frame, folder, name):
    """Write a small check result as one CSV (they are all a few thousand rows at most)."""
    rows = frame.toPandas()
    rows.to_csv(folder / f"{name}.csv", index=False)
    return len(rows)


def run_check(check, raw, folder):
    """Run one check and save its result; returns the row count for the run log."""
    return {"rows": save(check(raw), folder, check.__name__)}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Run the data diagnosis checks.")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET)
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def write_summary(folder, run_id, dataset, summary):
    """The summary.json next to the check CSVs."""
    (folder / "summary.json").write_text(json.dumps(
        {"run_id": run_id, "dataset": dataset, "cohort": settings.COHORT,
         "checks": summary}, indent=2), encoding="utf-8")
    return {"checks": len(summary)}


def run(args):
    run_id = new_run_id(f"diagnose-{args.dataset}")
    run_log = RunLog(run_id, {"job": "diagnose", "dataset": args.dataset}, quiet=args.quiet)
    folder = EVIDENCE_ROOT / args.dataset
    spark = None
    try:
        folder.mkdir(parents=True, exist_ok=True)
        root = run_stage(run_log, "locate_dataset", raw_sources.dataset_root, args.dataset)
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        raw = run_stage(run_log, "read_raw", read_raw, spark, root)
        summary = {}
        for check in CHECKS:
            counts = run_stage(run_log, check.__name__, run_check, check, raw, folder)
            summary[check.__name__] = counts["rows"]
        run_stage(run_log, "write_summary", write_summary, folder, run_id, args.dataset, summary)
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
