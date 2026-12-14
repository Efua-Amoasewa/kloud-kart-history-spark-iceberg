"""
transform_orders.py -- raw order-line exports to one clean shape.

    read_legacy / read_platform  ->  unify  ->  keep_latest_export
        ->  correct_gateway_clock  ->  add_category  ->  label_problems

Built-in Spark functions only. Revenue stays DECIMAL from the export to the
curated table. Corrections from Finance are applied later by corrections.py,
so the export's own discount is kept in discount_ghs_recorded and is never
overwritten.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

import schemas
import settings

CURATED_ORDER_COLUMNS = [
    "order_id", "line_no", "customer_id", "product_id", "category", "quantity",
    "unit_price_ghs", "gross_ghs", "discount_ghs_recorded", "discount_ghs",
    "net_revenue_ghs", "promo_code", "order_ts", "order_ts_recorded", "order_date",
    "clock_corrected", "channel", "city", "status", "status_is_final",
    "exported_at", "source_system", "source_file",
]

# Platform exports write customer ids as "C" plus 7 digits, e.g. C0001234.
PLATFORM_CUSTOMER_PATTERN = r"^C(\d{7})$"


def read_legacy(spark, files):
    return (spark.read.schema(schemas.LEGACY_ORDERS_SCHEMA).parquet(*files)
            .withColumn("source_file", F.col("_metadata.file_path")))


def read_platform(spark, files):
    return (spark.read.schema(schemas.PLATFORM_ORDERS_SCHEMA).parquet(*files)
            .withColumn("source_file", F.col("_metadata.file_path")))


def unify(legacy, platform):
    """Both export layouts in one shape, customer_id as a number in both."""
    frames = []
    if legacy is not None:
        frames.append(legacy.withColumn("source_system", F.lit("legacy")))
    if platform is not None:
        digits = F.regexp_extract("customer_id", PLATFORM_CUSTOMER_PATTERN, 1)
        parsed = F.when(digits != "", digits.cast("long"))
        frames.append(platform
                      .withColumn("customer_id_text", F.col("customer_id"))
                      .withColumn("customer_id", parsed)
                      .drop("customer_id_text")
                      .withColumn("source_system", F.lit("platform")))
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame)
    return combined


def keep_latest_export(lines):
    """
    One row per (order_id, line_no): the most recent export wins.

    November 2025 was exported twice (data_findings.md F-02); the later
    re-export carries final statuses. Returns (kept, superseded) so the
    reconciliation can count the superseded copies.
    """
    newest_first = Window.partitionBy("order_id", "line_no").orderBy(
        F.col("exported_at").desc(), F.col("source_file").desc())
    ranked = lines.withColumn("export_rank", F.row_number().over(newest_first))
    kept = ranked.filter(F.col("export_rank") == 1).drop("export_rank")
    superseded = ranked.filter(F.col("export_rank") > 1).drop("export_rank")
    return kept, superseded


def correct_gateway_clock(lines):
    """
    Undo the payment gateway's one-hour clock error on app orders.

    For app orders in the measured window (data_findings.md F-03), the
    recorded order time is one hour after the shopper's purchase click. The
    recorded time is kept in order_ts_recorded; order_ts is the corrected one.
    """
    shifted_back = F.col("order_ts") - F.expr(f"INTERVAL {settings.GATEWAY_SHIFT_SECONDS} SECONDS")
    true_day = F.to_date(shifted_back)
    affected = ((F.col("channel") == settings.GATEWAY_SHIFT_CHANNEL)
                & true_day.between(F.lit(settings.GATEWAY_SHIFT_FROM),
                                   F.lit(settings.GATEWAY_SHIFT_UNTIL)))
    return (lines
            .withColumn("order_ts_recorded", F.col("order_ts").cast("timestamp"))
            .withColumn("order_ts", F.when(affected, shifted_back).otherwise(F.col("order_ts"))
                        .cast("timestamp"))
            .withColumn("clock_corrected", affected)
            .withColumn("order_date", F.to_date("order_ts"))
            .withColumn("exported_at", F.col("exported_at").cast("timestamp")))


def add_money_columns(lines):
    """Gross, recorded discount, effective discount and net revenue, all decimal."""
    gross = (F.col("quantity").cast(schemas.MONEY) * F.col("unit_price_ghs")).cast(schemas.MONEY)
    return (lines
            .withColumn("gross_ghs", gross)
            .withColumn("discount_ghs_recorded", F.col("discount_ghs"))
            .withColumn("net_revenue_ghs", (gross - F.col("discount_ghs")).cast(schemas.MONEY))
            .withColumn("status_is_final", F.col("status") != "pending"))


def add_category(lines, products):
    catalogue = products.select("product_id", "category",
                                F.lit(True).alias("in_catalogue"))
    return lines.join(F.broadcast(catalogue), on="product_id", how="left")


def label_problems(lines):
    """quarantine_reason: null for a good line, else the first rule it breaks."""
    reason = (
        F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), F.lit("missing_key"))
         .when(F.col("order_ts").isNull(), F.lit("missing_order_ts"))
         .when(F.col("customer_id").isNull(), F.lit("unreadable_customer_id"))
         .when(~F.col("customer_id").between(settings.MIN_CUSTOMER_ID, settings.MAX_CUSTOMER_ID),
               F.lit("customer_id_out_of_range"))
         .when(F.col("in_catalogue").isNull(), F.lit("product_not_in_catalogue"))
         .when(~F.col("quantity").between(settings.MIN_QUANTITY, settings.MAX_QUANTITY),
               F.lit("quantity_out_of_range"))
         .when((F.col("unit_price_ghs") < 0)
               | (F.col("unit_price_ghs") > settings.MAX_UNIT_PRICE_GHS),
               F.lit("unit_price_out_of_range"))
         .when(F.col("discount_ghs") < 0, F.lit("negative_discount"))
         .when(F.col("discount_ghs") > F.col("gross_ghs"), F.lit("discount_above_line_value"))
         .when(~F.col("status").isin(*settings.KNOWN_ORDER_STATUSES), F.lit("unknown_status"))
    )
    return lines.withColumn("quarantine_reason", reason)


def in_window(lines, start_day, end_day):
    return lines.filter((F.col("order_ts") >= F.lit(start_day).cast("timestamp"))
                        & (F.col("order_ts") < F.lit(end_day).cast("timestamp")))


def curated_columns(lines):
    return lines.select(*CURATED_ORDER_COLUMNS)
