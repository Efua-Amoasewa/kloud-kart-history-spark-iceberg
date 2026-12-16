"""
transform_events.py -- raw clickstream to one clean, de-duplicated shape.

Built-in Spark functions only (no Python UDFs on the hot path). Each step is
a named function so the orchestrator, the tests and a reader can follow the
same order:

    read_legacy / read_platform  ->  unify  ->  reference.add_category  ->  label_problems
        ->  split valid / quarantined  ->  repeated_event_ids / drop_exact_resends

Every row that does not reach the curated table leaves with a reason
(quarantine) or is counted as a duplicate, so the reconciliation can account
for every raw row.
"""

from pyspark.sql import functions as F

import schemas
import settings

# Columns of the curated events table, in order.
CURATED_EVENT_COLUMNS = [
    "event_id", "session_id", "customer_id", "is_anonymous", "product_id",
    "category", "event_type", "event_ts", "event_date", "price_ghs", "device",
    "city", "referrer", "order_id", "app_version", "source_system", "source_file",
]

PESEWAS_PER_CEDI = 100
CEDI_DECIMALS = 2          # money is kept to the pesewa: two decimal places


def raw_time_filter(column, start_day, end_day, zoned):
    """
    [start_day, end_day) on a raw timestamp column, written in the column's own
    type so Spark can push it into the Parquet reader and skip row groups whose
    min/max times cannot match. zoned=False for the legacy no-zone clock.
    """
    target = "timestamp" if zoned else "timestamp_ntz"
    return ((F.col(column) >= F.lit(start_day).cast(target))
            & (F.col(column) < F.lit(end_day).cast(target)))


def read_legacy(spark, files, start_day=None, end_day=None):
    """
    Legacy clickstream files, read with their explicit schema; with a period,
    only rows inside it (the exact same rows in_window keeps, since legacy
    wall-clock time is UTC).
    """
    frame = spark.read.schema(schemas.LEGACY_EVENTS_SCHEMA).parquet(*files)
    if start_day is not None:
        frame = frame.filter(raw_time_filter("event_ts", start_day, end_day, zoned=False))
    return frame.withColumn("source_file", F.col("_metadata.file_path"))


def read_platform(spark, files, start_day=None, end_day=None):
    """Platform clickstream files, read with their explicit schema (optionally one period)."""
    frame = spark.read.schema(schemas.PLATFORM_EVENTS_SCHEMA).parquet(*files)
    if start_day is not None:
        frame = frame.filter(raw_time_filter("event_ts", start_day, end_day, zoned=True))
    return frame.withColumn("source_file", F.col("_metadata.file_path"))


def event_type_lookup():
    """settings.EVENT_TYPE_MAP as a Spark map literal (raw type -> curated type)."""
    pairs = []
    for raw_type, curated_type in settings.EVENT_TYPE_MAP.items():
        pairs.extend([F.lit(raw_type), F.lit(curated_type)])
    return F.create_map(*pairs)


def unify_legacy(legacy):
    """Legacy columns -> curated columns (cedis as decimal, UTC time, null = anonymous)."""
    return legacy.select(
        "event_id", "session_id",
        F.col("customer_id"),
        F.col("customer_id").isNull().alias("is_anonymous"),
        "product_id",
        F.col("event_type").alias("event_type_raw"),
        # The legacy clock had no zone; Kloud Kart's servers ran on Ghana time,
        # which is UTC+0, so the wall-clock value is already UTC.
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        F.round(F.col("price_ghs"), CEDI_DECIMALS).cast(schemas.MONEY).alias("price_ghs"),
        "device", "city", "referrer", "order_id",
        F.lit(None).cast("string").alias("app_version"),
        F.lit("legacy").alias("source_system"),
        "source_file",
    )


def unify_platform(platform):
    """Platform columns -> curated columns (pesewas to cedis, 0 = anonymous)."""
    anonymous = F.col("customer_id") == 0
    price_cedis = F.col("price_pesewas").cast(schemas.MONEY) / PESEWAS_PER_CEDI
    return platform.select(
        "event_id", "session_id",
        F.when(anonymous, F.lit(None).cast("long")).otherwise(F.col("customer_id"))
         .alias("customer_id"),
        anonymous.alias("is_anonymous"),
        "product_id",
        F.col("event_type").alias("event_type_raw"),
        "event_ts",
        price_cedis.cast(schemas.MONEY).alias("price_ghs"),
        "device", "city", "referrer", "order_id", "app_version",
        F.lit("platform").alias("source_system"),
        "source_file",
    )


def unify(legacy, platform):
    """Both systems in one shape, with the curated event type (no category yet)."""
    frames = []
    if legacy is not None:
        frames.append(unify_legacy(legacy))
    if platform is not None:
        frames.append(unify_platform(platform))
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame)
    return (combined
            .withColumn("event_type", event_type_lookup()[F.col("event_type_raw")])
            .withColumn("event_date", F.to_date("event_ts")))


def label_problems(events):
    """
    Add quarantine_reason: null for a good row, else the first rule it breaks.

    Searches legitimately have no product and no price, so they are not
    flagged for those (data_findings.md, "looked wrong, is not wrong").
    """
    needs_product = F.col("event_type").isin("view", "cart_add", "wishlist", "purchase")
    reason = (
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id"))
         .when(F.col("event_type").isNull(), F.lit("unknown_event_type"))
         .when(needs_product & F.col("product_id").isNull(), F.lit("missing_product"))
         .when(needs_product & F.col("in_catalogue").isNull(), F.lit("product_not_in_catalogue"))
         .when(F.col("price_ghs") < 0, F.lit("negative_price"))
         .when(F.col("price_ghs") > settings.MAX_UNIT_PRICE_GHS, F.lit("price_out_of_range"))
         # A null customer is an anonymous shopper and passes (a test on null
         # is null, not true).
         .when((F.col("customer_id") < settings.MIN_CUSTOMER_ID)
               | (F.col("customer_id") > settings.MAX_CUSTOMER_ID),
               F.lit("invalid_customer_id"))
    )
    return events.withColumn("quarantine_reason", reason)


def in_window(events, start_day, end_day):
    """Rows whose event happened in [start_day, end_day)."""
    return events.filter((F.col("event_ts") >= F.lit(start_day).cast("timestamp"))
                         & (F.col("event_ts") < F.lit(end_day).cast("timestamp")))


def repeated_event_ids(events):
    """
    Event ids that occur more than once, with the file whose copy is kept
    (the earliest, so reruns are deterministic) and how many copies go.

    Only the id and file name are shuffled, not whole rows. The result is
    joined back without a broadcast hint, so Spark broadcasts it when it is
    small and switches to a shuffled join when it is not.
    """
    return (events.groupBy("event_id")
            .agg(F.count(F.lit(1)).alias("copies"),
                 F.min("source_file").alias("kept_file"))
            .filter(F.col("copies") > 1))


def drop_exact_resends(events, repeated):
    """
    Keep one row per event_id.

    The platform re-sent events of 9-13 February 2026 in a later folder
    (data_findings.md F-05). The diagnosis found every copy identical in the
    six columns it compares (session, customer, product, event type, time
    and price; diagnose.duplicate_event_ids), so keeping the copy from the
    earliest file changes none of the figures built from them.
    `repeated` comes from repeated_event_ids(); rows whose id is not in it
    pass straight through.
    """
    keep = F.col("kept_file").isNull() | (F.col("source_file") == F.col("kept_file"))
    return (events.join(repeated.select("event_id", "kept_file"), on="event_id", how="left")
            .filter(keep)
            .drop("kept_file"))


def curated_columns(events):
    """The curated table's columns, in its order."""
    return events.select(*CURATED_EVENT_COLUMNS)
