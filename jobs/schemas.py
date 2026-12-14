"""
schemas.py -- the explicit schema of every raw source.

The brief forbids schema inference and schema merging on the raw exports, so
every read in this pipeline passes one of these. The exports come from two
storefront systems (legacy before the July 2025 cut-over, platform after),
and each system wrote its own column names and types, so each gets its own
schema. contracts.py compares every raw file's footer against these before
anything is read, and stops the run if a file does not match.
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

# Money is exported as DECIMAL(12,2) in the order system; it stays decimal so
# sums never pick up floating-point error.
MONEY = DecimalType(12, 2)

# Clickstream written by the legacy storefront (folders year=YYYY/month=MM).
# event_ts has no time zone; customer_id is null for anonymous shoppers;
# prices are cedis as floating point.
LEGACY_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("session_id", StringType()),
    StructField("customer_id", LongType()),
    StructField("product_id", IntegerType()),
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampNTZType()),
    StructField("price_ghs", DoubleType()),
    StructField("device", StringType()),
    StructField("city", StringType()),
    StructField("referrer", StringType()),
    StructField("order_id", StringType()),
])

# Clickstream written by the new platform (folders ingest_date=YYYY-MM-DD).
# event_ts is UTC; customer_id is 0 for anonymous shoppers; prices are
# whole pesewas; app_version is new.
PLATFORM_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("session_id", StringType()),
    StructField("customer_id", LongType()),
    StructField("product_id", IntegerType()),
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("price_pesewas", LongType()),
    StructField("device", StringType()),
    StructField("city", StringType()),
    StructField("referrer", StringType()),
    StructField("order_id", StringType()),
    StructField("app_version", StringType()),
])


def order_lines_schema(customer_id_type):
    """Order-line export schema; only the customer_id type differs by system."""
    return StructType([
        StructField("order_id", StringType()),
        StructField("line_no", IntegerType()),
        StructField("customer_id", customer_id_type),
        StructField("product_id", IntegerType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price_ghs", MONEY),
        StructField("discount_ghs", MONEY),
        StructField("promo_code", StringType()),
        StructField("order_ts", TimestampNTZType()),
        StructField("channel", StringType()),
        StructField("city", StringType()),
        StructField("status", StringType()),
        StructField("exported_at", TimestampNTZType()),
    ])


# Legacy order exports carry customer_id as a number (1234); platform exports,
# from export_date 2025-08-02, as text ("C0001234").
LEGACY_ORDERS_SCHEMA = order_lines_schema(LongType())
PLATFORM_ORDERS_SCHEMA = order_lines_schema(StringType())

PRODUCTS_SCHEMA = StructType([
    StructField("product_id", IntegerType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("subcategory", StringType()),
    StructField("brand", StringType()),
    StructField("list_price_ghs", MONEY),
    StructField("launched_on", DateType()),
])

# The two CSV files are read as text first, so a malformed value becomes a
# quarantined row with a reason instead of a silent null from a failed cast.
PROMOTIONS_CSV_SCHEMA = StructType([
    StructField("promo_code", StringType()),
    StructField("promo_name", StringType()),
    StructField("category", StringType()),
    StructField("hero_product_id", StringType()),
    StructField("discount_pct", StringType()),
    StructField("starts_at_local", StringType()),
    StructField("ends_at_local", StringType()),
])

CORRECTIONS_CSV_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("line_no", StringType()),
    StructField("correct_discount_ghs", StringType()),
    StructField("reason", StringType()),
    StructField("raised_on", StringType()),
])
