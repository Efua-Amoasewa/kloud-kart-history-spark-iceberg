"""
tables.py -- the Iceberg tables Adwoa and Module 5B read, created once.

Every statement is CREATE ... IF NOT EXISTS: the pipeline never drops its own
tables, so a rerun keeps the snapshot history an auditor needs. Layout
choices (partitioning, file size, compression) are argued in
decisions/ADR-002-curated-table-layout.md and measured in runtime_report.md.
"""

import settings

# Table properties shared by every curated table.
COMMON_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": settings.PARQUET_COMPRESSION,
    "write.target-file-size-bytes": str(settings.TARGET_FILE_SIZE_BYTES),
    # Each task writes its own files. Iceberg's default ("hash") sends every
    # row of a partition to one task, and a month is one partition, so one
    # task wrote the whole month while three CPUs idled (runtime_report.md).
    "write.distribution-mode": settings.WRITE_DISTRIBUTION_MODE,
    # Iceberg's default is 5 days; set to the same one-week window that
    # jobs/maintain_tables.py keeps for time travel, so any other expiry
    # agrees with it.
    "history.expire.max-snapshot-age-ms": str(settings.SNAPSHOT_RETENTION_HOURS
                                              * settings.MILLISECONDS_PER_HOUR),
}


def table_without_catalog(table):
    """'lake.curated.events' -> 'curated.events', the form Iceberg procedures take."""
    return table.split(".", 1)[1]


def properties_sql(extra=None):
    merged = dict(COMMON_PROPERTIES)
    if extra:
        merged.update(extra)
    pairs = ", ".join(f"'{key}' = '{value}'" for key, value in merged.items())
    return f"TBLPROPERTIES ({pairs})"


EVENTS_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.EVENTS_TABLE} (
    event_id       STRING    COMMENT 'Unique per event across both storefront systems',
    session_id     STRING,
    customer_id    BIGINT    COMMENT 'Null for anonymous shoppers (both systems)',
    is_anonymous   BOOLEAN,
    product_id     INT       COMMENT 'Null for searches',
    category       STRING    COMMENT 'From the product catalogue; null for searches',
    event_type     STRING    COMMENT 'view, search, cart_add, wishlist or purchase',
    event_ts       TIMESTAMP COMMENT 'When the shopper acted, UTC (= Ghana time)',
    event_date     DATE,
    price_ghs      DECIMAL(12,2) COMMENT 'Price shown to the shopper, cedis',
    device         STRING,
    city           STRING,
    referrer       STRING,
    order_id       STRING    COMMENT 'Set on purchase events only',
    app_version    STRING    COMMENT 'Platform app events only',
    source_system  STRING    COMMENT 'legacy or platform storefront',
    source_file    STRING    COMMENT 'Raw export file the row came from'
)
USING iceberg
PARTITIONED BY (months(event_ts))
{properties_sql()}
"""

ORDER_LINES_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.ORDER_LINES_TABLE} (
    order_id               STRING,
    line_no                INT,
    customer_id            BIGINT,
    product_id             INT,
    category               STRING,
    quantity               INT,
    unit_price_ghs         DECIMAL(12,2),
    gross_ghs              DECIMAL(12,2) COMMENT 'quantity x unit price',
    discount_ghs_recorded  DECIMAL(12,2) COMMENT 'Discount as the order system exported it',
    discount_ghs           DECIMAL(12,2) COMMENT 'Discount after Finance corrections',
    net_revenue_ghs        DECIMAL(12,2) COMMENT 'gross_ghs - discount_ghs',
    promo_code             STRING,
    order_ts               TIMESTAMP     COMMENT 'Order time, UTC, gateway clock error removed',
    order_ts_recorded      TIMESTAMP     COMMENT 'Order time exactly as exported',
    order_date             DATE,
    clock_corrected        BOOLEAN       COMMENT 'True where order_ts was moved back one hour',
    channel                STRING,
    city                   STRING,
    status                 STRING,
    status_is_final        BOOLEAN       COMMENT 'False for pending lines',
    exported_at            TIMESTAMP,
    source_system          STRING,
    source_file            STRING
)
USING iceberg
PARTITIONED BY (months(order_ts))
{properties_sql()}
"""

PRODUCTS_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.PRODUCTS_TABLE} (
    product_id      INT,
    product_name    STRING,
    category        STRING,
    subcategory     STRING,
    brand           STRING,
    list_price_ghs  DECIMAL(12,2),
    launched_on     DATE
)
USING iceberg
{properties_sql()}
"""

PROMOTIONS_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.PROMOTIONS_TABLE} (
    promo_code       STRING,
    promo_name       STRING,
    category         STRING COMMENT 'A product category, or ALL',
    hero_product_id  INT,
    discount_pct     INT,
    starts_at        TIMESTAMP COMMENT 'Ghana time = UTC',
    ends_at          TIMESTAMP COMMENT 'Exclusive end',
    window_hours     INT
)
USING iceberg
{properties_sql()}
"""

QUARANTINE_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.QUARANTINE_TABLE} (
    source             STRING COMMENT 'events, order_lines or promotions',
    period             STRING COMMENT 'YYYY-MM the row belongs to, or ALL',
    quarantine_reason  STRING,
    row_key            STRING,
    source_file        STRING,
    raw_row            STRING COMMENT 'The row as JSON after conversion to curated units (cedis, UTC, curated event type)',
    run_id             STRING
)
USING iceberg
PARTITIONED BY (source)
{properties_sql()}
"""

RECONCILIATION_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.RECONCILIATION_TABLE} (
    source         STRING,
    period         STRING,
    stage          STRING COMMENT 'Step of the pipeline the count was taken at',
    row_count      BIGINT,
    run_id         STRING,
    recorded_at    TIMESTAMP
)
USING iceberg
{properties_sql()}
"""

CORRECTIONS_LOG_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.CORRECTIONS_LOG_TABLE} (
    order_id               STRING,
    line_no                INT,
    correct_discount_ghs   DECIMAL(12,2),
    reason                 STRING,
    raised_on              DATE,
    outcome                STRING COMMENT 'One of the seven outcomes listed in corrections.py',
    discount_before_ghs    DECIMAL(12,2),
    run_id                 STRING
)
USING iceberg
{properties_sql()}
"""

HOURLY_ACTIVITY_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.HOURLY_ACTIVITY_TABLE} (
    hour_ts           TIMESTAMP COMMENT 'Start of the hour, UTC',
    category          STRING    COMMENT 'Product category, or ALL for every category',
    views             BIGINT,
    cart_adds         BIGINT,
    purchases         BIGINT,
    orders            BIGINT    COMMENT 'Distinct orders with a delivered or pending line',
    lines             BIGINT    COMMENT 'Delivered or pending order lines',
    gross_ghs         DECIMAL(18,2),
    discount_ghs      DECIMAL(18,2),
    net_revenue_ghs   DECIMAL(18,2),
    pending_lines     BIGINT    COMMENT 'Lines whose final status was not yet known'
)
USING iceberg
PARTITIONED BY (months(hour_ts))
{properties_sql()}
"""

PROMO_PERFORMANCE_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.PROMO_PERFORMANCE_TABLE} (
    promo_code             STRING,
    promo_name             STRING,
    category               STRING,
    discount_pct           INT,
    starts_at              TIMESTAMP,
    ends_at                TIMESTAMP,
    views                  BIGINT,
    cart_adds              BIGINT,
    purchases              BIGINT,
    orders                 BIGINT,
    net_revenue_ghs        DECIMAL(18,2),
    discount_ghs           DECIMAL(18,2),
    baseline_windows       INT     COMMENT 'Ordinary days the baseline is the median of',
    baseline_views         DOUBLE,
    baseline_cart_adds     DOUBLE,
    baseline_purchases     DOUBLE,
    baseline_orders        DOUBLE,
    baseline_net_revenue_ghs DOUBLE,
    lift_orders_pct        DOUBLE,
    lift_net_revenue_pct   DOUBLE,
    extra_net_revenue_ghs  DOUBLE  COMMENT 'net revenue minus baseline net revenue',
    pending_share          DOUBLE  COMMENT 'Share of the window''s lines still pending'
)
USING iceberg
{properties_sql()}
"""

ALL_DDL = [EVENTS_DDL, ORDER_LINES_DDL, PRODUCTS_DDL, PROMOTIONS_DDL, QUARANTINE_DDL,
           RECONCILIATION_DDL, CORRECTIONS_LOG_DDL, HOURLY_ACTIVITY_DDL,
           PROMO_PERFORMANCE_DDL]


# Every table the pipeline owns: all carry the common properties, and
# jobs/maintain_tables.py maintains every one of them.
ALL_TABLES = [
    settings.EVENTS_TABLE, settings.ORDER_LINES_TABLE, settings.PRODUCTS_TABLE,
    settings.PROMOTIONS_TABLE, settings.QUARANTINE_TABLE, settings.RECONCILIATION_TABLE,
    settings.CORRECTIONS_LOG_TABLE, settings.HOURLY_ACTIVITY_TABLE,
    settings.PROMO_PERFORMANCE_TABLE,
]


def create_all(spark):
    """
    Create the namespaces and every table that does not exist yet, then make
    sure existing tables carry the current common properties (a metadata-only
    change: no data file is rewritten and no snapshot is added).
    """
    for namespace in (settings.CURATED_NS, settings.AUDIT_NS, settings.MARTS_NS):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    for ddl in ALL_DDL:
        spark.sql(ddl)
    current = ", ".join(f"'{key}' = '{value}'" for key, value in COMMON_PROPERTIES.items()
                        if key != "format-version")
    for table in ALL_TABLES:
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({current})")
