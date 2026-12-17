"""
settings.py -- every setting the pipeline uses, in one place.

The pipeline's stages (run_pipeline.py and the modules it calls) take every
path, table name, tuning value and business rule from here: change a value
and every stage picks it up. The measurement and reporting jobs keep only
their own output folders and experiment parameters next to their code.
Values that come from the environment (the cohort) are read from .env
through Docker Compose, never written in this file.
"""

import datetime as dt
import os

# --------------------------------------------------------------------- inputs
# The generator writes one dataset per folder under DATA_ROOT. "history" is the
# full two-year export; "dev" is the 1/50th copy used while developing.
DATA_ROOT = "/home/jovyan/data"
DEFAULT_DATASET = "history"
COHORT = os.environ.get("COHORT", "")

# Sub-folders the generator writes inside a dataset folder.
CLICKSTREAM_DIR = "clickstream"
ORDERS_DIR = "orders"
PRODUCTS_FILE = "reference/products.parquet"
PROMOTIONS_FILE = "reference/promotions.csv"
CORRECTIONS_FILE = "corrections/finance_corrections.csv"

# -------------------------------------------------------------------- outputs
# Everything Adwoa queries lives in the Iceberg catalog "lake" (spark-defaults.conf).
CATALOG = "lake"
CURATED_NS = f"{CATALOG}.curated"
AUDIT_NS = f"{CATALOG}.audit"
MARTS_NS = f"{CATALOG}.marts"

EVENTS_TABLE = f"{CURATED_NS}.events"
ORDER_LINES_TABLE = f"{CURATED_NS}.order_lines"
PRODUCTS_TABLE = f"{CURATED_NS}.products"
PROMOTIONS_TABLE = f"{CURATED_NS}.promotions"
RECONCILIATION_TABLE = f"{AUDIT_NS}.row_reconciliation"
QUARANTINE_TABLE = f"{AUDIT_NS}.quarantine"
CORRECTIONS_LOG_TABLE = f"{AUDIT_NS}.corrections_log"
HOURLY_ACTIVITY_TABLE = f"{MARTS_NS}.hourly_activity"
PROMO_PERFORMANCE_TABLE = f"{MARTS_NS}.promo_performance"

# Where the catalog "lake" keeps its tables. The full history uses the
# warehouse spark-defaults.conf names; any other dataset (dev, scale copies)
# gets its own folder, so a development run can never overwrite or mix with
# the tables Adwoa reads (order ids repeat between generated datasets).
WAREHOUSE_ROOT = "/home/jovyan/lake"
CATALOG_WAREHOUSE_KEY = f"spark.sql.catalog.{CATALOG}.warehouse"


def warehouse_for(dataset):
    """Warehouse folder of the catalog for one generated dataset."""
    if dataset == DEFAULT_DATASET:
        return f"{WAREHOUSE_ROOT}/warehouse"
    return f"{WAREHOUSE_ROOT}/warehouse_{dataset}"


# Local folders inside this repository (mounted at /home/jovyan/work).
WORK_ROOT = "/home/jovyan/work"
RUN_LOG_DIR = f"{WORK_ROOT}/evidence/run_logs"
# Where Spark writes its event logs (spark.eventLog.dir in spark-defaults.conf).
SPARK_EVENT_LOG_DIR = "/home/jovyan/lake/spark-events"
BYTES_PER_MIB = 2**20                # measurements report sizes in MiB

# ------------------------------------------------------------ history calendar
# The brief's history window, inclusive at both ends.
HISTORY_START = dt.date(2024, 10, 1)
HISTORY_END = dt.date(2026, 9, 30)

# Events reach the export days after they happen (late arrivals). A month's
# events are read from its own export folders plus this many days of the next
# month. Genuine late arrivals reach 4 days
# (evidence/diagnosis/history/arrival_lag.csv; its 5-7 day lags are the
# February re-sends, data_findings.md F-05 and F-08). 10 keeps a wide margin,
# and the full-rebuild reconciliation fails loudly if an event ever arrives
# later than this.
LATE_ARRIVAL_DAYS = 10

# Order exports switched to the platform's layout (customer_id as "C0001234")
# from this export date on (data_findings.md).
PLATFORM_ORDER_EXPORTS_FROM = dt.date(2025, 8, 2)

# All timestamps are stored in UTC. Ghana's local time is UTC+0 with no
# daylight saving, so "local" promotion times equal UTC times.
SESSION_TIME_ZONE = "UTC"

# ------------------------------------------------------------ business rules
# The storefront platform changed in mid-2025 and renamed event types. Both
# vocabularies map onto one curated vocabulary (left: as exported).
EVENT_TYPE_MAP = {
    "page_view": "view",
    "view": "view",
    "search": "search",
    "cart_add": "cart_add",
    "add_to_cart": "cart_add",
    "wishlist": "wishlist",
    "purchase": "purchase",
}

# Order statuses the exports use. Lines with any other value are quarantined.
KNOWN_ORDER_STATUSES = ("delivered", "cancelled", "returned", "pending")

# The promotion calendar's word for "every category", and the label the
# hourly table uses for its all-categories rows.
ALL_CATEGORIES = "ALL"

# Event types counted in the promotion figures (views, cart adds, purchases).
COUNTED_EVENT_TYPES = ("view", "cart_add", "purchase")

# A promotion's discount must be a percentage.
MAX_DISCOUNT_PCT = 100

# Lines that count towards revenue. Cancelled and returned lines did not keep
# the money; pending lines are counted but flagged (data_findings.md F-06).
REVENUE_STATUSES = ("delivered", "pending")

# The payment gateway stamped app orders one hour late for part of the history
# (data_findings.md F-01). The window below is the one measured from the data.
GATEWAY_SHIFT_CHANNEL = "app"
GATEWAY_SHIFT_SECONDS = 3600
GATEWAY_SHIFT_FROM = dt.date(2025, 3, 1)
GATEWAY_SHIFT_UNTIL = dt.date(2026, 4, 30)

# Plausible ranges. Values outside them are quarantined with a reason, never
# silently dropped or clipped.
MIN_QUANTITY = 1
MIN_LINE_NO = 1                     # order lines are numbered from 1
ORDER_ID_PATTERN = r"^KK-\d+$"     # every system writes KK- and a number
# Sales channels in the order exports. The gateway clock fix keys on "app",
# so a renamed channel must stop being trusted rather than pass unnoticed.
KNOWN_CHANNELS = ("app", "web", "whatsapp")
MAX_QUANTITY = 500                  # the largest reseller orders are 200 units
MAX_UNIT_PRICE_GHS = 20_000         # dearest catalogue item is under GH₵10,000
MIN_CUSTOMER_ID = 1
MAX_CUSTOMER_ID = 9_999_999         # platform exports write "C" + 7 digits

# If more than this share of a month's rows fail the checks above, the run
# stops instead of quarantining them: a column that kept its name but changed
# meaning (pesewas instead of cedis, a new status vocabulary) breaks most rows
# at once, while genuine bad rows are rare (zero in the cohort's history).
QUARANTINE_ALARM_SHARE = 0.01

# Comparable ordinary days for a promotion's baseline: the same weekday and the
# same clock window, this many weeks before and after the promotion.
BASELINE_WEEKS_EACH_SIDE = 4
# The cut-over weekend before the platform went live on 14 July 2025: 258 and
# 87 events against about 120,000 on an ordinary day (data_findings.md,
# "Looked wrong, is not wrong"). Not ordinary days, so never a baseline.
CUTOVER_DAYS = (dt.date(2025, 7, 12), dt.date(2025, 7, 13))
# The two Black Friday promotions share this code prefix; every other
# promotion is a flash sale (two hours, one category).
BLACK_FRIDAY_PREFIX = "BLACKFRI"
# The one account that buys in bulk at normal prices (data_findings.md F-07,
# evidence/diagnosis/history/bulk_buyers.csv).
BULK_CUSTOMER_ID = 100_001

# ------------------------------------------------------------- Spark tuning
# Each value is settled by a measurement in runtime_report.md (evidence/tuning/).
# A full rebuild commits this many months at a time (a single-month run is
# always one month). Fewer, larger jobs spread Spark's fixed per-job costs.
FULL_REBUILD_MONTHS_PER_BATCH = 3
SPARK_MASTER = "local[4]"            # the container is pinned to 4 CPUs
SHUFFLE_PARTITIONS = 16              # Spark's default is 200
ADAPTIVE_EXECUTION = True
MAX_PARTITION_BYTES = "16m"          # 128m gave 4-5 tasks a month on 4 CPUs
# Spark charges every file this much when packing files into tasks. With the
# default 4m, August 2025's 3,936 small micro-batch files went about 4 to a
# 16m task (984 tasks); 256k packs about 56 (70 tasks;
# evidence/tuning/20261214T163800Z-tuning-2025-08.json).
OPEN_COST_IN_BYTES = "256k"
# Spark lists the input files of a read with a distributed job, one task per
# path, once a read names more than spark.sql.sources.parallelPartitionDiscovery
# .threshold paths (default 32). July-September 2025 names 8,555 micro-batch
# files, and that listing job took 62 s of the final rebuild (stage 156 in
# evidence/spark_ui/final_rebuild.json); listed in the driver they take
# seconds (evidence/tuning/20261216T145620Z-listing.json).
# The value only has to exceed the 9,254 raw export files of the history.
PARALLEL_LISTING_THRESHOLD = 100_000
TARGET_FILE_SIZE_BYTES = 128 * 1024 * 1024   # Iceberg write.target-file-size-bytes
PARQUET_COMPRESSION = "zstd"
# Deal legacy rows out evenly before processing: the legacy exporter's
# million-row row groups cannot be split across tasks (runtime_report.md).
SPREAD_LEGACY_ROW_GROUPS = False

# Time travel kept for audits: snapshots younger than this are never expired
# (jobs/maintain_tables.py), and the tables carry the same age as their own
# expiry property (jobs/tables.py).
SNAPSHOT_RETENTION_HOURS = 7 * 24        # one week
MILLISECONDS_PER_HOUR = 3600 * 1000

# Iceberg write distribution: "none" lets every task write its own files.
WRITE_DISTRIBUTION_MODE = "none"
