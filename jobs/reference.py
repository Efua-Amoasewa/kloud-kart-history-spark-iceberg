"""
reference.py -- the product catalogue and marketing's promotion calendar.

Both are small (1,200 products and 74 promotions in cohort_1), so each run replaces
them whole. They are still validated: a promotion with an unreadable time or
an unknown category would silently drop out of Nana's table, so such rows are
quarantined with a reason instead.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

import contracts
import schemas
import settings

PROMO_TIME_FORMAT = "yyyy-MM-dd HH:mm"
SECONDS_PER_HOUR = 3600


def read_products(spark, root):
    path = str(root / settings.PRODUCTS_FILE)
    contracts.check_parquet_files([path], schemas.PRODUCTS_SCHEMA, "products", None)
    return spark.read.schema(schemas.PRODUCTS_SCHEMA).parquet(path)


def check_products(products):
    """Stop if product ids repeat: every join on product_id would double rows."""
    duplicated = products.groupBy("product_id").count().filter(F.col("count") > 1).count()
    if duplicated:
        raise ValueError(f"{duplicated} product_id values repeat in the catalogue; "
                         f"joins would double-count order lines. Stopping.")
    return products


def add_category(rows, products):
    """
    Each row's product category from the catalogue, plus in_catalogue (null
    when the product is unknown). Used for events and order lines alike; the
    catalogue is 1,200 rows, so it is broadcast.
    """
    catalogue = products.select("product_id", "category",
                                F.lit(True).alias("in_catalogue"))
    return rows.join(F.broadcast(catalogue), on="product_id", how="left")


def read_promotions(spark, root):
    path = str(root / settings.PROMOTIONS_FILE)
    contracts.check_csv_header(path, schemas.PROMOTIONS_CSV_SCHEMA, "promotions")
    return (spark.read.schema(schemas.PROMOTIONS_CSV_SCHEMA)
            .option("header", True).option("mode", "PERMISSIVE")
            .csv(path)
            .withColumn("source_file", F.lit(path)))


def parse_promotions(raw_promotions, products):
    """Typed promotions plus a quarantine_reason for any row that cannot be used."""
    # Nulls are left out of the list: `isin` with a null in its list is null
    # (not false) for every unknown value, which would let those rows pass.
    categories = [row["category"] for row in products.select("category").distinct().collect()
                  if row["category"] is not None]
    hero_products = products.select(F.col("product_id").alias("hero_product_id_int"),
                                    F.lit(True).alias("hero_in_catalogue"))
    starts = F.to_timestamp("starts_at_local", PROMO_TIME_FORMAT)
    ends = F.to_timestamp("ends_at_local", PROMO_TIME_FORMAT)
    seconds_long = F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at")
    # The hourly mart sums whole hours, so a window must start on the hour and
    # last whole hours; one that does not would silently match no hour.
    whole_hours = ((F.minute("starts_at") == 0) & (F.second("starts_at") == 0)
                   & (seconds_long % SECONDS_PER_HOUR == 0))
    # A code listed twice would be summed into one window and joined twice;
    # which copy is right cannot be known, so every copy is quarantined.
    same_code = Window.partitionBy("promo_code")
    typed = (raw_promotions
             .withColumn("starts_at", starts)
             .withColumn("ends_at", ends)
             .withColumn("hero_product_id_int", F.col("hero_product_id").try_cast("int"))
             .withColumn("discount_pct_int", F.col("discount_pct").try_cast("int"))
             .withColumn("code_copies", F.count(F.lit(1)).over(same_code))
             .join(F.broadcast(hero_products), on="hero_product_id_int", how="left"))
    reason = (
        F.when(F.col("promo_code").isNull(), F.lit("missing_promo_code"))
         .when(F.col("code_copies") > 1, F.lit("duplicate_promo_code"))
         .when(F.col("starts_at").isNull() | F.col("ends_at").isNull(), F.lit("unreadable_time"))
         .when(F.col("ends_at") <= F.col("starts_at"), F.lit("ends_before_it_starts"))
         .when(~whole_hours, F.lit("not_whole_hours"))
         .when(F.col("category").isNull(), F.lit("missing_category"))
         .when(~F.col("category").isin(*categories, settings.ALL_CATEGORIES),
               F.lit("unknown_category"))
         # try_cast gives null for unreadable text, and a range test on null
         # is null (not false), so missing numbers are tested explicitly.
         .when(F.col("discount_pct_int").isNull(), F.lit("unreadable_discount"))
         .when(~F.col("discount_pct_int").between(0, settings.MAX_DISCOUNT_PCT),
               F.lit("discount_out_of_range"))
         .when(F.col("hero_in_catalogue").isNull(), F.lit("hero_product_not_in_catalogue"))
    )
    window_hours = (seconds_long / SECONDS_PER_HOUR).cast("int")
    return (typed.withColumn("quarantine_reason", reason)
            .withColumn("window_hours", window_hours))


def curated_promotions(parsed):
    return (parsed.filter(F.col("quarantine_reason").isNull())
            .select("promo_code", "promo_name", "category",
                    F.col("hero_product_id_int").alias("hero_product_id"),
                    F.col("discount_pct_int").alias("discount_pct"),
                    "starts_at", "ends_at", "window_hours"))


def write_reference(products, promotions):
    """Replace both reference tables in full (each is one atomic commit)."""
    products.writeTo(settings.PRODUCTS_TABLE).overwrite(F.lit(True))
    promotions.writeTo(settings.PROMOTIONS_TABLE).overwrite(F.lit(True))
