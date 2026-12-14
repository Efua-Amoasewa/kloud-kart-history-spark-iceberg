"""
corrections.py -- apply Finance's correction list to the curated order lines.

Finance's file is a hand-maintained spreadsheet export, so it is checked row
by row before anything changes:

    invalid          a value cannot be read (bad id, line, amount or date)
    duplicate_row    the same correction listed more than once (applied once)
    conflicting      the same line listed twice with different amounts (not applied)
    no_matching_line the order line does not exist in the history (not applied)
    above_line_value the corrected discount is more than the line is worth (not applied)
    already_applied  the line already carries this discount (nothing to do)
    applied          the discount was changed

Every row of the file gets exactly one outcome in lake.audit.corrections_log,
so Finance can see what happened to each of their rows. The change itself is
one MERGE, an atomic Iceberg commit tagged before and after, so an auditor can
see the figures on both sides with time travel (VERSION AS OF the tag).
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

import contracts
import schemas
import settings

ORDER_ID_PATTERN = r"^KK-\d+$"
TAG_BEFORE = "before_finance_corrections"
TAG_AFTER = "after_finance_corrections"


def read_corrections(spark, root):
    path = str(root / settings.CORRECTIONS_FILE)
    contracts.check_csv_header(path, schemas.CORRECTIONS_CSV_SCHEMA, "corrections")
    return (spark.read.schema(schemas.CORRECTIONS_CSV_SCHEMA)
            .option("header", True).csv(path)
            .withColumn("file_row", F.monotonically_increasing_id()))


def parse(raw):
    """Typed columns; anything unreadable becomes null and is labelled invalid below."""
    return (raw
            .withColumn("line_no_int", F.col("line_no").try_cast("int"))
            .withColumn("discount", F.col("correct_discount_ghs").try_cast(schemas.MONEY))
            .withColumn("raised_on_date", F.to_date("raised_on", "yyyy-MM-dd"))
            .withColumn("valid", F.col("order_id").rlike(ORDER_ID_PATTERN)
                        & F.col("line_no_int").isNotNull()
                        & F.col("discount").isNotNull()
                        & (F.col("discount") >= 0)
                        & F.col("raised_on_date").isNotNull()))


def classify(parsed, order_lines):
    """
    One outcome per file row (see the module docstring).

    order_lines is the curated table as it stands; the lookup brings each
    line's current discount and gross value. Once the table has a
    correction_reason column, a line only counts as already corrected if it
    also carries the reason, so adding the column and rerunning fills the
    reasons in without touching any other line.
    """
    same_line = Window.partitionBy("order_id", "line_no_int")
    same_row = Window.partitionBy("order_id", "line_no_int", "discount").orderBy("file_row")
    reason_tracked = "correction_reason" in order_lines.columns
    current_reason = (F.col("correction_reason") if reason_tracked
                      else F.lit(None).cast("string"))
    lines = order_lines.select(
        "order_id", F.col("line_no").alias("line_no_int"), "gross_ghs",
        F.col("discount_ghs").alias("current_discount"),
        current_reason.alias("current_reason"))
    up_to_date = F.col("discount") == F.col("current_discount")
    if reason_tracked:
        up_to_date = up_to_date & F.col("current_reason").eqNullSafe(F.col("reason"))
    annotated = (parsed
                 .withColumn("amounts_for_line",
                             F.size(F.collect_set("discount").over(same_line)))
                 .withColumn("copy_no", F.row_number().over(same_row))
                 .join(lines, on=["order_id", "line_no_int"], how="left"))
    outcome = (
        F.when(~F.col("valid"), F.lit("invalid"))
         .when(F.col("amounts_for_line") > 1, F.lit("conflicting"))
         .when(F.col("copy_no") > 1, F.lit("duplicate_row"))
         .when(F.col("gross_ghs").isNull(), F.lit("no_matching_line"))
         .when(F.col("discount") > F.col("gross_ghs"), F.lit("above_line_value"))
         .when(up_to_date, F.lit("already_applied"))
         .otherwise(F.lit("applied"))
    )
    return annotated.withColumn("outcome", outcome)


def has_column(spark, table, column):
    return column in spark.table(table).columns


def merge_corrections(spark, classified):
    """
    Change the discount on every line whose outcome is 'applied', in one commit.

    If the order_lines table has the correction_reason / corrected_on columns
    (added by jobs/evolve_tables.py when Finance asked for them), the reason
    is written as well.
    """
    selected = (classified.filter(F.col("outcome") == "applied")
                .select("order_id", F.col("line_no_int").alias("line_no"),
                        F.col("discount").alias("new_discount"), "reason",
                        F.col("raised_on_date").alias("raised_on")))
    # MERGE needs a deterministic source; the file-row numbering upstream is
    # not, so the (few hundred) rows are fixed in place before the MERGE.
    to_apply = spark.createDataFrame(selected.collect(), selected.schema)
    to_apply.createOrReplaceTempView("corrections_to_apply")
    set_clauses = [
        "t.discount_ghs = c.new_discount",
        "t.net_revenue_ghs = CAST(t.gross_ghs - c.new_discount AS DECIMAL(12,2))",
    ]
    if has_column(spark, settings.ORDER_LINES_TABLE, "correction_reason"):
        set_clauses += ["t.correction_reason = c.reason", "t.corrected_on = c.raised_on"]
    spark.sql(f"""
        MERGE INTO {settings.ORDER_LINES_TABLE} t
        USING corrections_to_apply c
        ON t.order_id = c.order_id AND t.line_no = c.line_no
        WHEN MATCHED THEN UPDATE SET {", ".join(set_clauses)}
    """)


def tag_current_snapshot(spark, tag):
    spark.sql(f"ALTER TABLE {settings.ORDER_LINES_TABLE} CREATE OR REPLACE TAG `{tag}`")


def write_log(classified, run_id):
    log = classified.select(
        "order_id", F.col("line_no_int").alias("line_no"),
        F.col("discount").alias("correct_discount_ghs"), "reason",
        F.col("raised_on_date").alias("raised_on"), "outcome",
        F.col("current_discount").alias("discount_before_ghs"),
        F.lit(run_id).alias("run_id"))
    log.writeTo(settings.CORRECTIONS_LOG_TABLE).overwrite(F.lit(True))


def apply(spark, root, run_id):
    """
    Check and apply Finance's list. Returns {outcome: row count}.

    Safe to run again: lines that already carry the corrected discount come
    out as 'already_applied' and are not touched, so a rerun changes nothing.
    """
    parsed = parse(read_corrections(spark, root))
    classified = classify(parsed, spark.table(settings.ORDER_LINES_TABLE)).cache()
    counts = {row["outcome"]: row["count"]
              for row in classified.groupBy("outcome").count().collect()}
    # Tags move only when something changes: a rerun with nothing to apply
    # must not point "before" at an already-corrected snapshot.
    if counts.get("applied", 0):
        tag_current_snapshot(spark, TAG_BEFORE)
        merge_corrections(spark, classified)
        tag_current_snapshot(spark, TAG_AFTER)
    write_log(classified, run_id)
    classified.unpersist()
    return counts
