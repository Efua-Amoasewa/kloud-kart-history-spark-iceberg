"""
marts.py -- the tables Nana's questions are answered from.

hourly_activity
    One row per hour and category (plus an ALL row per hour): views, cart
    adds, purchases, orders and money. Every promotion starts on the hour and
    lasts whole hours, so a promotion's window is an exact sum of hours.

promo_performance
    For every promotion: what happened inside its window, and the same clock
    window on comparable ordinary days (same weekday, up to
    settings.BASELINE_WEEKS_EACH_SIDE weeks either side, with no promotion
    running and data present that day). The baseline is the median of those
    windows, so one odd day cannot move it. Lift = window / baseline - 1.
"""

from pyspark.sql import functions as F

import settings

DAYS_PER_WEEK = 7
PERCENT = 100
# Sums of many DECIMAL(12,2) line amounts need more whole digits than one line.
SUM_MONEY = "decimal(18,2)"


def hourly_events(events):
    """
    Views, cart adds and purchases per hour and category, plus ALL.

    Every counted event has exactly one category (views, cart adds and
    purchases always name a product), so the ALL row is the sum of the
    category rows: the events are scanned once, not twice.
    """
    counted = events.filter(F.col("event_type").isin(*settings.COUNTED_EVENT_TYPES))
    metrics = [
        F.count(F.when(F.col("event_type") == "view", 1)).alias("views"),
        F.count(F.when(F.col("event_type") == "cart_add", 1)).alias("cart_adds"),
        F.count(F.when(F.col("event_type") == "purchase", 1)).alias("purchases"),
    ]
    hour = F.date_trunc("hour", "event_ts").alias("hour_ts")
    # Small (one row per hour and category, about 90,000 for two years) and
    # read twice below, so it is cached: the events are scanned once. The
    # cache lives until the job's Spark session stops at the end of the job.
    by_category = counted.groupBy(hour, "category").agg(*metrics).cache()
    all_categories = (by_category.groupBy("hour_ts")
                      .agg(*[F.sum(name).alias(name)
                             for name in ("views", "cart_adds", "purchases")])
                      .withColumn("category", F.lit(settings.ALL_CATEGORIES)))
    return by_category.unionByName(all_categories)


def hourly_orders(order_lines):
    """Orders and money per hour and category, plus ALL (revenue statuses only)."""
    kept = order_lines.filter(F.col("status").isin(*settings.REVENUE_STATUSES))
    metrics = [
        F.countDistinct("order_id").alias("orders"),
        F.sum("gross_ghs").alias("gross_ghs"),
        F.sum("discount_ghs").alias("discount_ghs"),
        F.sum("net_revenue_ghs").alias("net_revenue_ghs"),
        F.count("*").alias("lines"),
        F.count(F.when(~F.col("status_is_final"), 1)).alias("pending_lines"),
    ]
    hour = F.date_trunc("hour", "order_ts").alias("hour_ts")
    by_category = kept.groupBy(hour, "category").agg(*metrics)
    all_categories = (kept.groupBy(hour).agg(*metrics)
                      .withColumn("category", F.lit(settings.ALL_CATEGORIES)))
    return by_category.unionByName(all_categories)


def hourly_activity(events, order_lines):
    """Both sides joined on (hour, category); a missing side counts as zero."""
    joined = hourly_events(events).join(hourly_orders(order_lines),
                                        on=["hour_ts", "category"], how="full")
    zero_counts = {column: 0 for column in
                   ("views", "cart_adds", "purchases", "orders", "lines", "pending_lines")}
    return (joined.fillna(zero_counts)
            .select("hour_ts", "category", "views", "cart_adds", "purchases", "orders",
                    "lines",
                    F.coalesce("gross_ghs", F.lit(0)).cast(SUM_MONEY).alias("gross_ghs"),
                    F.coalesce("discount_ghs", F.lit(0)).cast(SUM_MONEY).alias("discount_ghs"),
                    F.coalesce("net_revenue_ghs", F.lit(0)).cast(SUM_MONEY)
                     .alias("net_revenue_ghs"),
                    "pending_lines"))


def comparison_windows(promotions):
    """
    Every promotion window plus its candidate ordinary-day windows.

    week_offset 0 is the promotion itself; -4..-1 and 1..4 are the same clock
    window that many weeks earlier or later.
    """
    weeks = settings.BASELINE_WEEKS_EACH_SIDE
    offsets = F.array(*[F.lit(week) for week in range(-weeks, weeks + 1)])
    shift = F.make_interval(days=F.col("week_offset") * DAYS_PER_WEEK)
    return (promotions
            .withColumn("week_offset", F.explode(offsets))
            .withColumn("window_start", F.col("starts_at") + shift)
            .withColumn("window_end", F.col("ends_at") + shift))


def window_hours(windows):
    """One row per hour inside each window."""
    return windows.withColumn(
        "hour_ts",
        F.explode(F.sequence("window_start",
                             F.col("window_end") - F.expr("INTERVAL 1 HOUR"),
                             F.expr("INTERVAL 1 HOUR"))))


def usable_baseline_windows(windows, promotions, activity):
    """
    Drop candidate windows that are not ordinary: any promotion overlaps
    them, a day in them has no data at all or is a cut-over day
    (settings.CUTOVER_DAYS, almost no data), or they fall outside the history.
    """
    promo_spans = promotions.select(F.col("starts_at").alias("other_start"),
                                    F.col("ends_at").alias("other_end"))
    overlapping = (windows.join(promo_spans,
                                (F.col("other_start") < F.col("window_end"))
                                & (F.col("other_end") > F.col("window_start")))
                   .select("promo_code", "week_offset").distinct())
    days_with_data = (activity.filter(F.col("category") == settings.ALL_CATEGORIES)
                      .select(F.to_date("hour_ts").alias("day")).distinct())
    window_days = (windows.withColumn("day", F.explode(F.sequence(
                       F.to_date("window_start"),
                       F.to_date(F.col("window_end") - F.expr("INTERVAL 1 SECOND")))))
                   .select("promo_code", "week_offset", "day"))
    missing_data = (window_days.join(days_with_data, on="day", how="left_anti")
                    .select("promo_code", "week_offset"))
    cutover = (window_days.filter(F.col("day").isin(*settings.CUTOVER_DAYS))
               .select("promo_code", "week_offset"))
    not_ordinary = missing_data.unionByName(cutover).distinct()
    history = ((F.to_date("window_start") >= F.lit(settings.HISTORY_START))
               & (F.to_date("window_end") <= F.date_add(F.lit(settings.HISTORY_END), 1)))
    return (windows.filter((F.col("week_offset") != 0) & history)
            .join(overlapping, on=["promo_code", "week_offset"], how="left_anti")
            .join(not_ordinary, on=["promo_code", "week_offset"], how="left_anti"))


def window_totals(windows, activity):
    """Sum hourly activity over each window, in the promotion's category."""
    hours = window_hours(windows)
    matched = hours.join(activity, on=["hour_ts", "category"], how="left")
    return (matched.groupBy("promo_code", "week_offset")
            .agg(*[F.coalesce(F.sum(column), F.lit(0)).alias(column) for column in
                   ("views", "cart_adds", "purchases", "orders", "net_revenue_ghs",
                    "discount_ghs", "lines", "pending_lines")]))


def percent_change(actual, baseline):
    """(actual / baseline - 1) x 100, or null when there is no baseline to compare with."""
    return F.when(F.col(baseline) > 0, (F.col(actual) / F.col(baseline) - 1) * PERCENT)


def promo_performance(promotions, activity):
    """The promotion table Nana asked for (see the module docstring)."""
    windows = comparison_windows(promotions)
    totals = window_totals(windows, activity)
    own = (totals.filter(F.col("week_offset") == 0).drop("week_offset"))
    baseline_keys = usable_baseline_windows(windows, promotions, activity)
    baseline = (totals.join(baseline_keys.select("promo_code", "week_offset"),
                            on=["promo_code", "week_offset"])
                .groupBy("promo_code")
                .agg(F.count("*").cast("int").alias("baseline_windows"),
                     F.median("views").alias("baseline_views"),
                     F.median("cart_adds").alias("baseline_cart_adds"),
                     F.median("purchases").alias("baseline_purchases"),
                     F.median("orders").alias("baseline_orders"),
                     F.median(F.col("net_revenue_ghs").cast("double"))
                      .alias("baseline_net_revenue_ghs")))
    result = (promotions.join(own, on="promo_code", how="left")
              .join(baseline, on="promo_code", how="left")
              .withColumn("lift_orders_pct", percent_change("orders", "baseline_orders"))
              .withColumn("lift_net_revenue_pct",
                          percent_change("net_revenue_ghs", "baseline_net_revenue_ghs"))
              .withColumn("extra_net_revenue_ghs",
                          F.col("net_revenue_ghs").cast("double")
                          - F.col("baseline_net_revenue_ghs")))
    return result.select(
        "promo_code", "promo_name", "category", "discount_pct", "starts_at", "ends_at",
        "views", "cart_adds", "purchases", "orders",
        F.col("net_revenue_ghs").cast(SUM_MONEY).alias("net_revenue_ghs"),
        F.col("discount_ghs").cast(SUM_MONEY).alias("discount_ghs"),
        F.coalesce("baseline_windows", F.lit(0)).alias("baseline_windows"),
        "baseline_views", "baseline_cart_adds", "baseline_purchases", "baseline_orders",
        "baseline_net_revenue_ghs", "lift_orders_pct", "lift_net_revenue_pct",
        "extra_net_revenue_ghs",
        F.when(F.col("lines") > 0, F.col("pending_lines") / F.col("lines"))
         .alias("pending_share"))
