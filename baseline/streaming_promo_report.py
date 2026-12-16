"""
streaming_promo_report.py -- the promotion report on one ordinary machine.

This is the single-machine alternative the cluster question is tested
against (decisions/ADR-001). It answers the same question as the Spark
pipeline using the same business rules (it imports jobs/settings.py and
jobs/raw_sources.py: event types, revenue statuses, the clock correction,
the late-arrival folders). It is deliberately narrower than the pipeline: it
does not range-check or quarantine rows, so it is a measured alternative and
a cross-check of the promotion figures, not a replacement for the curated
history (jobs/compare_with_streaming.py compares the two). It never holds the
whole history in memory:

  * it reads only the 4-10 columns the report needs, not all of them;
  * it walks the clickstream in chunks of a few days (--chunk-days) and keeps
    only hourly counts (about 90,000 small rows for two years);
  * it walks the order lines one month at a time, as compact Arrow columns.

Adwoa's script loads every column of every file into pandas at once, which is
why it is killed. Run it on the 2 GB laptop with baseline/measure_baseline.py:

    docker compose --profile baseline run --rm --entrypoint python pandas \
        /home/jovyan/work/baseline/measure_baseline.py --dataset history --script streaming

Output: one row per promotion with the window totals, baseline medians and
lifts that lake.marts.promo_performance also has (a subset of its columns).
"""

import argparse
import datetime as dt
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

# jobs/ is on PYTHONPATH (measure_baseline.py sets it), so the cleaning rules
# come from the same files the Spark pipeline uses.
import raw_sources
import settings

EVENT_COLUMNS = ["event_id", "event_type", "event_ts", "product_id"]
ORDER_COLUMNS = ["order_id", "line_no", "product_id", "quantity", "unit_price_ghs",
                 "discount_ghs", "order_ts", "channel", "status", "exported_at"]

# Explicit schemas of the columns read (the same types as jobs/schemas.py).
# Only these columns are declared, so the legacy/platform difference in
# customer_id, which this report does not need, does not matter here.
LEGACY_EVENT_SCHEMA = pa.schema([("event_id", pa.string()), ("event_type", pa.string()),
                                 ("event_ts", pa.timestamp("us")), ("product_id", pa.int32())])
PLATFORM_EVENT_SCHEMA = pa.schema([("event_id", pa.string()), ("event_type", pa.string()),
                                   ("event_ts", pa.timestamp("us", tz="UTC")),
                                   ("product_id", pa.int32())])
PRODUCT_SCHEMA = pa.schema([("product_id", pa.int32()), ("category", pa.string())])
ORDER_SCHEMA = pa.schema([("order_id", pa.string()), ("line_no", pa.int32()),
                          ("product_id", pa.int32()), ("quantity", pa.int32()),
                          ("unit_price_ghs", pa.decimal128(12, 2)),
                          ("discount_ghs", pa.decimal128(12, 2)),
                          ("order_ts", pa.timestamp("us")), ("channel", pa.string()),
                          ("status", pa.string()), ("exported_at", pa.timestamp("us"))])
COUNT_NAMES = {"view": "views", "cart_add": "cart_adds", "purchase": "purchases"}
DAYS_PER_WEEK = 7
PERCENT = 100

# Events are processed this many days at a time by default. A whole month of
# the busiest period did not fit in 2 GB (evidence/baseline/); 8 days is a
# quarter month. Memory follows the chunk, not the history: at twice the
# volume, half the days per chunk keeps the same peak (--chunk-days).
DEFAULT_CHUNK_DAYS = 8

# Event types as small integer codes, so a month of events stays compact.
RAW_TYPES = list(settings.EVENT_TYPE_MAP)
CURATED_TYPES = sorted(set(settings.EVENT_TYPE_MAP.values()))
RAW_TO_CURATED_CODE = pa.array(
    [CURATED_TYPES.index(settings.EVENT_TYPE_MAP[raw]) for raw in RAW_TYPES], pa.int8())


def log(message, started):
    print(f"[{time.perf_counter() - started:7.1f}s] {message}", flush=True)


# ------------------------------------------------------------------ clickstream
def read_period_events(files, period_start, period_end, platform):
    """
    Only the needed columns and only rows inside [period_start, period_end):
    the filter is applied while the files are scanned, batch by batch, so
    rows outside the period never reach memory.
    """
    if not files:
        return None
    zone = "UTC" if platform else None
    ts_type = pa.timestamp("us", tz=zone)
    start = pa.scalar(pd.Timestamp(period_start, tz=zone), ts_type)
    end = pa.scalar(pd.Timestamp(period_end, tz=zone), ts_type)
    dataset = ds.dataset(files, format="parquet",
                         schema=PLATFORM_EVENT_SCHEMA if platform else LEGACY_EVENT_SCHEMA)
    in_period = (ds.field("event_ts") >= start) & (ds.field("event_ts") < end)
    table = dataset.to_table(columns=EVENT_COLUMNS, filter=in_period)
    if platform:
        table = table.set_column(table.schema.get_field_index("event_ts"), "event_ts",
                                 pc.cast(table["event_ts"], pa.timestamp("us")))
    return table


def month_periods(month, chunk_days):
    """The month cut into periods of chunk_days days (the last one may be shorter)."""
    periods = []
    start = month.first_day
    while start < month.next_first_day:
        end = min(start + dt.timedelta(days=chunk_days), month.next_first_day)
        periods.append((start, end))
        start = end
    return periods


def period_events(legacy_files, platform_files, period_start, period_end):
    """
    One period's events from both systems, one row per event_id, with the
    curated event type as a small integer code (index into CURATED_TYPES).
    A re-sent copy carries the same event time as the original, so both
    always fall in the same period and are de-duplicated together.
    """
    pieces = [read_period_events(legacy_files, period_start, period_end, False),
              read_period_events(platform_files, period_start, period_end, True)]
    pieces = [piece for piece in pieces if piece is not None and piece.num_rows]
    if not pieces:
        return None
    table = pa.concat_tables(pieces)
    raw_to_code = pc.index_in(table["event_type"], value_set=pa.array(RAW_TYPES))
    type_code = pc.take(RAW_TO_CURATED_CODE, raw_to_code)
    compact = pa.table({"event_id": table["event_id"], "type_code": type_code,
                        "event_ts": table["event_ts"], "product_id": table["product_id"]})
    del table
    # Re-sent copies are identical, so keeping the first value of each column
    # per event_id keeps exactly one copy of each event.
    deduplicated = compact.group_by("event_id", use_threads=False).aggregate(
        [("type_code", "first"), ("event_ts", "first"), ("product_id", "first")])
    return deduplicated.rename_columns(["event_id", "type_code", "event_ts", "product_id"])


def hourly_event_counts(events, product_ids, product_categories):
    """Hourly counts per category and event type, computed in Arrow (no row-level pandas)."""
    counted_codes = pa.array([CURATED_TYPES.index(event_type)
                              for event_type in settings.COUNTED_EVENT_TYPES], pa.int8())
    counted = events.filter(pc.is_in(events["type_code"], value_set=counted_codes))
    category_code = pc.index_in(counted["product_id"], value_set=product_ids)
    keyed = pa.table({"hour_ts": pc.floor_temporal(counted["event_ts"], unit="hour"),
                      "category": pc.take(product_categories, category_code),
                      "type_code": counted["type_code"]})
    by_category = keyed.group_by(["hour_ts", "category", "type_code"]).aggregate(
        [("type_code", "count")]).to_pandas()
    all_categories = keyed.group_by(["hour_ts", "type_code"]).aggregate(
        [("type_code", "count")]).to_pandas()
    all_categories["category"] = settings.ALL_CATEGORIES
    counts = pd.concat([by_category, all_categories])
    counts["metric"] = counts["type_code"].map(
        {CURATED_TYPES.index(event_type): name for event_type, name in COUNT_NAMES.items()})
    return counts.pivot_table(index=["hour_ts", "category"], columns="metric",
                              values="type_code_count", aggfunc="sum", fill_value=0)


# ----------------------------------------------------------------- order lines
def month_order_lines(root, month):
    """
    One month's order lines (by corrected order time): latest export of each
    line, gateway clock error removed. Only exports that can hold the month
    are read, and only rows within an hour of it (the clock error's size).
    """
    legacy_files, platform_files = raw_sources.order_export_folders(root, month)
    margin = pd.Timedelta(seconds=settings.GATEWAY_SHIFT_SECONDS)
    start = pa.scalar(pd.Timestamp(month.first_day) - margin, pa.timestamp("us"))
    end = pa.scalar(pd.Timestamp(month.next_first_day) + margin, pa.timestamp("us"))
    near_month = (ds.field("order_ts") >= start) & (ds.field("order_ts") < end)
    table = ds.dataset(legacy_files + platform_files, format="parquet",
                       schema=ORDER_SCHEMA).to_table(columns=ORDER_COLUMNS, filter=near_month)
    frame = table.to_pandas()
    # A line appears twice only across exports, which always have different
    # exported_at values, so a stable sort by it is enough to keep the latest.
    frame = (frame.sort_values("exported_at", kind="stable")
             .drop_duplicates(["order_id", "line_no"], keep="last"))
    shifted = frame["order_ts"] - pd.Timedelta(seconds=settings.GATEWAY_SHIFT_SECONDS)
    affected = ((frame["channel"] == settings.GATEWAY_SHIFT_CHANNEL)
                & (shifted.dt.date >= settings.GATEWAY_SHIFT_FROM)
                & (shifted.dt.date <= settings.GATEWAY_SHIFT_UNTIL))
    frame.loc[affected, "order_ts"] = shifted[affected]
    in_month = ((frame["order_ts"] >= pd.Timestamp(month.first_day))
                & (frame["order_ts"] < pd.Timestamp(month.next_first_day)))
    return frame[in_month]


def usable_corrections(root):
    """Finance's rows that can be applied: readable, not conflicting, one per line."""
    corrections = pd.read_csv(root / settings.CORRECTIONS_FILE, dtype=str)
    corrections["line_no"] = pd.to_numeric(corrections["line_no"], errors="coerce")
    corrections["new_discount"] = pd.to_numeric(corrections["correct_discount_ghs"],
                                                errors="coerce")
    usable = corrections.dropna(subset=["line_no", "new_discount"]).drop_duplicates(
        ["order_id", "line_no", "new_discount"])
    conflicting = usable.duplicated(["order_id", "line_no"], keep=False)
    return usable[~conflicting].astype({"line_no": "int32"})[
        ["order_id", "line_no", "new_discount"]]


def apply_corrections(lines, corrections):
    merged = lines.merge(corrections, on=["order_id", "line_no"], how="left")
    gross = merged["quantity"].astype("float64") * merged["unit_price_ghs"].astype("float64")
    fits = merged["new_discount"].notna() & (merged["new_discount"] <= gross)
    discount = merged["discount_ghs"].astype("float64")
    merged["discount"] = discount.where(~fits, merged["new_discount"])
    merged["net_revenue_ghs"] = gross - merged["discount"]
    return merged


def hourly_order_counts(lines, categories):
    kept = lines[lines["status"].isin(settings.REVENUE_STATUSES)].copy()
    kept["hour_ts"] = kept["order_ts"].dt.floor("h")
    kept["category"] = kept["product_id"].map(categories)
    metrics = {"orders": ("order_id", "nunique"),
               "net_revenue_ghs": ("net_revenue_ghs", "sum"),
               "discount_ghs": ("discount", "sum")}
    by_category = kept.groupby(["hour_ts", "category"]).agg(**metrics)
    all_categories = kept.groupby("hour_ts").agg(**metrics)
    all_categories["category"] = settings.ALL_CATEGORIES
    all_categories = all_categories.set_index("category", append=True)
    return pd.concat([by_category, all_categories])


# ------------------------------------------------------------------ promotions
def percent_change(actual, baseline):
    """(actual / baseline - 1) x 100; empty where there is no baseline (as the Spark mart)."""
    usable = baseline.where(baseline > 0)
    return (actual / usable - 1) * PERCENT


def promo_report(promotions, activity, days_with_data):
    """Window totals and ordinary-day medians, as marts.promo_performance does."""
    spans = list(zip(promotions["starts_at"], promotions["ends_at"]))
    rows = []
    metric_columns = ["views", "cart_adds", "purchases", "orders", "net_revenue_ghs",
                      "discount_ghs"]
    for promo in promotions.itertuples():
        totals = {}
        for week in range(-settings.BASELINE_WEEKS_EACH_SIDE,
                          settings.BASELINE_WEEKS_EACH_SIDE + 1):
            shift = pd.Timedelta(days=DAYS_PER_WEEK * week)
            start, end = promo.starts_at + shift, promo.ends_at + shift
            hours = pd.date_range(start, end - pd.Timedelta(hours=1), freq="h")
            keys = pd.MultiIndex.from_arrays([hours, [promo.category] * len(hours)])
            window = activity.reindex(keys, fill_value=0)[metric_columns].sum()
            if week != 0:
                overlaps = any(other_start < end and other_end > start
                               for other_start, other_end in spans)
                days = pd.date_range(start.normalize(),
                                     (end - pd.Timedelta(seconds=1)).normalize(), freq="D")
                missing = any(day.date() not in days_with_data
                              or day.date() in settings.CUTOVER_DAYS for day in days)
                inside = (start.date() >= settings.HISTORY_START
                          and (end - pd.Timedelta(seconds=1)).date() <= settings.HISTORY_END)
                if overlaps or missing or not inside:
                    continue
            totals[week] = window
        own = totals.pop(0)
        baseline = pd.DataFrame(totals).T.median() if totals else pd.Series(dtype=float)
        row = {"promo_code": promo.promo_code, "category": promo.category,
               "starts_at": promo.starts_at, **own.to_dict(),
               "baseline_windows": len(totals)}
        for metric in ("views", "cart_adds", "purchases", "orders", "net_revenue_ghs"):
            row[f"baseline_{metric}"] = baseline.get(metric)
        rows.append(row)
    report = pd.DataFrame(rows)
    report["lift_orders_pct"] = percent_change(report["orders"], report["baseline_orders"])
    report["lift_net_revenue_pct"] = percent_change(report["net_revenue_ghs"],
                                                    report["baseline_net_revenue_ghs"])
    return report


def main():
    parser = argparse.ArgumentParser(description="Promotion report, one month at a time.")
    parser.add_argument("--data", required=True, type=Path)
    parser.add_argument("--out", required=True)
    parser.add_argument("--chunk-days", type=int, default=DEFAULT_CHUNK_DAYS,
                        help=f"days of events per chunk (default {DEFAULT_CHUNK_DAYS})")
    args = parser.parse_args()
    started = time.perf_counter()
    # Hand freed Arrow memory back to the system at once, so one period's
    # peak does not stack on top of the previous period's.
    pa.jemalloc_set_decay_ms(0)

    products = ds.dataset(args.data / settings.PRODUCTS_FILE, format="parquet",
                          schema=PRODUCT_SCHEMA).to_table().to_pandas()
    categories = dict(zip(products["product_id"], products["category"]))
    promotions = pd.read_csv(args.data / settings.PROMOTIONS_FILE, dtype=str)
    promotions["starts_at"] = pd.to_datetime(promotions["starts_at_local"], format="%Y-%m-%d %H:%M")
    promotions["ends_at"] = pd.to_datetime(promotions["ends_at_local"], format="%Y-%m-%d %H:%M")

    product_ids = pa.array(products["product_id"], pa.int32())
    product_categories = pa.array(products["category"], pa.string())
    corrections = usable_corrections(args.data)

    event_hours, order_hours = [], []
    for month in raw_sources.history_months():
        legacy_files = raw_sources.legacy_event_files(args.data, month)
        platform_files = raw_sources.platform_event_files(args.data, month)
        for period_start, period_end in month_periods(month, args.chunk_days):
            events = period_events(legacy_files, platform_files, period_start, period_end)
            if events is not None:
                event_hours.append(hourly_event_counts(events, product_ids,
                                                       product_categories))
            del events
        lines = apply_corrections(month_order_lines(args.data, month), corrections)
        order_hours.append(hourly_order_counts(lines, categories))
        del lines
        log(f"{month} done", started)
    events_hourly = pd.concat(event_hours)
    orders_hourly = pd.concat(order_hours)

    activity = events_hourly.join(orders_hourly, how="outer").fillna(0)
    activity.index = activity.index.set_names(["hour_ts", "category"])
    all_rows = activity.xs(settings.ALL_CATEGORIES, level="category")
    days_with_data = set(all_rows.index.normalize().date)
    report = promo_report(promotions, activity, days_with_data)
    report.to_csv(args.out, index=False)
    log(f"wrote {len(report)} promotions to {args.out}", started)
    return 0


if __name__ == "__main__":
    sys.exit(main())
