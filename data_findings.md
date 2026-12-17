# Data findings — Kloud Kart

## Summary

The exports hold 107,923,388 shopper events and 5,310,290 order lines
(cohort_1, 1 October 2024 to 30 September 2026). Every raw row is
accounted for in the curated tables. Five problems would each have changed
Nana's promotion numbers if left in:

1. **The order system stamped app orders an hour late for 14 months.** Two-hour flash
   sales would have lost about a fifth of their orders.
2. **The storefront renamed its events in July 2025.** Adwoa's script would have
   shown zero views for every promotion since.
3. **November 2025 was exported twice.** Black Friday 2025 would have counted twice.
4. **One promotion's app discounts were never recorded.** Its revenue is overstated
   by GH₵347,582.51 until Finance's corrections are applied.
5. **Part of February 2026 was re-sent.** 429,495 events appeared twice.

**Not counted:**
* Month-end orders still marked *pending*: counted, but flagged (F-06).
* A bulk-buying account: real, but 35% of promotion revenue (F-07).

**Found, and fine:**
* the platform cut-over weekend with almost no data;
* two clock conventions;
* free gifts with a zero price;
* Lagos orders;
* the best-selling phone's share of traffic.

Every figure below comes from a file in `evidence/` or `reports/` and can be
rerun:
* the checks: `jobs/diagnose.py --dataset history`, output in `evidence/diagnosis/history/`;
* the effects on promotions: `jobs/measure_effects.py`, output in `evidence/analysis/`;
* the row counts: the pipeline's run log, `evidence/run_logs/20261217T075859Z-all.json` (the final code; every successful full rebuild of the history counted the same);
* the pending lines: `jobs/trust_report.py`, output in `reports/trust_report.json`.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Raw clickstream rows (legacy 35,338,244 + platform 72,585,144), counted from file footers | 107,923,388 | | |
| Stamped outside 1 Oct 2024 to 30 Sep 2026 | 107,922,805 | -583 | Kept in `lake.audit.quarantine` (reason `outside_history_window`): 113 on 30 Sep 2024, 470 on 1 Oct 2026. Sessions crossing midnight at either end |
| Failed a value check | 107,922,805 | 0 | No event broke a rule (missing id, unknown type, unknown product, negative price) |
| Re-sent copies removed (F-05) | **107,493,310** | -429,495 | in `lake.curated.events` |
| Raw order lines (legacy 1,594,772 + platform 3,715,518), from file footers | 5,310,290 | | |
| Superseded by the November re-export (F-03) | **5,089,479** | -220,811 | in `lake.curated.order_lines` |
| Failed a value check | 5,089,479 | 0 | No line broke a rule (quantity, price, discount, status, unknown product, unreadable customer) |
| Finance's correction rows | 1,891 | | |
| Applied | 1,884 | | `lake.audit.corrections_log` |
| Exact repeats of another row | | -2 | Applied once |
| Order ids not in the history | | -5 | Logged, not applied |

The pipeline checks the per-month balance (raw = written + quarantined +
duplicates + superseded) on every run and stops if it fails. A full rebuild
also checks the totals above against the file footers.

## Findings, ranked by risk

Ranked by how far each one moves the promotion figures Nana will decide the
budget on.

### F-01: App orders stamped one hour late, March 2025 to April 2026 — Severity: critical

- **What it is:** For app orders, the order system recorded each order an
  hour after the shopper's purchase click. It affected 1,274,179 lines
  (724,621 orders; counted on the curated table,
  `evidence/analysis/clock_corrected_lines.txt`), from the first true day
  of March 2025 to the last of April 2026. Web and WhatsApp orders, and app orders outside that period,
  are fine.
- **How I detected it:** A shopper's purchase click and the order's
  timestamp should be seconds apart. The median gap, month by month and
  channel by channel (`evidence/diagnosis/history/gateway_clock_offset.csv`):
  * every other channel and month: 23-24 s;
  * app orders, March 2025 to April 2026: **3,624 s**;
  * May 2026 shows a 3,658 s maximum: the orders of 30 April after 23:00.
  The gap appears from one month to the next. It looks like a gateway
  change, not drift.
- **Scale:** 43 promotions fall in the period.
- **Effect on the client's number:** Promotion windows last two hours, so
  an hour's shift pushes the window's late app orders out of it and pulls
  ordinary-time orders in. Counted on the recorded clock, the 43
  promotions show **93,281 orders instead of 114,499 (-18.5%)** and GH₵228.7M
  net revenue instead of GH₵279.9M. Per promotion the undercount is 1.2% to
  22.6%, median 20.2% (`evidence/analysis/clock_error_effect.csv`). Flash
  sales would look about a fifth weaker than they were.
- **What I did about it:** `order_ts` is corrected by one hour for app
  orders in the measured period (`jobs/transform_orders.py`,
  `correct_gateway_clock`). The recorded time is kept in
  `order_ts_recorded`, and every moved line is flagged `clock_corrected`.
- **Residual risk:** The period boundaries come from the data (month
  medians) and the shift is a fixed hour. An order placed in the minutes
  around the switch-over could be off by one hour.

### F-02: Event names changed at the platform cut-over — Severity: critical

- **What it is:** The legacy storefront called events `page_view` and
  `cart_add`. The platform, live from 14 July 2025, calls them `view` and
  `add_to_cart` (`evidence/diagnosis/history/event_type_vocabulary.csv`).
  The other three types kept their names.
- **How I detected it:** The event types per source system: each system
  has five values, and two pairs differ only in spelling.
- **Scale:** 54,353,439 platform views and 7,415,279 platform cart adds.
- **Effect on the client's number:** Adwoa's script counts only the legacy
  names. Every promotion since the cut-over (43 of 74) would show **zero
  views and zero cart adds**: 3,623,844 views missing in those windows. Its
  view-to-buy ratio would be blank, so the promotions Nana can most easily
  act on look like they had no traffic.
- **What I did about it:** Both vocabularies map to one curated set
  (`EVENT_TYPE_MAP` in `jobs/settings.py`). An unknown spelling is
  quarantined, and if it reaches 1% of a month the run stops.
- **Residual risk:** None known. A future rename stops the run rather than
  zeroing a count.

### F-03: November 2025 exported twice, with different statuses — Severity: critical

- **What it is:** The export of 2 December 2025 was followed by a
  re-export of the whole of November on 5 January 2026. All 220,811 lines
  appear twice. In the re-export, lines that had been `pending` carry their
  final status: 28,123 delivered, 1,751 cancelled, 1,138 returned
  (`evidence/diagnosis/history/reexported_order_lines.csv`).
- **How I detected it:** Order lines (order id plus line number) found in
  more than one export folder, with their status in each.
- **Scale:** One month: the one with Black Friday 2025.
- **Effect on the client's number:** Read naively, **every November line
  counts twice**. Black Friday 2025 (9,102 orders, GH₵17.9M net revenue)
  would double. It is the largest promotion by orders (Black Friday 2024 is
  next with 7,147; several flash sales earned more net revenue,
  `evidence/analysis/streaming_vs_spark.csv`), and the one the "sales pay
  for themselves" argument leans on most.
- **What I did about it:** The latest export of each line wins
  (`keep_latest_export`). The superseded copies are counted in the
  reconciliation. ADR-003 explains why "latest" and not "exact duplicate".
- **Residual risk:** If a later export were ever worse than an earlier
  one, the rule would pick the worse copy.

### F-04: One promotion's app discounts never recorded — Severity: high

- **What it is:** Finance's list corrects 1,884 lines, all from app orders
  in flash sale **FS2603A** (17 March 2026, 18:00-20:00), whose discounts
  the order system recorded as zero.
- **How I detected it:** Applying Finance's list and grouping the changed
  lines by promotion and channel (`evidence/analysis/correction_effect.csv`).
- **Scale:** GH₵347,582.51 of discount.
- **Effect on the client's number:** Until the list is applied, FS2603A's
  revenue is overstated by GH₵347,582.51, and the sale looks more
  profitable than it was. That is Finance's argument made by a data error.
- **What I did about it:** Applied in one MERGE, tagged before and after
  (`jobs/corrections.py`, ADR-003). The export's discount is kept in
  `discount_ghs_recorded`, and each line says why it changed
  (`correction_reason`).
- **Residual risk:** If other promotions had the same recording fault,
  Finance's list is the only evidence, and it names one promotion. The same
  check on every other promotion (app lines with a promo code and a zero
  discount) is not in the list; see "Could not verify".

### F-05: Part of February 2026 re-sent — Severity: medium

- **What it is:** Events from 9 to 13 February 2026 arrived twice: once in
  their own day's folder (or one of the next few) and again in the folder
  for 16 February. That is 429,495 events. Every repeated id has exactly 2 copies, and
  the copies are identical in the six columns the check compares (session,
  customer, product, event type, time and price:
  `evidence/diagnosis/history/duplicate_event_ids.csv`, 1 distinct content
  per id). Device, city, referrer, order id and app version were not
  compared.
- **How I detected it:** Event ids seen more than once, where the copies
  sit, and a hash of their content.
- **Scale:** 429,495 of February 2026's 4,849,196 raw rows: about 9%.
- **Effect on the client's number:** No promotion window falls on those
  days, so no promotion's own figures move. Those days are, however,
  comparison days for nearby promotions, and doubled traffic would inflate
  the baseline and shrink their lift. Using the median of up to 8 ordinary
  days limits the effect of one doubled day.
- **What I did about it:** One row per event id, the copy from the earliest
  file (`drop_exact_resends`).
- **Residual risk:** A genuine correction sent under an old id would be
  dropped. No repeated id has differing content today.

### F-06: Month-end lines exported before their final status — Severity: medium

- **What it is:** Each month's export runs on the 2nd of the next month.
  About two thirds of the lines ordered in a month's last five days are
  still `pending` (63-67% by day, against 0% earlier in the month;
  `evidence/diagnosis/history/pending_by_day_of_month.csv`). Only November
  2025, re-exported, has final statuses. In total 554,092 curated lines (10.9%) are pending
  (the sum of `pending_by_month` in `reports/trust_report.json`).
- **How I detected it:** The share of pending lines by days before
  month-end.
- **Scale:** 12 of the 74 promotions have at least a quarter of their lines
  pending (`reports/trust_report.md`).
- **Effect on the client's number:** Pending lines are counted as revenue.
  Historically about one finished line in ten is cancelled or returned
  (F-03's re-export shows the split). A promotion at month-end may
  therefore be overstated by a few per cent once its pending lines finish.
  Counted as Adwoa does (only cancelled excluded), returned lines would
  add GH₵14.7M to the promotion windows.
- **What I did about it:**
  * Cancelled and returned lines are excluded from revenue; delivered and
    pending lines are counted.
  * Every line carries `status_is_final`.
  * The promotion table shows each promotion's `pending_share`, and the
    trust report lists the exposed promotions.
- **Residual risk:** The final statuses will only be known from a later
  export the history doesn't have.

### F-07: One account buys in bulk: 35% of promotion revenue — Severity: medium; real, not an error

- **What it is:** Customer 100001 orders 20-200 units a line (37,063 such
  lines over two years) at normal prices. It looks like a reseller
  (`evidence/diagnosis/history/bulk_buyers.csv`).
- **How I detected it:** Line quantities of 20 or more, by customer: one
  account holds all of them.
- **Scale:** GH₵2.39bn of the history's GH₵6.76bn line value. Inside the
  promotion windows: 35.1% of net revenue and 35.3% of the discount given
  (`bulk_account` in `evidence/analysis/promotion_summary.json`).
  It appears in all 74 promotions, and is over half the revenue of 5.
- **Effect on the client's number:** Not an error: these are real sales.
  But one account's buying moves revenue lift far more than shopper
  behaviour does. Order counts are much less affected (one bulk order
  counts once).
- **What I did about it:** Kept in the curated tables. The memo leads with
  order lift and states revenue with this account named.
  `evidence/analysis/bulk_buyer_effect.csv` has each promotion with and
  without it.
- **Residual risk:** If the account is a reseller on separate trade terms,
  the promotion discount it receives (GH₵36.9M) may not be one Nana intends
  to fund.

### F-08: Late arrivals and folders named by arrival — Severity: low, for reprocessing

- **What it is:** Folders are named by when events *arrived*, not when
  they happened. 12.8% of platform events arrive a day or more later, at
  most 4 days later (`evidence/diagnosis/history/arrival_lag.csv`).
  158,061 legacy events are filed under the following month's folder
  (`evidence/diagnosis/history/legacy_month_spill.csv`).
- **How I detected it:** Folder date against event date. The lags of 5, 6
  and 7 days in the arrival-lag file are not late arrivals: they are F-05's
  re-sent copies of 11, 10 and 9 February, filed on 16 February. Their
  counts (142,290, 141,611 and 124) equal the re-sent copies of those days
  in `evidence/diagnosis/history/duplicate_event_ids.csv`.
- **Scale:**
  * The arrival-lag file counts 9,678,736 platform rows filed a day or more
    after their event. 429,495 of them are F-05's re-sent copies: all of
    the 5-7 day lags, 145,180 of the 145,217 rows at 4 days (re-sends of
    12 February) and 290 of the rows at 3 days (13 February).
  * That leaves 9,249,241 genuinely late events: 12.8% of the 72,155,649
    platform events left once the re-sent copies are removed. Only 37 of
    them arrived 4 days late.
  * 158,061 legacy events are in a later month's folder.
- **Effect on the client's number:** None when everything is read at once.
  Reprocessing one month by its folders would miss up to 4 days of late
  events and double-count none.
- **What I did about it:** A month reads its own folders plus 10 days of
  the next (`LATE_ARRIVAL_DAYS`), filters by the event's own time, and the
  full-rebuild reconciliation fails if anything arrived later.
- **Residual risk:** An event arriving more than 10 days late would be
  missed by a single-month run. A full rebuild would stop on the
  reconciliation gap rather than lose it.

### F-09: Two systems, two formats — Severity: low

- **What it is:**
  * **Customer ids:** the legacy system writes numbers and leaves anonymous
    shoppers null; the platform writes `C0001234` in orders and 0 for
    anonymous shoppers in events
    (`evidence/diagnosis/history/customer_id_formats.csv`).
  * **Prices:** legacy prices are cedis, platform prices are whole pesewas
    (`evidence/diagnosis/history/price_units.csv`: shown price over list
    price is 1.00 in both systems once converted).
- **How I detected it:** Comparing each system's column types (the schema
  check reads them from every file), the forms anonymous shoppers take, and
  shown prices against list prices.
- **Scale:** Every platform row: 72,585,144 events with prices in pesewas
  and 22,725,749 anonymous events marked 0; 3,715,518 order lines with text
  customer ids. On the legacy side, 11,048,623 anonymous events are null.
- **Effect on the client's number:** Unconverted, platform prices would be
  100x too high and anonymous shoppers would count as customer 0. Neither
  feeds the promotion revenue, which comes from order lines, but both would
  mislead any customer or price analysis.
- **What I did about it:** One format: customer ids as numbers, null for
  anonymous, prices in cedis.
- **Residual risk:** A third format would show up as quarantined rows
  (`unreadable_customer_id`), and the run stops if more than 1% of a month
  is affected.

### F-10: Thousands of tiny files from the early platform exporter — Severity: low; speed, not correctness

- **What it is:** Until 13 October 2025 the platform wrote 96 files a day,
  each small: August 2025's 3,936 files held 5,598,751 rows, about 1,400
  per file (`evidence/layout/20261215T083455Z-layout.json`).
- **How I detected it:** Files per export folder
  (`evidence/diagnosis/history/files_per_folder.csv`).
- **Scale:** 8,843 of the 9,229 clickstream files, in 93 daily folders.
- **Effect on the client's number:** None on the figures. Reading is slow:
  August 2025 took 46.3 s from its raw files against 1.5 s compacted
  (`runtime_report.md`).
- **What I did about it:** File packing tuned (ADR-004). The curated tables
  are compacted (ADR-002).
- **Residual risk:** Module 5B's micro-batches will create small files the
  same way, so compaction has to keep pace with them.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Almost no data on 12 and 13 July 2025 (258 and 87 events, against about 120,000 a day) | A two-day hole in the history | It is the cut-over weekend before the platform went live on the 14th. The few events are shoppers browsing just before midnight ahead of early orders. These days are excluded as comparison days for baselines |
| Legacy timestamps have no time zone; platform ones are UTC | Mixing them could shift every legacy event | Ghana is UTC+0 with no summer time. The hour-of-day profile is the same in both systems: peak at 20:00 (8.54% and 8.17% of events), low at 03:00 (0.43% in both) |
| 11,637 order lines with a price of zero | Looks like missing prices | All carry promo code `FREEGIFT`: the free gift added to some flash-sale orders |
| 266,000 order lines from Lagos | Lagos is in Nigeria; the shop is Ghanaian | The sixth-largest city in the order exports (265,945 raw lines, `evidence/diagnosis/history/cities.csv`), with nothing that marks its lines as broken. Not filtered. See "Could not verify" |
| One phone has 14.4% of all product events, the next 11.6% | Looks like a duplicated product | Two genuine best-sellers. It would skew any step that shuffled by product; none does (ADR-004) |
| Searches have no product and no price | Missing values | A search names no product. Not flagged |
| 31% of events are anonymous (null or 0 customer) | Missing customer ids | Shoppers who haven't signed in; both systems mark them, in different ways (F-09) |
| Products with no events before a date | Missing history | Read as products launched during the history, which have no events before launch, as they shouldn't. How many products this covers was not measured |

## Could not verify

- **Profit.** Net revenue is revenue after discount; the exports carry no
  product costs. Whether a 40% discount on appliances still made money
  cannot be told from this data.
- **Sales pulled from other days.** On sale days, the promoted category's
  revenue outside the sale hours was close to normal: GH₵100.4M against
  GH₵102.4M on comparison days, 2.0% lower (`rest_of_day` in
  `evidence/analysis/promotion_summary.json`, from
  `jobs/promotion_summary.py`; the cut-over days are not comparison days).
  That rules out sales simply moving within the day. It cannot rule out
  shoppers waiting days for the next sale.
- **The final status of pending lines** (F-06), until a later export.
- **Whether other promotions' app discounts were also unrecorded.** Finance
  named one (F-04).
- **Lagos.** Real-looking orders, but nothing in the brief says Kloud Kart
  sells to Nigeria. If it is a pilot or a test, its 266,000 lines belong in
  a separate view.
- **Who customer 100001 is** (F-07), and on what terms they buy.
- **The exact minute the gateway error started and stopped** (F-01): the
  data shows the months, and the correction uses the first and last affected
  days.
