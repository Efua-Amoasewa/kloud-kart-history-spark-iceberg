# ADR-003: Remove duplicates by key, keep the latest export, and apply Finance's corrections as one tagged MERGE

- **Status:** Accepted
- **Date:** 2026-12-14 (updated 2026-12-15 for Finance's reason columns; run reference updated 2026-12-17)
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Three things in the exports would each change Nana's promotion numbers if
they were taken at face value (counts from the final full-history rebuild,
`evidence/run_logs/20261217T075859Z-all.json`, the final code; every successful full
rebuild of the history counted the same):

* **Re-sent clickstream.** The platform re-sent events of 9-13 February 2026
  into a later folder. 429,495 events appear twice. The copies are identical
  except for the file they sit in.
* **Re-exported order lines.** November 2025 was exported twice: once on
  2 December 2025 and again on 5 January 2026. All 220,811 November lines are
  present twice, and the copies are *not* identical: lines exported as
  `pending` in December carry their final status (delivered, cancelled or
  returned) in January. November includes Black Friday 2025, the largest
  promotion in the history by orders (9,102,
  `evidence/analysis/streaming_vs_spark.csv`).
* **Finance's correction list.** 1,891 rows giving the discount that should
  have been recorded. 1,884 match an order line. 2 are exact repeats of
  another row. 5 name order ids that do not exist in the history (they read
  "customer complaint refund", apparently pasted from another spreadsheet).
  An auditor must be able to see the figures before and after, and Finance
  later asked that every corrected line say why it was corrected.

## Decision

I keep one row per event id (the earliest file's copy) and one row per
order line (the latest export's copy). I check Finance's list row by row,
log an outcome for each, and apply the valid rows to `discount_ghs` in one
MERGE, tagged before and after, leaving `discount_ghs_recorded` untouched.

## Alternatives considered

### Alternative A: Drop rows that are identical in every column

- **How it would work:** `dropDuplicates()` on all columns, for both sources.
- **Why it is attractive:** One line, no judgement about which copy wins.
- **Why rejected:** It misses the November re-export entirely: those copies
  differ in status, so both would stay and every November line would count
  twice. Black Friday 2025's revenue would be doubled.

### Alternative B: Number every row within its key and keep the first (a full window)

- **How it would work:** `row_number()` over `event_id`, ordered by file.
  This was the first version built.
- **Why it is attractive:** Standard and obviously correct.
- **Why rejected:** Measured on December 2025, it shuffled every row of the
  month: 546 MiB of shuffle, 397 MiB of which spilled to disk
  (`evidence/tuning/`). The final version shuffles only ids and file names to
  find the few repeated ids, then joins that short list back without a
  broadcast hint: Spark broadcasts it when it is small and uses a shuffled
  join when it is not. Same result, without moving whole rows.

### Alternative C: Keep the earliest export of each order line

- **How it would work:** The first copy wins, as for events.
- **Why it is attractive:** Consistent with the events rule.
- **Why rejected:** The earliest copy is the one with unfinished statuses.
  The re-export is the order system's later, final word.

### Alternative D: Apply corrections while reading the exports

- **How it would work:** Join Finance's list into the transform, so the
  curated table only ever holds corrected discounts.
- **Why it is attractive:** No separate step. The table is always "right".
- **Why rejected:** There would be no "before" version to show an auditor,
  and a bad correction file would silently change every rebuild. Keeping the
  recorded discount in its own column, and changing the corrected one in a
  separate, tagged commit, gives both views. One query against each tag
  shows exactly what the corrections changed.

## Consequences

- **What this buys:**
  * Every raw row is accounted for (written, duplicate, superseded or
    quarantined), and the reconciliation stops the run if they don't add up.
  * Finance can see what happened to each of their rows.
  * An auditor can compare the two tagged versions with time travel.
  * Rerunning is harmless: lines that already carry the corrected discount
    come out as `already_applied` and are not touched.
- **What this costs:**
  * One extra narrow pass per month to find repeated ids.
  * The corrections step runs after every rebuild, because a rebuilt month
    starts again from the recorded discounts.
- **What it costs the client if I am wrong:**
  * If a re-sent copy were ever *not* identical (a genuine edit sent under
    the same id), the earliest copy would win and the edit would be lost.
    The diagnosis checked this: every repeated id has exactly one distinct
    content (`evidence/diagnosis/history/duplicate_event_ids.csv`, and the
    same for the dev copy in `evidence/diagnosis/dev/duplicate_event_ids.csv`).
  * If a later export were ever *worse* than an earlier one, the latest-wins
    rule would pick the worse copy.
- **What would make me revisit this:**
  * Any repeated event id with differing content.
  * A re-export whose statuses move backwards (final to pending).
  * Finance sending corrections for lines that are themselves later re-exported.

## What this survives

- **Triple the volume:** the repeated-id search is proportional to the
  number of repeated ids, not the month's size.
- **Reprocessing a single month:** the corrections are re-applied after
  every run, so a rebuilt month keeps them.
- **A new correction file:** each row gets an outcome, conflicting amounts
  for one line are refused, and lines not in the history are logged, not
  guessed at.
- **Finance's mid-lab request for reasons:** two nullable columns were added
  without rewriting history (`jobs/evolve_tables.py`). The next MERGE fills
  them on corrected lines only.
