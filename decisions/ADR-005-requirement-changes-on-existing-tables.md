# ADR-005: Apply the mid-lab requirement changes as metadata on the existing tables

- **Status:** Accepted
- **Date:** 2026-12-15 (figures updated 2026-12-17, after the second review's re-measurement)
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Once the first build worked, two requests arrived:

* **Finance:** every corrected order line must say why it was corrected.
* **Adwoa:** most of her questions now look at the last 90 days, by day and
  by category. The history ends on 30 September 2026, so these are the
  history's last three months, July to September 2026.

The brief says both changes must land on the tables that already exist,
without rebuilding two years of history. Nana has been burned before by work
redone from scratch.

## Decision

I add Finance's two reason columns to `curated.order_lines` and `category`
to the partition spec of `curated.events` as metadata-only changes
(`jobs/evolve_tables.py`), and reprocess only the months that should take
the new layout. The same script runs at the start of every pipeline run, so
a clean clone reaches the same tables by the same route.

## Alternatives considered

### Alternative A: Recreate the tables with the new schema and partitioning, then rebuild

- **How it would work:** Drop and recreate both tables with the final
  layout, and run `--all`.
- **Why it is attractive:** One uniform layout. No old-spec files.
- **Why rejected:** It is exactly what the brief rules out. A 20-minute
  rebuild, and the snapshot history (including the tagged before/after
  corrections versions an auditor needs) would be gone.

### Alternative B: Rewrite all of history into the new partition spec

- **How it would work:** `rewrite_data_files` on every month after
  changing the spec.
- **Why it is attractive:** Adwoa's category filter would prune old months too.
- **Why rejected:** As part of the change. Her questions are about the
  last 90 days. Rewriting the older history's files (all 677 event files
  were on the old spec when the change was made,
  `evidence/evolution_after_metadata_change.txt`) to deliver the change
  buys nothing for those queries and puts two years of data at risk on the
  day of the change. Old months move to the new spec when routine
  maintenance compacts them anyway, which is what happened at the next
  scheduled compaction.

### Alternative C: A separate daily-by-category summary table instead

- **How it would work:** A new mart, leaving the curated tables alone.
- **Why it is attractive:** The fastest possible answers for that one shape
  of question.
- **Why rejected:** As the main answer. It doesn't change the tables Adwoa
  already writes SQL against, and it answers only the questions it was built
  for. `marts.hourly_activity` already gives day-by-category totals for
  counting questions. The partition change helps every query she writes
  against the events themselves.

### Alternative D: Also sort the events by time

- **How it would work:** `WRITE ORDERED BY event_ts`, so day filters can
  skip files.
- **Why it is attractive:** Finer pruning within a month.
- **Why rejected:** It was tried. With a sort order, Spark runs each
  write's input twice, which doubled the pipeline's in-write row counts. The
  balance check stopped all three month runs. July and September were
  rolled back automatically; August's rollback failed (it pointed at a
  snapshot outside the table's lineage), and that bug was fixed afterwards
  (`evidence/drills/2026-12-15_sort_order_double_count.md`). ADR-004 had
  also measured sorted (range) writes as 17% slower.

## Consequences

- **What this buys:** (measured, `evidence/layout/`, `evidence/equivalence/`)
  * Both changes took **2.4 seconds** (2.2 s for the columns, 0.2 s for the
    partition field; `evidence/run_logs/20261215T080422Z-evolve.json`, whose
    third step, the 0.1 s sort order, was later reverted). They added no
    snapshot: the current snapshot ids were the same before and after, and
    all 677 data files stayed on the original spec
    (`evidence/evolution_before_snapshots.txt`,
    `evidence/evolution_after_metadata_change.txt`).
  * Adwoa's 90-day, one-category query went from **3.41 s, 265 MB and 53
    files** to **1.24 s, 82 MB and 25 files**.
  * After the change, every month of events has the same row count and
    hash fingerprint as before it (a fingerprint, not a row-by-row diff;
    `evidence/equivalence/20261215T082002Z-equivalence-2026-08.json`). In
    the order lines only March 2026 differs: its 1,884 corrected lines now
    carry Finance's reason.
- **What this costs:**
  * Until maintenance runs, the table has files on two partition specs:
    months written before the change on the month spec, months rebuilt
    after it on month plus category (749 files in all). The next scheduled
    compaction rewrote them as part of its normal work: 749 files into 130
    (`evidence/run_logs/20261215T083752Z-maintenance.json`). How many were
    on each spec at that moment was not recorded. Every rebuild since writes
    only the new spec: after the re-tuned rebuild all 3,481 event files
    were on spec 1 (`evidence/analysis/clock_corrected_lines.txt`). The
    requirement change itself never rewrote them.
  * Until maintenance runs, a query across all categories over a short
    time touches more, smaller files: the two-hour promotion query went from
    0.60 s, 50 MB and 6 files to 0.92 s, 90 MB and 35 files. After the next
    sorted compaction it took 0.52 s, reading 77 MB in 5 files
    (`evidence/layout/20261215T085146Z-layout.json`).
  * The first run after the change re-applied all 1,884 corrections to fill
    the reasons (29.3 s), which pushed that one month run to 188 s, over the
    3-minute target. Later month runs took 124 s.
- **What it costs the client if I am wrong:**
  * If Adwoa's questions move to older months by category, those months
    still scan every category's rows: about 3x the bytes they would need.
  * If promotion-window queries matter more than category questions, they
    got slower.
- **What would make me revisit this:**
  * Query logs showing category questions on months older than 90 days
    (then run `rewrite_data_files` on those months).
  * A promotion dashboard that queries the curated events directly. It
    should use `marts.promo_performance` and `marts.hourly_activity`
    instead, which are unaffected.

## What this survives

- **Reprocessing a single month:** it writes in the current spec and keeps
  the reasons, because the corrections step fills them whenever the columns
  exist.
- **A clean clone:** `run_pipeline.py` applies the same changes after
  creating the tables.
- **Module 5B appending live events:** new files land in the new spec
  automatically.
- **A third change:** Iceberg keeps every spec and schema version, so a
  further change is another metadata step, not a rebuild.
