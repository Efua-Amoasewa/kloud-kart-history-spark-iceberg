# ADR-002: Partition events by month and category, write zstd unsorted, and let maintenance compact and sort

- **Status:** Accepted
- **Date:** 2026-12-15 (figures updated 2026-12-17, after the second review's re-measurement)
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

The curated tables are read in three ways:

* **Adwoa:** writes SQL against the events and order lines. Her questions
  now mostly cover the last 90 days, by day and by category.
* **Nana's promotion table:** rebuilt from hourly totals for two-hour or
  one-day windows across all categories.
* **Module 5B:** will append live events and read recent history.

They are written in a full rebuild of 17.7-19.5 minutes on a warmed-up
machine (23.3 straight after a restart, `runtime_report.md`) against a
20-minute target, or in
a 2-minute single-month run. The exports arrive as 9,257 files; 8,843 of the
9,229 clickstream files are small micro-batch files, 96 a day
(`evidence/diagnosis/history/files_per_folder.csv`). Every layout choice trades write time against read time
and bytes. The figures below are measured (`evidence/layout/`,
`runtime_report.md`): the last 90 days, 16.35 million events, written each way.

| Layout | Write | Size | 90 days, one category | 2 hours, all categories |
|---|---|---|---|---|
| Unpartitioned | 56.5 s | 261.7 MiB | 1.99 s / 236.7 MiB read | 1.00 s / 214.9 MiB |
| Month | 63.5 s | 255.6 MiB | 1.12 s / 255.6 MiB | 0.37 s / 85.3 MiB |
| Month + category, sorted | 111.0 s | 224.3 MiB | 0.91 s / 68.8 MiB | 0.30 s / 61.4 MiB |
| Day | 58.0 s | 238.5 MiB | 1.35 s / 233.7 MiB | 0.13 s / 2.4 MiB |
| Month, snappy | 48.7 s | 356.5 MiB | 1.20 s / 356.5 MiB | 0.42 s / 119.6 MiB |
| Month, gzip | 60.5 s | 251.2 MiB | 1.11 s / 251.2 MiB | 0.39 s / 83.9 MiB |

## Decision

I partition events by month and category and order lines by month, and
write zstd files of up to 128 MB unsorted. Maintenance then compacts them,
sorting events by time, and expires snapshots older than a week (tagged
ones kept).

## Alternatives considered

### Alternative A: Partition events by day

- **How it would work:** `days(event_ts)`: one folder per day.
- **Why it is attractive:** The fastest promotion-window query by far:
  2.4 MiB read against 85.3 MiB by month.
- **Why rejected:** Adwoa's 90-day category question reads nearly
  everything (233.7 MiB). Two years would be about 730 partitions of 2-3 MB
  files, well under the 128 MB target, before Module 5B adds a file per
  micro-batch. Nana's promotion figures come from `marts.hourly_activity`,
  not from the raw events, so the promotion-window speed matters less than
  Adwoa's questions.

### Alternative B: Sort events by time as they are written

- **How it would work:** A table sort order, so every file covers a short
  time range.
- **Why it is attractive:** The best reads in the table above (0.91 s,
  68.8 MiB for Adwoa's query), and 12% smaller files, because sorted
  columns compress better.
- **Why rejected:** In the write path only. It took 111.0 s against 63.5 s to
  write, against a rebuild with little margin on its target. In the pipeline it also
  made Spark run each write's input twice, doubling the pipeline's in-write
  counts (`evidence/drills/2026-12-15_sort_order_double_count.md`). Instead
  maintenance sorts during compaction: the same read benefit, paid
  off-peak. After compaction, Adwoa's query read 3 files (70.7 MB) in
  1.21 s on the live table, against 53 files (265 MB) in 3.41 s before the
  layout changes.

### Alternative C: Snappy instead of zstd

- **How it would work:** Spark's usual default codec.
- **Why it is attractive:** 23% faster writes (48.7 s against 63.5 s):
  the single biggest lever left on the 20-minute target.
- **Why rejected:** 39% more bytes (356.5 against 255.6 MiB) on every
  query Adwoa and Module 5B will ever run, and on disk for every snapshot
  kept for audits. The rebuild happens rarely; the reads happen every day.
  If the 20-minute target were contractual, this is the switch to flip
  first. It is one setting (`PARQUET_COMPRESSION`).

### Alternative D: No partitions, rely on file statistics

- **How it would work:** One flat table; Iceberg's min/max per file prunes.
- **Why it is attractive:** No partition design to get wrong.
- **Why rejected:** Unsorted files each span the whole period, so nothing
  can be skipped: 214.9 MiB read for a two-hour window, against 85.3 MiB by
  month. A single-month rerun also needs month boundaries to replace
  exactly one month in one commit.

## Consequences

- **What this buys:**
  * Month boundaries give atomic single-month replacement, which
    reprocessing relies on.
  * Category pruning cut Adwoa's typical query from 265 MB to 82 MB read,
    under a third, before compaction.
  * After maintenance, the 108 million events sit in 120 sorted files of
    1.53 GB (`evidence/run_logs/20261215T160800Z-maintenance.json`, down
    from 3,421 files and 1.80 GB; the final code's rebuilds gave the same
    files and bytes, `evidence/run_logs/20261217T091818Z-maintenance.json`). Expiry with a 12-hour window cut the
    bytes kept for time travel from 10.8 GB to 5.66 GB
    (`evidence/run_logs/20261215T083752Z-maintenance.json`).
- **What this costs:**
  * Between a rebuild and the next maintenance run, the files are small.
    With the category partition, each writing task writes one file per
    category, so a full rebuild leaves about 3,400-3,500 event files;
    compaction brought them to 120 in 368.1 s, 364.5 s and 387.3 s in three
    runs (`evidence/run_logs/20261215T112248Z-maintenance.json`,
    `evidence/run_logs/20261215T160800Z-maintenance.json`,
    `evidence/run_logs/20261217T091818Z-maintenance.json`).
    Maintenance therefore belongs straight after any full rebuild.
  * A sorted compaction of the whole history takes about 6 minutes on the
    category-partitioned table (364.5-387.3 s); before the category
    partition it took 12.4 minutes (743.7 s).
  * A query spanning many months but one hour of the day gets no help from
    partitioning.
- **What it costs the client if I am wrong:**
  * If Adwoa's questions shift to all categories over short windows,
    day-level layout would have been faster for her.
  * Re-partitioning is another metadata change plus compaction (ADR-005),
    not a rebuild.
- **What would make me revisit this:**
  * Query logs showing mostly cross-category, short-window queries.
  * Module 5B's micro-batches leaving thousands of files per day between
    compactions. Then compaction moves to daily.
  * The full-rebuild target having to hold even straight after a restart.
    That would need faster writes (snappy) or more cores; neither was
    measured for that case.

## What this survives

- **Triple the volume:** months get three times fuller files, closer to
  the 128 MB target, and the partition count does not change.
- **Module 5B appends:** new files land in the current spec. Maintenance
  folds them in.
- **Reprocessing a month:** it replaces exactly that month, in whatever
  spec is current.
