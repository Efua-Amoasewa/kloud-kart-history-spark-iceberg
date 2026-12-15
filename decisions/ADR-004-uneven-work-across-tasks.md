# ADR-004: Size the work per task from the export's own file layout, and let every task write

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Spark on the lab machine has four CPUs. A stage finishes only when its
slowest task does, so uneven work leaves CPUs idle and the whole rebuild
waits. The exports produce four different kinds of unevenness, each measured
(stage figures from `evidence/spark_ui/` and `evidence/tuning/`):

| Where | What the Spark UI showed | Cause |
|---|---|---|
| Writing a month (untuned) | **1 task** wrote the whole month: 24.7 s (Oct 2024) and 30.3 s (Nov 2024), each reading 234-243 MiB of shuffle, while three CPUs idled | Iceberg's default `hash` write distribution groups rows by partition, and a month is one partition |
| Reading legacy months | Slowest task **6.8x** the median (62.3 s against 9.1 s) | The legacy exporter wrote row groups of 1,048,576 rows. Spark cannot split a row group, so one task gets a million rows and another 88,000 |
| Reading platform months | 4-5 tasks for a month on 4 CPUs: the fifth runs alone | 128 MB input splits over daily files of about 220,000 rows |
| Reading micro-batch months | 984 tasks of ~3 files each for August 2025 | The early platform exporter wrote 96 files a day of about 1,200 rows. Spark's 4 MB "open cost" per file packs only ~3 into a 16 MB split |

The best-seller is a different kind of unevenness. It accounts for 14% of
all product events (`evidence/diagnosis/*/product_skew.csv`), and it would
skew any step that shuffles by product. No step in this pipeline does:
the category lookup is a broadcast join (1,200 products), and the hourly
counts aggregate partially on each task before shuffling.

## Decision

I let every task write its own files (`write.distribution-mode = none`) and
size the input splits from the exports' own files: 16 MB splits with a
256 KB per-file open cost. I leave the legacy row groups whole and shuffle
nothing by product.

## Alternatives considered

### Alternative A: Keep Iceberg's hash distribution and add tasks elsewhere

- **How it would work:** Leave the default; raise shuffle partitions.
- **Why it is attractive:** Hash distribution writes one file per partition
  per task, so file counts stay low without compaction.
- **Why rejected:** With one partition per month, the extra partitions are
  empty, and the write stays on one task. Measured on December 2025: 92.2 s
  with hash against 86.3 s with none, on the same code.

### Alternative B: Range distribution, sorted by time

- **How it would work:** `write.distribution-mode = range` with a time sort
  order, so tasks write contiguous time ranges.
- **Why it is attractive:** Files cover disjoint time ranges, so a one-day
  query can skip more files.
- **Why rejected:** For now. 101.0 s against 86.3 s for none on December
  2025: the extra sampling and sort shuffle cost more than they saved at
  write time. Whether the read side earns that back is measured separately
  in the layout experiments (ADR-002).

### Alternative C: Deal legacy rows out evenly with a round-robin shuffle

- **How it would work:** `repartition(16)` straight after reading legacy
  files (`SPREAD_LEGACY_ROW_GROUPS`).
- **Why it is attractive:** It removes the 6.8x straggler.
- **Why rejected:** It shuffles every legacy row, about 3.5 million per
  month, to fix the decode of two or three large row groups. Legacy quarters
  already run in 66-99 s against 126-137 s for platform quarters (rebuild
  `20261214T161345Z`; 95-122 s against 119-148 s in the final rebuild), so they
  are not what decides the 20-minute target. The option stays, off and
  documented, in case the legacy share of the data grows.

### Alternative D: Compact the raw exports first

- **How it would work:** Rewrite the micro-batch days into larger files.
- **Why it is attractive:** It would remove the small-file cost at its source.
- **Why rejected:** The raw exports are evidence and must not be modified
  (brief). A compacted *copy* would mean every rebuild reads the small files
  anyway to make the copy. Packing them into fewer tasks gets most of the
  benefit. Honestly framed: with 16 MB splits and the default 4 MB open
  cost, August 2025 took 112.7 s. The 256 KB open cost brought it to 64.1 s,
  which only gets back to where 128 MB splits already were (65.4 s). For
  micro-batch months the open cost undoes the penalty of small splits; the
  real gain of 16 MB splits is in the platform months.

## Consequences

- **What this buys:** All four CPUs work during writes and reads. December
  2025, the busiest month, took 122.2 s with the first code and Spark's
  defaults. With the reworked month build and these settings it takes
  39.7 s warm, against 43.2-43.8 s for the same code with 128 MB splits.
  The 122.2 s run was the first of its session (cold), so part of that gap
  is warm-up. `runtime_report.md` separates the two.
- **What this costs:**
  * Distribution `none` writes up to one file per task per partition, so a
    month lands as 16-20 files of a few tens of MB rather than a few of
    ~128 MB. The maintenance job compacts them (`jobs/maintain_tables.py`).
  * Legacy months keep one slow task.
- **What it costs the client if I am wrong:**
  * The target-time figures in `runtime_report.md` would not hold on a
    machine with more CPUs without retuning.
  * Nothing else changes: these settings change speed, not results. The
    full-rebuild reconciliation and the single-month equivalence check run
    with them on.
- **What would make me revisit this:**
  * A future export with different file sizes. The 16 MB / 256 KB pair is
    tuned to these exporters.
  * More CPUs.
  * A slowest-over-median ratio above 3 on any stage in a new run's event
    log (`jobs/summarize_event_log.py`).

## What this survives

- **Triple the volume:** more rows per day mean more, fuller splits. The task
  count grows with the data and stays above the CPU count.
- **A month reprocessed alone:** it uses the same settings and the same layout.
- **Module 5B appending live data:** distribution `none` means a streaming
  micro-batch writes with whatever parallelism it has, with no extra shuffle
  per batch.
