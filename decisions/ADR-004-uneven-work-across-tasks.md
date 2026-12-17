# ADR-004: Size the work per task from the export's own file layout, and let every task write

- **Status:** Accepted
- **Date:** 2026-12-15 (figures updated 2026-12-17, after the second review's re-measurement)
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
| Reading micro-batch months | 984 tasks of ~4 files each for August 2025 (3,936 files, `evidence/tuning/20261214T163800Z-tuning-2025-08.json`) | The early platform exporter wrote 96 small files a day (August 2025: about 1,400 rows each). Spark's 4 MB "open cost" per file packs only ~4 into a 16 MB split |

The best-seller is a different kind of unevenness. It accounts for 14% of
all product events (`evidence/diagnosis/history/product_skew.csv`), and it would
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
- **Why rejected:** For now. It shuffles every legacy row, about 3.5 million
  per month, to fix the decode of two or three large row groups. Legacy
  quarters are on average no slower than platform quarters: 66-99 s against
  126-138 s in rebuild `20261214T161345Z`; in the 15 December rebuild
  (`20261215T152726Z`) 76.4-126.1 s (mean 95.7 s) against 97.4-120.7 s
  (mean 109.5 s). Both comparisons leave out July-September 2025 (226.6 s
  and 216.9 s): it mixes the last legacy month with 8,555 platform
  micro-batch files (`evidence/tuning/20261216T145620Z-listing.json`), so
  it measures the small-file cost, not legacy row groups against platform
  files.
- **Measured when the revisit trigger was met (16 December):** November
  2024, a legacy month, rebuilt four times in one session at the final
  settings, alternating
  (`evidence/tuning/20261216T145929Z-tuning-2024-11.json`):

  | Run | Without the spread | With the spread |
  |---|---|---|
  | First | 51.7 s | 60.4 s |
  | Second | 33.8 s | 49.4 s |
  | Write stage: slowest task over median | 12.6x and 12.1x | 1.3x |

  The spread removes the straggler, as intended, but the round-robin
  shuffle of every legacy row costs more than the straggler did: the month
  was 9-16 s slower each time. So it stays off. This is one month, not a
  full rebuild; the result is clear enough that a 20-minute full rebuild
  per setting was not spent on it.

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
  * Distribution `none` writes up to one file per task per partition. With
    the category partition (ADR-005) that is one file per task per category:
    a full rebuild leaves about 3,400 small event files instead of a few
    hundred of ~128 MB. The maintenance job compacts them to 120
    (`jobs/maintain_tables.py`, ADR-002).
  * Legacy months keep one slow task. In the 15 December rebuild the slowest task
    of three stages took 11.2x, 3.2x and 9.1x the median (24.1 s against
    2.2 s in the worst), in the quarters with legacy files
    (`evidence/spark_ui/final_rebuild.json`); after the re-tuning, the same
    three stages took 10.7x, 2.1x and 9.6x
    (`evidence/spark_ui/retuned_rebuild.json`).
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
    log (`jobs/summarize_event_log.py`). **This trigger is now met** by the
    15 December rebuild (11.2x). Alternative C was measured in response (above)
    and made a legacy month slower, so the straggler is accepted. What
    would change that: a cheaper way to split the legacy row groups, such
    as a one-off rewrite of the legacy export into smaller row groups if
    the raw files ever stop being evidence that must stay untouched.

## What this survives

- **Triple the volume:** more rows per day mean more, fuller splits. The task
  count grows with the data and stays above the CPU count.
- **A month reprocessed alone:** it uses the same settings and the same layout.
- **Module 5B appending live data:** distribution `none` means a streaming
  micro-batch writes with whatever parallelism it has, with no extra shuffle
  per batch.
