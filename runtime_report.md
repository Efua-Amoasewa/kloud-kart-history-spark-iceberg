# Runtime report: rebuilding and querying two years of Kloud Kart history

## Target

| Target (from the brief) | Measured | Met? |
|---|---|---|
| Full rebuild of the curated history in under 20 minutes on the lab machine | **19.2 minutes** (1,154 s), final code; the previous run of near-identical code took 22.4 minutes (1,341 s) | **Met in the final run, by 46 s. Borderline:** runs on this laptop vary by up to ±25% |
| One month reprocessed in under 3 minutes, without touching the others | **131 s, 134 s, 139 s** (three different months) | **Yes** |
| Single-month result identical to the full rebuild | identical row counts and row hashes, all 24 months, both tables | **Yes** |

## Method

- **Hardware / container spec:**
  * Laptop: Intel Core i7-10510U (4 cores, 8 threads, 1.80 GHz base), 32 GB RAM, Windows 11 Pro.
  * Docker 29.9.3, Compose 5.7.0, WSL2 kernel 6.18.58.1.
  * Spark runs in the bundle's `spark` container, pinned to 4 CPUs and 6 GB with no swap:
    `quay.io/jupyter/pyspark-notebook:2026-07-13`, Spark/PySpark 4.1.2, Iceberg 1.11.0,
    Python 3.13.14, `local[4]`, 4 GB driver.
  * The Pandas baseline runs in the bundle's `pandas` service, pinned to 2 CPUs and 2 GB, no swap.
  * The limits were never changed.
  * Every run log records the environment it ran in (`environment` in each
    `evidence/run_logs/*.json`). `cpus_visible` there reports the host's 8
    logical CPUs; the container's quota is 4.
- **Data:** the `cohort_1` history from `generate_history.py` at scale 1.0:
  2,156,991,958 bytes in 9,257 files; 107,923,388 events and 5,310,290 order lines.
- **What was timed:**
  * Full rebuild and month runs: from the run log's `started_at` to
    `finished_at` (`run_pipeline.py`, submitted with `spark-submit`). This
    covers every stage from the contract check to the promotion table; only
    `spark-submit`'s own launch is outside it.
  * Stage times are the `seconds` of each stage in the same log.
  * Baseline: wall time of the report script as a child process; peak
    memory from the container's cgroup (`memory.peak`), the figure the 2 GB
    limit is enforced on.
- **Runs, warm or cold, and which figure is reported:**
  * Each full rebuild and month run is a fresh `spark-submit`, so cold.
  * The tuning steps run one after another in one session. The first step
    of a session runs cold and was 20-25 s slower in every session that
    repeated a step, so warm repeats are reported where they exist.
  * The laptop's timings vary by up to ±25% between identical runs
    (OneDrive sync and a browser were running), so single runs are labelled
    as such.
- **How to reproduce:** the commands in `README.md`. Tuning:
  `jobs/measure_tuning.py --month <m> --steps ...`. Layout:
  `jobs/measure_layout.py`. Baselines: `baseline/measure_baseline.py`.
  Per-stage Spark evidence: `jobs/summarize_event_log.py` on the run's
  event log, or the history server (`docker compose --profile history up -d
  spark-history`, then http://localhost:18080).

## Results

### Where Adwoa's Pandas script fails (2 GB, 2 CPUs)

| Data (cohort_1) | Size on disk | Result | Wall time | Peak memory |
|---|---|---|---|---|
| 2% (dev) | 84 MB | finished, 74 promotions | 81.7 s | 1,486 MiB |
| **2.5%** | 95 MB | **finished, the largest scale it survives** | 82.9 s | 1,774 MiB (script's own peak 1,824 MiB in a 49.0 s rerun) |
| 3% | 107 MB | killed out of memory | 83.4 s | 2,048 MiB (limit) |
| 4% | 130 MB | killed out of memory | 72.3 s | 2,048 MiB |
| 5% | 153 MB | killed out of memory | 65.5 s | 2,048 MiB |
| 100% (history) | 2,157 MB | **killed out of memory after 44.2 s, before printing a line** | 44.2 s | 2,048 MiB |

**Why:**
* It reads every column of every file into memory and concatenates them.
  Parquet's compressed columns become uncompressed pandas objects, with
  text held as one Python object per value.
* Before it can compute anything, it needs the whole history in memory at
  once.
* Peak memory is already 1,486 MiB at 2% of the data, and memory grows
  with the data. A bigger laptop only moves the wall: the full history
  would need tens of gigabytes this way.

### The same job on one machine, done differently (2 GB, 2 CPUs)

`baseline/streaming_promo_report.py` computes the same promotion table with
the pipeline's own cleaning rules, on the same 2 GB laptop:

| Data | Chunk | Result | Wall time | Container peak | Script's own peak |
|---|---|---|---|---|---|
| 2% (dev) | 1 month | finished | 33.6 s | 467 MiB | not recorded |
| 1x (history) | 1 month | killed in the 14th month | 106.9 s | 2,048 MiB | not recorded |
| **1x (history)** | **8 days** | **finished, 74 promotions** | 203.0 s (first run); **107.6 s** (rerun) | 1,461 / 1,484 MiB | **1,548 MiB** |
| 2x (`--scale 2.0`, 4.13 GB) | 8 days | killed out of memory | 116.2 s | 2,048 MiB | 2,112 MiB |
| **2x** | **4 days** | **finished, 74 promotions** | **231.7 s** | 1,744 MiB | **1,675 MiB** |

It reads only the four to ten columns it needs, filters rows while
scanning, and keeps only hourly totals. **Memory follows the chunk size,
not the length of the history:** twice the data with half-size chunks fits
in the same 2 GB.

"Container peak" is the cgroup's `memory.peak`, the figure the 2 GB limit is
enforced on. It includes file cache the kernel reclaims under pressure, so
it can sit near 2 GB without danger: two exploratory runs with smaller
chunks (2x with 2-day chunks, 1x with 4-day chunks) read 2,048 and 1,963 MiB
there and finished. "Script's own peak" is the script's peak resident memory
(`getrusage`), recorded from the 107.6 s run on. The 1x run took 203.0 s the
first time and 107.6 s when the files were already in the operating
system's cache.

### The Spark pipeline (4 CPUs, 6 GB)

| Run | What changed | Wall time | Events part | Order-lines part |
|---|---|---|---|---|
| First version (`20261214T143927Z`) | Iceberg's default hash write distribution, full-row dedupe window, cached counting pass | stopped after 2 of 24 months (kill rehearsal); 265.1 s for 6,663,713 events; **projected about 72 minutes** in proportion to events (a projection, not a measurement) | 228.0 s for 2 months | 37.1 s for 2 months |
| Rebuild 1 (`20261214T150641Z`) | distribution none, id-only dedupe, counts observed during the write | **1,510 s (25.2 min)** | 1,020.9 s | 239.2 s |
| Rebuild 2 (`20261214T153216Z`) | filters pushed down to raw files | 1,572 s (26.2 min) | 1,103.1 s | 235.7 s |
| Rebuild 3 (`20261214T161345Z`) | three months per commit, 16 MB splits, edge folders only for the outside-history search | 1,424 s (23.7 min) | 999.7 s | 146.1 s |
| Rebuild 4 (`20261215T072609Z`) | 256 KB file open cost, hourly activity in one scan | 1,341 s (22.4 min) | 1,047.5 s (78.1%) | 155.5 s (11.6%) |
| **Final code (`20261215T105157Z`)** | mid-lab partition spec in place (month + category), repeated ids kept inside Spark (the 2x fix) | **1,154 s (19.2 min)** | 883.8 s (76.6%) | 135.0 s (11.7%) |

Rebuild 2 had faster code than rebuild 1 but took longer. That is the
laptop's run-to-run variation, and it is why single-run comparisons below
are backed by stage-level evidence and not by totals alone.

Every one of these runs reconciled every raw row: 107,923,388 events (583
outside the history window, 429,495 re-sent duplicates removed) and
5,310,290 order lines (220,811 superseded by the November re-export).

### Twice the volume (`--scale 2.0`, the generator's maximum)

| Run | Result | Wall time |
|---|---|---|
| First attempt (`20261215T094944Z`) | **killed for memory** in the duplicate quarter after five quarters had committed (the driver held about 863,000 repeated ids; fixed, `evidence/drills/2026-12-15_2x_driver_out_of_memory.md`) | 1,461 s before the kill |
| After the fix (`20261215T101613Z`) | succeeded: 216,001,964 events (863,142 duplicates, 827 outside the window) and 10,621,155 order lines reconcile | **2,069 s (34.5 min)** |

Twice the data took 1.54x the time. ADR-001 projects triple volume from these two points.

### Two independent implementations agree

The Spark promotion table and the single-machine streaming report share
only the business rules. Compared promotion by promotion
(`evidence/analysis/streaming_vs_spark.csv`, `jobs/compare_with_streaming.py`),
**all 74 promotions match**: views, cart adds, purchases and orders exactly,
and net revenue within one cedi. Both total 195,632 orders and
GH₵447,717,219.07.

### Single-month reprocessing

| Month | Wall time | Events stage | Note |
|---|---|---|---|
| 2025-12 (busiest month) | 131 s | 65.1 s | |
| 2026-02 (the re-sent days) | 134 s | 65.3 s | |
| 2026-03 (Finance's corrections) | 139 s | 61.6 s | corrections re-applied: 26.6 s |
| 2026-07, first run after the mid-lab change | **188 s (over target)** | 100.7 s | re-applied all 1,884 corrections to fill the new reason column (29.3 s) |
| 2026-08, 2026-09 after the change | 124 s, 124 s | 59.9 s, 58.7 s | |
| **2025-12 at twice the volume** | **218 s (over target)** | 132.2 s | `--dataset scale_2.0` |
| **2026-03 at twice the volume** | **189 s (over target)** | 98.0 s | corrections re-applied: 31.6 s |

After the three runs (December, February, March),
`jobs/check_month_matches_full.py` compared both tables with the full
rebuild's snapshot. Row counts and a hash of every row's values matched in
all 24 months (`evidence/equivalence/20261215T075707Z-equivalence-2026-03.json`).

## Before / after

### Tuning steps on one month of events

December 2025, 6,785,351 events (`evidence/tuning/`). Each row changes one
thing. The first block ran the first version of the month build, the second
the reworked one.

| Step | Before | After | Change | Why (Spark UI evidence) |
|---|---|---|---|---|
| Adaptive execution off (Spark defaults: 200 shuffle partitions, AQE on) | 122.2 s (cold, first step) | 100.2 s | -18% (partly warm-up) | |
| Shuffle partitions 200 to 16 (AQE on) | 100.2 s | 92.2 s | -8% | fewer, fuller shuffle tasks for 4 CPUs |
| Write distribution hash to none | 92.2 s | 86.3 s | -6% | hash sent each month to one writing task |
| Write distribution none to range (sorted) | 86.3 s | 101.0 s | +17%, rejected | extra sampling and sort shuffle |
| Code rework: id-only dedupe, counts observed during the write (both warm, distribution none, 128 MB splits) | 86.3 s | 43.2 s | -50% | removes a 546 MiB shuffle with 397 MiB spilled, and a 44 s cached counting pass |
| Input splits 128 MB to 16 MB (warm repeats) | 43.2 s, 43.8 s | 39.7 s | -9% | 4 tasks became 18; slowest task 24.8 s became 9.6 s |

On August 2025 (micro-batch month, 3,936 raw files):

| Step | Before | After | Change | Why |
|---|---|---|---|---|
| 16 MB splits with the default 4 MB open cost | 65.4 s at 128 MB | 112.7 s (warm) | +72% | each task held about 3 tiny files: 984 tasks |
| Open cost 4 MB to 1 MB | 112.7 s | 75.9 s | -33% | 246 tasks |
| Open cost 1 MB to 256 KB | 75.9 s | 64.1 s | -16% | 70 tasks |

Against the original 128 MB splits (65.4 s warm), the 16 MB / 256 KB pair
is about level on a micro-batch month (-2%). The open cost removes the
penalty that small splits put on small files; the gain of 16 MB splits is on
the platform months (December above).

### Stage-level evidence of uneven work

From the event logs, `evidence/spark_ui/untuned_rebuild_hash_distribution.json`:

* **Writes on one task.** Under hash distribution, the October and November
  2024 writes each ran as one task: 24.7 s and 30.3 s, reading 234.3 MiB and
  243.0 MiB of shuffle, while the other three CPUs idled.
* **Read stragglers.** A legacy read stage's slowest task took 62.3 s
  against a median of 9.1 s (6.8x). The legacy exporter wrote row groups of
  1,048,576 rows, which no task can split.

ADR-004 has the full analysis.

### File layout experiments

The last 90 days of events (2026-07-01 to 2026-09-30, 16.35 million rows),
written six ways. Each query is the median of 3 warm runs; files and bytes
read come from Iceberg's own scan metrics (`evidence/layout/20261215T082513Z-layout.json`).

| Layout | Write | Files | Size | 90 days, one category | 2-hour promotion, all categories |
|---|---|---|---|---|---|
| Unpartitioned, zstd | 56.5 s | 34 | 261.7 MiB | 1.99 s, 236.7 MiB read | 1.00 s, 214.9 MiB read |
| By month, zstd | 63.5 s | 3 | 255.6 MiB | 1.12 s, 255.6 MiB | 0.37 s, 85.3 MiB |
| By month and category, sorted by time | 111.0 s | 19 | 224.3 MiB | **0.91 s, 68.8 MiB** | 0.30 s, 61.4 MiB |
| By day, zstd | 58.0 s | 92 | 238.5 MiB | 1.35 s, 233.7 MiB | **0.13 s, 2.4 MiB** |
| By month, snappy | **48.7 s** | 6 | 356.5 MiB | 1.20 s, 356.5 MiB | 0.42 s, 119.6 MiB |
| By month, gzip | 60.5 s | 3 | 251.2 MiB | 1.11 s, 251.2 MiB | 0.39 s, 83.9 MiB |

Raw small files against the same rows compacted
(`evidence/layout/20261215T083455Z-layout.json`): August 2025 as delivered
(3,936 files, 5,598,751 rows) read in **46.3 s**. After compaction into 70
files it read in **1.5 s**, with identical content (a checksum over every
event id).

On the live table, before and after the mid-lab partition change (ADR-005):

| Query | Before | After | Change | After the next compaction |
|---|---|---|---|---|
| 90 days, one category | 3.41 s, 53 files, 265 MB read | **1.24 s, 25 files, 82 MB read** | -64% time, -69% bytes | 1.21 s, 3 files, 71 MB |
| 2 hours, all categories | 0.60 s, 6 files, 50 MB | 0.92 s, 35 files, 90 MB | +53% time, +79% bytes | 0.52 s, 5 files, 77 MB |

## Caveats

- **The full-rebuild target is borderline.** The final code's run took
  19.2 minutes; the run before it, with nearly the same code, took 22.4.
  About three quarters of a rebuild goes on reading, checking,
  de-duplicating and writing the 107.9 million events (76.6% in the final
  run). The July-September 2025 quarter, with its thousands of micro-batch
  files, costs the most: 178.5 s against 75.8-117.3 s for the other
  quarters. What would make the target safe rather than borderline:
  1. A machine with more cores. The work is spread over every core; the
     tasks are no longer the bottleneck.
  2. Writing snappy instead of zstd: 23% faster writes, but 39% more bytes
     for every later query.
  3. Not rebuilding in full at all: a month takes about 2 minutes, and
     nothing in the brief's day-to-day work needs a full rebuild.
- **Variation between runs.** Identical runs differed by up to ±25%. The
  full-rebuild figures are single runs, not medians: each costs about 20
  minutes, and five rebuilds of the evolving code were measured instead of
  repeating one. Treat the totals as ±5 minutes; the stage-level
  comparisons are firmer.
- **After the final-code rebuild**, both tables were compared with their
  state before it: identical row for row in all 24 months
  (`evidence/equivalence/20261215T111118Z-equivalence-2026-02.json`).
- **The 72-minute figure for the first version is a projection** from its
  first two months, not a measurement.
- **Warm against cold.** In-session tuning steps after the first are warm;
  full rebuilds and month runs are cold.
- **Triple the volume** is covered in ADR-001.
