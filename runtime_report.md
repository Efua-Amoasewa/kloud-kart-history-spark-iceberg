# Runtime report: rebuilding and querying two years of Kloud Kart history

## Target

| Target (from the brief) | Measured | Met? |
|---|---|---|
| Full rebuild of the curated history in under 20 minutes on the lab machine | Four runs of the final code: 1,062 s (17.7 min) and 1,172 s (19.5 min) on a warmed-up laptop; 1,397 s (23.3 min) as the first run after a restart; 1,867 s (31.1 min) while the antivirus was scanning | **Met on a warmed-up laptop** (2 of 2 such runs). Missed straight after a restart and during an antivirus scan (see Caveats) |
| One month reprocessed in under 3 minutes, without touching the others | 151 s, 121 s, 118 s (2025-12, 2026-02, 2026-03, final code); every other month's fingerprint unchanged | **Yes** |
| Single-month result identical to the full rebuild | Identical row counts and hash fingerprints in every month (all 24, both tables) | **Yes** |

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
    run log's JSON in `evidence/run_logs/`). `cpus_visible` reports the
    host's 8 logical CPUs; logs from the final code also record `container_cpu_quota`: 4.0.
- **Data:** the `cohort_1` history from `generate_history.py` at scale 1.0:
  2,156,991,958 bytes in 9,257 files (9,255 Parquet, 2 CSV); 107,923,388
  events and 5,310,290 order lines.
- **What was timed:**
  * Full rebuilds and month runs: wall time from the run log's `started_at`
    to `finished_at` (`run_pipeline.py` under `spark-submit`). This covers
    every stage from the contract check to the promotion table; only
    `spark-submit`'s own launch is outside it.
  * Stage times are the `seconds` of each stage in the same log. They add up
    to the wall time to within two seconds.
  * Baseline: wall time of the report script as a child process; memory from
    the container's cgroup and the script's own peak (see that section).
- **Runs, warm or cold, and which figure is reported:**
  * Each full rebuild and month run is a fresh `spark-submit`, so Spark
    starts cold. The operating system's file cache may still hold the raw
    files from an earlier run; after a restart it does not (Caveats).
  * Tuning steps run one after another in one session. The first step of a
    session runs cold; where a step was repeated, the warm repeat is reported.
  * The laptop's timings vary between identical runs (OneDrive sync and a
    browser were running). The widest measured pair differs by ±20% around
    its mean: the same final-settings step without adaptive execution took
    71.5 s and 47.9 s in one session, while the pair with it on took 76.5 s
    and 82.9 s (±4%), all in
    `evidence/tuning/20261215T160144Z-tuning-2025-12.json`. So single runs
    are labelled as such, and medians are given where a scenario ran more
    than once.
- **How to reproduce:** the commands in `README.md`. Tuning:
  `jobs/measure_tuning.py --month <m> --steps ...`. Layout:
  `jobs/measure_layout.py`. Baselines: `baseline/measure_baseline.py`.
  Per-stage Spark evidence: `jobs/summarize_event_log.py` on the run's event
  log, or the history server (`docker compose --profile history up -d
  spark-history`, then http://localhost:18080).

## Results

Not every row comes from the final code. The **Code** column says which
version ran:
* *final*: the code after the second review (16 December). The pipeline's
  code has not changed since commit `3de031a`; later commits only add
  reporting jobs and the run log's git check. Every run log records the
  commit it ran on (`git_commit` in its `environment`);
* *15 December*: the code after the first review (`20261215T152726Z` in
  the pipeline table below), which does the same work more slowly;
* *rebuild 5*: the code just before the first review's fixes
  (`20261215T105157Z`);
* *earlier script*: an earlier version of
  `baseline/streaming_promo_report.py`.

p95 is not given for scenarios with four runs or fewer: with so few runs it
would be the worst run.

| Scenario | Code | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|---|
| Full rebuild, 1x history, every run | final | 4 | 1,284.5 s (21.4 min) | n/a | 1,867 s (31.1 min) | 2 of 4 under 20 min: both runs on a warmed-up laptop |
| Full rebuild, 1x, warmed-up laptop | final | 2 | 1,117 s (18.6 min) | n/a | 1,172 s (19.5 min) | Yes |
| Full rebuild, 1x history | 15 December (1,235 s), rebuild 5 (1,155 s) | 2 | 1,195 s (19.9 min) | n/a | 1,235 s (20.6 min) | Borderline, superseded by the final code |
| Full rebuild, 1x, adaptive execution off | 15 December | 1 | 1,393 s (23.2 min) | n/a | 1,393 s | No (setting rejected) |
| One month, 1x (2025-12, 2026-02, 2026-03) | final | 3 | 121 s | n/a | 151 s | Yes (under 180 s) |
| One month, 1x (the same three months) | 15 December | 3 | 124 s | n/a | 135 s | Yes |
| Full rebuild, 2x volume | rebuild 5 | 1 | 2,069 s (34.5 min) | n/a | 2,069 s | No (2x is beyond the brief's volume) |
| One month, 2x volume (2025-12, 2026-03) | rebuild 5 | 2 | 204 s | n/a | 218 s | No (just over 180 s) |
| Promotion report on the 2 GB laptop, 1x, 8-day chunks (single-machine alternative) | final (112.5 s), 15 December (141.7 s), earlier script (107.6 s, 203.0 s) | 4 | 127.1 s | n/a | 203.0 s | Finished every time (no target set) |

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
  Parquet's compressed columns become uncompressed pandas objects, with text
  held as one Python object per value.
* Before it can compute anything, it needs the whole history in memory at
  once.
* Peak memory is already 1,486 MiB at 2% of the data, and memory grows with
  the data. A bigger laptop only moves the wall: the full history would need
  tens of gigabytes this way.

### The same job on one machine, done differently (2 GB, 2 CPUs)

`baseline/streaming_promo_report.py` computes the promotion table with the
pipeline's business rules on the same 2 GB laptop:

| Data | Chunk | Result | Wall time | Container peak | Script's own peak |
|---|---|---|---|---|---|
| 2% (dev) | 1 month | finished | 33.6 s | 467 MiB | not recorded |
| 1x (history) | not recorded (first version of the script) | killed out of memory in its third month | 26.2 s | 2,048 MiB | not recorded |
| 1x (history) | 1 month | killed in the 14th month | 106.9 s | 2,048 MiB | not recorded |
| **1x (history)** | **8 days** | **finished, 74 promotions** | 203.0 s, 107.6 s (earlier script), 141.7 s (15 December), **112.5 s** (final code) | 1,461 / 1,484 / 2,048 / 2,048 MiB | not recorded / 1,548 / 1,526 / **1,551 MiB** |
| 1x (history) | 4 days | finished, 74 promotions | 136.6 s | 1,963 MiB | not recorded |
| 2x (`--scale 2.0`, 4.13 GB) | 8 days | killed out of memory | 116.2 s | 2,048 MiB | 2,112 MiB |
| **2x** | **4 days** | **finished, 74 promotions** | 243.9 s, **231.7 s** | 2,048 / 1,744 MiB | not recorded / **1,675 MiB** |
| 2x | 2 days | finished, 74 promotions | 268.2 s | 2,048 MiB | not recorded |

Every run is in `evidence/baseline/` under its start time, for example
`evidence/baseline/20261217T092817Z_streaming_history.json` for the 112.5 s
run. Notes on the table:
* The 112.5 s run used the final script (cut-over days excluded from the
  baselines) and the 141.7 s run the 15 December one; every other run in
  this table used an earlier version.
* The 112.5 s and 141.7 s runs record `chunk_days` as null: no `--chunk-days` was
  passed, so the script's default applied (`DEFAULT_CHUNK_DAYS = 8` in
  `baseline/streaming_promo_report.py`). The 203.0 s run predates the
  `chunk_days` field; the version committed just after it (commit `e1812d1`,
  14:38 UTC on 14 December) had a fixed 8-day chunk.
* The three finished 2x runs (4-, 2- and 4-day chunks) wrote byte-identical
  promotion reports.

It reads only the four to ten columns it needs, filters rows while scanning,
and keeps only hourly totals. **Memory follows the chunk size, not the
length of the history:** twice the data with half-size chunks fits in the
same 2 GB.

"Container peak" is the cgroup's `memory.peak`, the figure the 2 GB limit is
enforced on. It includes file cache the kernel reclaims under pressure, so
it can sit at 2 GB without danger: the final-code run read 2,048 MiB there
and finished, its own memory peaking at 1,551 MiB. "Script's own peak" is
the script's peak resident memory (`getrusage`), recorded from the 107.6 s
run on. Wall times vary with how much of the data is already in the
operating system's file cache.

### The Spark pipeline (4 CPUs, 6 GB)

| Run | What changed | Wall time | Events part | Order-lines part |
|---|---|---|---|---|
| First version (`20261214T143927Z`) | Iceberg's default hash write distribution, full-row dedupe window, cached counting pass | stopped after 2 of 24 months (kill rehearsal); 265.1 s for 6,663,713 events; **projected about 72 minutes** in proportion to events (a projection, not a measurement) | 228.0 s for 2 months | 37.1 s for 2 months |
| Rebuild 1 (`20261214T150641Z`) | distribution none, id-only dedupe, counts observed during the write | 1,511 s (25.2 min) | 1,020.9 s | 239.2 s |
| Rebuild 2 (`20261214T153216Z`) | filters pushed down to raw files | 1,573 s (26.2 min) | 1,103.1 s | 235.7 s |
| Rebuild 3 (`20261214T161345Z`) | three months per commit, 16 MB splits, edge folders only for the outside-history search | 1,425 s (23.8 min) | 999.7 s | 146.1 s |
| Rebuild 4 (`20261215T072609Z`) | 256 KB file open cost, hourly activity in one scan | 1,341 s (22.4 min) | 1,047.5 s (78.1%) | 155.5 s (11.6%) |
| Rebuild 5 (`20261215T105157Z`) | mid-lab partition spec in place, repeated ids kept inside Spark (the 2x fix) | **1,155 s (19.3 min)** | 883.8 s (76.6%) | 135.0 s (11.7%) |
| 15 December code (`20261215T152726Z`) | the first review's fixes (rollback, null checks; no change to the work done) | 1,235 s (20.6 min) | 942.0 s (76.3%) | 167.7 s (13.6%) |
| 15 December code, adaptive execution off (`20261215T162041Z`) | `--spark-conf spark.sql.adaptive.enabled=false` | 1,393 s (23.2 min) | 1,064.2 s | 205.8 s |
| **Final code** (`20261216T151455Z`) | the second review's fixes, files listed in the driver, no re-read of an empty quarantine; the raw files in the file cache from runs just before it (host load not recorded) | **1,062 s (17.7 min)** | 804.9 s (75.8%) | 131.9 s (12.4%) |
| Final code, during an antivirus scan (`20261216T153446Z`) | same code; in a sample taken 20 minutes in, Microsoft Defender used about 3 of the 8 logical CPUs (`evidence/host_load_during_rebuild_20261216T153446Z.txt`) | 1,867 s (31.1 min) | 1,459.2 s | 217.3 s |
| Final code, first run after a restart (`20261217T073346Z`) | same code; Defender quiet (at most 47% of one CPU, `evidence/host_load_during_rebuild_20261217T073346Z.txt`), but every raw file read from disk | 1,397 s (23.3 min) | 1,113.0 s | 159.2 s |
| **Final code**, straight after it (`20261217T075859Z`) | same code; the raw files now in the file cache, Defender quiet (`evidence/host_load_during_rebuild_20261217T075859Z.txt`) | **1,172 s (19.5 min)** | 878.9 s (75.0%) | 151.4 s (12.9%) |

Rebuild 2 had faster code than rebuild 1 but took longer, and rebuild 5
and the 15 December run did the same work 80 s apart. That is the laptop's
run-to-run variation, which is why the comparisons below lean on
stage-level evidence and not on totals alone. The four final-code runs show
two of its causes:
* **Another program using the CPUs.** During the antivirus scan the whole
  run took 1.76 times as long as the run before it.
* **A cold file cache.** Just after a restart, the quarters with the most
  files slowed most (July-September 2025, 8,555 files: 245.5 s against
  146.0 s in the next run, with the same code and the antivirus quiet in
  both). This is an inference, not a measurement of disk reads: the first
  run after a restart has to read the raw files from disk, and the next
  run finds them in memory.

Every run reconciled every raw row: 107,923,388 events (583 outside the
history window, 429,495 re-sent duplicates removed) and 5,310,290 order
lines (220,811 superseded by the November re-export). After each of three
rebuilds on 15 December, both tables were compared with their state before it:
identical row counts and hash fingerprints in every month (all 24). A
fingerprint is the sum of a 64-bit hash of every row's values, so it is very
strong evidence, not a row-by-row diff
(`jobs/check_month_matches_full.py`; results in
`evidence/equivalence/20261215T111118Z-equivalence-2026-02.json`,
`evidence/equivalence/20261215T154808Z-equivalence-2026-03.json` and
`evidence/equivalence/20261215T164402Z-equivalence-2026-03.json`). The same
check after the final code's first two rebuilds, against the tables as they
were before the second review's fixes, found both tables identical in all
24 months (`evidence/equivalence/20261216T160651Z-equivalence-2026-03.json`):
the fixes changed no curated row.

### Twice the volume (`--scale 2.0`, the generator's maximum)

| Run | Result | Wall time |
|---|---|---|
| First attempt (`20261215T094944Z`) | **killed for memory** in the duplicate quarter after five quarters had committed (the driver held about 863,000 repeated ids; fixed, `evidence/drills/2026-12-15_2x_driver_out_of_memory.md`) | 1,462 s before the kill |
| After the fix (`20261215T101613Z`) | succeeded: 216,001,964 events (863,142 duplicates, 827 outside the window) and 10,621,155 order lines reconcile | **2,069 s (34.5 min)** |

Twice the data took 1.79x the time of rebuild 5, which ran exactly the same
code (1,155 s). ADR-001 projects triple volume from these two points.

### Two independent implementations agree

The Spark promotion table and the single-machine streaming report share only
the business rules. Compared promotion by promotion
(`evidence/analysis/streaming_vs_spark.csv`, `jobs/compare_with_streaming.py`),
**all 74 promotions match**: views, cart adds, purchases and orders exactly,
and net revenue within one cedi. Both total 195,632 orders and
GH₵447,717,219.07. The comparison was repeated with the final code of both,
with the same result (`evidence/run_logs/20261217T093015Z-compare-streaming.json`).

### Single-month reprocessing

| Month | Code | Wall time | Events stage | Note |
|---|---|---|---|---|
| 2025-12 (busiest month) | final | **151 s** | 77.9 s | |
| 2026-02 (the re-sent days) | final | **121 s** | 64.4 s | |
| 2026-03 (Finance's corrections) | final | **118 s** | 50.6 s | corrections re-applied (the log records 1,884 applied) |
| 2025-12, 2026-02, 2026-03 | 15 December | 124 s, 117 s, 135 s | 59.9 s, 63.0 s, 54.4 s | |
| 2025-12, 2026-02, 2026-03 | before the review | 131 s, 134 s, 139 s | 65.1 s, 65.3 s, 61.6 s | |
| 2026-07, first run after the mid-lab change | before the review | 188 s (over target) | 100.7 s | re-applied all 1,884 corrections to fill the new reason column (29.3 s) |
| 2026-08, 2026-09 after the change | before the review | 124 s, 124 s | 59.9 s, 58.7 s | |
| 2025-12 at twice the volume | rebuild-5 code | 218 s (over target) | 132.2 s | `--dataset scale_2.0` |
| 2026-03 at twice the volume | rebuild-5 code | 189 s (over target) | 98.0 s | corrections re-applied: 31.6 s |

After each of the three final-code month runs, `jobs/check_month_matches_full.py`
compared both tables with their snapshot just before it: row counts and
hash fingerprints (the sum of a 64-bit hash of every row's values; not a
row-by-row diff) matched in the reprocessed month and in all 23 others
(`evidence/equivalence/20261217T090208Z-equivalence-2025-12.json`,
`evidence/equivalence/20261217T090740Z-equivalence-2026-02.json`,
`evidence/equivalence/20261217T091322Z-equivalence-2026-03.json`).

### Open-table operations

* **Time travel on Finance's corrections.** The order lines read at the
  tagged snapshots (`VERSION AS OF 'before_finance_corrections'` and
  `'after_finance_corrections'`, `evidence/analysis/corrections_time_travel.csv`):

  | Version | Lines | Total discount | Net revenue | FS2603A net revenue |
  |---|---|---|---|---|
  | before_finance_corrections | 5,089,479 | GH₵113,329,123.69 | GH₵6,359,239,344.68 | GH₵2,382,056.08 |
  | after_finance_corrections | 5,089,479 | GH₵113,676,706.20 | GH₵6,358,891,762.17 | GH₵2,034,473.57 |

  The difference is exactly Finance's GH₵347,582.51, all in one promotion.
* **Maintenance**, with its effect
  (`evidence/run_logs/20261215T083752Z-maintenance.json`,
  `evidence/run_logs/20261215T160800Z-maintenance.json`,
  `evidence/run_logs/20261217T091818Z-maintenance.json`):

  | Run | Compaction | Snapshot expiry | Orphan clean-up |
  |---|---|---|---|
  | `20261215T083752Z`, expiry window 12 h | events 749 to 130 files (1.77 GB to 1.53 GB, sorted by time) in 743.7 s | events 89 to 19 snapshots, 4,957 unreferenced data files deleted; retained bytes 10.8 GB to 5.66 GB | dry run: 0 |
  | `20261215T160800Z`, default one-week window | events 3,421 to 120 files in 364.5 s; order lines 369 to 24 | nothing old enough to expire | 176 orphan files removed: superseded table-metadata versions (`vN.metadata.json`) left by earlier commits. No orphan data files: the killed and rolled-back writes had left none |
  | `20261217T091818Z`, final code, all nine tables (483 s in all) | events 3,421 to 120 files (1.68 GiB to 1.42 GiB) in 387.3 s; order lines 369 to 24; the reconciliation table 1,144 to 1; the hourly mart 108 to 24 | nothing old enough to expire | 433 orphan files removed across the tables |

## Before / after

### Tuning steps on one month of events

December 2025, 6,785,351 events (`evidence/tuning/`). The first block ran
the first version of the month build, the second the reworked one, the
third the final settings. Where a row changes more than one thing, it says so.

| Query / stage | Before | After | Change | Why (Spark UI evidence) |
|---|---|---|---|---|
| Adaptive execution off (Spark defaults: 200 shuffle partitions, AQE on) | 122.2 s (cold, first step) | 100.2 s | -18% (partly warm-up) | |
| Shuffle partitions 200 to 16 **and** adaptive execution back on (two changes) | 100.2 s | 92.2 s | -8% | fewer, fuller shuffle tasks for 4 CPUs |
| Write distribution hash to none | 92.2 s | 86.3 s | -6% | hash sent each month to one writing task |
| Write distribution none to range (sorted) | 86.3 s | 101.0 s | +17%, rejected | extra sampling and sort shuffle |
| Code rework: id-only dedupe, counts observed during the write (both warm, distribution none, 128 MB splits) | 86.3 s | 43.2 s | -50% | removes a 546 MiB shuffle with 397 MiB spilled, and a 44 s cached counting pass |
| Input splits 128 MB to 16 MB (warm repeats) | 43.2 s, 43.8 s | 39.7 s | -9% | 4 tasks became 18; slowest task 24.8 s became 9.6 s |
| Adaptive execution off at the final settings (two alternating pairs) | 76.5 s, 82.9 s (median 79.7 s) | 71.5 s, 47.9 s (median 59.7 s) | -25% on this month | but a whole rebuild with it off took 1,393 s against 1,155-1,235 s with it on, so it stays on |

Two later measurements, from the second review (16 December):

| Query / stage | Before | After | Change | Why (Spark UI evidence) |
|---|---|---|---|---|
| Listing July-September 2025's 8,555 raw files: Spark's distributed listing (threshold 32) against listing in the driver (threshold 100,000), alternating, no data read (`evidence/tuning/20261216T145620Z-listing.json`) | 86.2 s, 66.4 s | 3.1 s, 2.4 s | -96% | the 15 December rebuild's log had a 62.0 s stage of 8,555 tasks that read nothing (`evidence/spark_ui/final_rebuild.json`, stage 156); the re-tuned rebuild has none |
| Spreading legacy row groups, November 2024, final settings, alternating (`evidence/tuning/20261216T145929Z-tuning-2024-11.json`) | 51.7 s, 33.8 s | 60.4 s, 49.4 s | slower, rejected | the write's slowest task fell from 12.6x and 12.1x the median to 1.3x, but the round-robin shuffle of every legacy row cost more |

On August 2025 (micro-batch month, 3,936 raw files):

| Query / stage | Before | After | Change | Why |
|---|---|---|---|---|
| 16 MB splits with the default 4 MB open cost | 65.4 s at 128 MB | 112.7 s (warm) | +72% | each task held about 4 tiny files: 3,936 files in 984 tasks |
| Open cost 4 MB to 1 MB | 112.7 s | 75.9 s | -33% | 246 tasks |
| Open cost 1 MB to 256 KB | 75.9 s | 64.1 s | -16% | 70 tasks |

Against the original 128 MB splits (65.4 s warm), the 16 MB / 256 KB pair is
about level on a micro-batch month (-2%). The open cost removes the penalty
that small splits put on small files; the gain of 16 MB splits is on the
platform months (December above).

### Stage-level evidence of uneven work

From the event logs (`jobs/summarize_event_log.py`):

* **First version** (`evidence/spark_ui/untuned_rebuild_hash_distribution.json`):
  * **Writes on one task.** Under hash distribution, the October and
    November 2024 writes each ran as one task: 24.7 s and 30.3 s, reading
    234.3 MiB and 243.0 MiB of shuffle, while the other three CPUs idled.
  * **Read stragglers.** A legacy read stage's slowest task took 62.3 s
    against a median of 9.1 s (6.8x). The legacy exporter wrote row groups
    of 1,048,576 rows, which no task can split.
* **15 December code** (`evidence/spark_ui/final_rebuild.json`): the one-task
  writes are gone (the three longest write stages ran 155, 20 and 41
  tasks), but stragglers remain. Their slowest tasks took 11.2x, 3.2x and
  9.1x the median (24.1 s against 2.2 s in the worst), in the quarters with
  legacy files. That is the legacy row-group effect ADR-004 chose to leave
  alone; its revisit trigger (a ratio above 3) was met, and ADR-004 records
  the measurement that followed (the spread made a legacy month slower).
* **A hidden listing job.** The same log has a stage of 8,555 tasks that
  read no data and took 62.0 s (stage 156), just before July-September
  2025. Above 32 paths, Spark lists a read's files with a distributed job,
  one task per file. Raising that threshold lists them in the driver:
  66.4-86.2 s against 2.4-3.1 s in alternating trials
  (`evidence/tuning/20261216T145620Z-listing.json`). July-September 2025
  fell from 216.9 s to 130.2 s.
* **Final code** (`evidence/spark_ui/retuned_rebuild.json`): no listing
  job is left. The same three write stages (155, 20 and 41 tasks) had
  slowest tasks of 10.7x, 2.1x and 9.6x the median (19.9 s against 1.9 s
  in the worst).

### File layout experiments

The history's last three months of events (2026-07-01 to 2026-09-30, 16.35
million rows), written six ways. Each query is the median of 3 runs; files
and bytes read come from Iceberg's own scan metrics
(`evidence/layout/20261215T082513Z-layout.json`).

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

| Query / stage | Before | After | Change | After the next compaction |
|---|---|---|---|---|
| 90 days, one category | 3.41 s, 53 files, 265 MB read | **1.24 s, 25 files, 82 MB read** | -64% time, -69% bytes | 1.21 s, 3 files, 71 MB |
| 2 hours, all categories | 0.60 s, 6 files, 50 MB | 0.92 s, 35 files, 90 MB | +53% time, +79% bytes | 0.52 s, 5 files, 77 MB |

## Caveats

- **The full-rebuild target holds on a warmed-up laptop, not
  always.** The final code took 17.7 and 19.5 minutes in those conditions,
  23.3 minutes as the first run after a restart and 31.1 minutes during an
  antivirus scan. The code before the second review took 19.3 (rebuild 5)
  and 20.6 (15 December) minutes, and
  earlier versions 22-26. About three quarters of a rebuild goes on reading,
  checking, de-duplicating and writing the 107.9 million events (75.8% in
  the 17.7-minute run). The July-September 2025 quarter, with its 8,555
  micro-batch files and the last legacy month, still costs the most: 130.2 s
  against 70.9-120.9 s for the others in that run. What would give the
  target a wider margin:
  1. A machine with more cores. The work is spread over every core; the
     tasks are no longer the bottleneck (expected, not measured here).
  2. Writing snappy instead of zstd: 23% faster writes, but 39% more bytes
     for every later query.
  3. Not rebuilding in full at all: a month takes about two minutes, and
     nothing in the brief's day-to-day work needs a full rebuild.

  Spreading the legacy row groups (ADR-004, Alternative C) was measured and
  made a legacy month slower, so it is no longer on this list.
- **Variation between runs.** Identical tuning steps differed by up to
  ±20% (see Method), and the final code's four full rebuilds ranged from
  17.7 to 31.1 minutes depending on what else the laptop was doing. Treat a
  single total as a rough figure; the stage-level comparisons are firmer.
- **The adaptive-execution result depends on scope.** On one month it was
  faster off; on a whole rebuild it was slower off. The whole-rebuild result
  decides, because that is what the target measures.
- **The 72-minute figure for the first version is a projection** from its
  first two months, not a measurement.
- **Warm against cold.** In-session tuning steps after the first are warm.
  Spark starts cold in every full rebuild and month run, but the operating
  system's file cache may still hold the raw files (see Results).
- **Triple the volume** is covered in ADR-001.
