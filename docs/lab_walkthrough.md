# Lab 05A walkthrough: what was built, in order, and where it lives

A guide to the solution, step by step. Each step says what problem it
solves, which files hold it, how to run it, and what a reviewer is likely to
ask, with the answer. The numbers are the cohort_1 full history unless a
step says otherwise; every one comes from a file under `evidence/` or
`reports/`.

**The pipeline in one line:**

```
raw exports  ->  contract check  ->  clean + de-duplicate + correct  ->  curated Iceberg tables
(read-only)      (stop if a column     (built-in Spark functions,          lake.curated.events
                  changed)              explicit schemas)                   lake.curated.order_lines
                                                                                  |
                                       Finance corrections (tagged MERGE)  <------+
                                                                                  |
                                       hourly activity  ->  promotion performance (Nana's table)
```

---

## Step 1: Environment, exactly as given

**Problem:** Measurements only count inside the provided containers, with
their pinned limits.

**Files:**
* `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py`,
  `analyst_promo_report.py`, `.env.example`: the bundle, committed
  byte-identical in the first commit. Only `.env.example` changed after
  that: its `WORK_DIR` (third commit; the file's comment says why).
* `bundle/README_bundle.md`: the bundle's own README.
* `.env`: not committed; holds `COHORT=cohort_1` and the Jupyter token.

**Run:** `docker compose up -d`, then the two generator commands in
`README.md`.

**Likely questions:**
* *Why is `WORK_DIR=.`?* So the container's `/home/jovyan/work` is this
  repository: jobs, evidence and documents are all inside it without copying.
  The data and the warehouse still live in Docker volumes (bind mounts are
  slow for thousands of files on Windows).
* *Where is the token?* Only in `.env`, which `.gitignore` excludes. It was
  never typed into any committed file.

## Step 2: Every setting in one place

**Problem:** A trainer comment on an earlier lab: settings were scattered
across files.

**File:** `jobs/settings.py`. Paths, table names, business rules (event-type
mapping, revenue statuses, the gateway clock window), plausible value
ranges, and the Spark tuning values, each with a comment saying why.

**Likely question:** *How would Adwoa change the baseline from 4 weeks to
6?* Change `BASELINE_WEEKS_EACH_SIDE` and rerun. Nothing else defines it.

## Step 3: Explicit schemas and a contract check

**Problem:** The brief forbids schema inference, and the incident drill
changes a column without warning.

**Files:**
* `jobs/schemas.py`: one schema per source system. The legacy and
  platform storefronts wrote different columns.
* `jobs/contracts.py`: before anything is read, it opens every raw file's
  footer and compares its columns and types with the schema. Any
  difference stops the run, listing each file and column.

**Likely questions:**
* *Why not just read with the schema?* Spark would read a renamed column as
  nulls and carry on. The footer check catches it before anything is
  written.
* *What if a column keeps its name but changes meaning?* The value checks
  quarantine the bad rows, and if more than 1% of a month fails
  (`QUARANTINE_ALARM_SHARE`), the run stops (`stages.check_quarantine_share`).

## Step 4: Diagnose the data before trusting it

**Problem:** The exports contain undocumented problems, and the diagnosis
is graded.

**Files:**
* `jobs/diagnose.py`: 18 read-only checks, each saved as a CSV in
  `evidence/diagnosis/<dataset>/`.
* `data_findings.md`: the write-up, ranked by danger to Nana's decision.

**Run:** `spark-submit /home/jovyan/work/jobs/diagnose.py --dataset history`

**Likely question:** *How did you find the one-hour clock error?* Every
purchase click is followed seconds later by the order's timestamp. For app
orders from March 2025 to April 2026 the gap is about 3,624 s instead of
about 24 s (`evidence/diagnosis/history/gateway_clock_offset.csv`).

## Step 5: Clean, de-duplicate and write the curated tables

**Problem:** One trusted, queryable history, with every raw row accounted for.

**Files:**
* `jobs/raw_sources.py`: which raw files can hold a month. Folders are
  named by arrival, so a month also reads its late arrivals.
* `jobs/transform_events.py`, `jobs/transform_orders.py`: raw to curated,
  built-in functions only (no UDFs).
* `jobs/tables.py`: the Iceberg tables, created once and never dropped.
* `jobs/stages.py`: one function per stage.
* `jobs/run_pipeline.py`: **the orchestrator**. `--all` rebuilds
  everything; `--month 2026-02` reprocesses one month.
* `jobs/runlog.py`: every run writes `evidence/run_logs/<run_id>.json`
  and `.log`.

**Run:** `spark-submit /home/jovyan/work/jobs/run_pipeline.py --all`

**Likely questions:**
* *How do you know no rows were lost?* Each month records
  `raw = written + quarantined + duplicates (+ superseded)`. A full rebuild
  also counts every raw file's rows from its footer and checks the total:
  107,923,388 events and 5,310,290 order lines, all accounted for. Any gap
  stops the run.
* *Why is the orchestrator one file with named stages?* Each stage is
  timed, logged and re-raised with its name, so a failure always says where
  it happened.
* *What happens if a month's checks fail after it was written?* That
  table is rolled back to its previous snapshot automatically
  (`stages.rollback`; on a brand-new, empty table the month's rows are
  deleted instead), and the run stops.

## Step 6: Finance's corrections, with before and after

**Problem:** Apply Finance's list safely, including the awkward rows, and
show an auditor both versions.

**Files:** `jobs/corrections.py`, ADR-003.

**Likely questions:**
* *What were the awkward rows?* 2 exact repeats (applied once) and 5 order
  ids that don't exist (logged, not applied). All 1,891 rows get an outcome
  in `lake.audit.corrections_log`; each run appends its own outcomes under
  its run id, so earlier runs' records are kept.
* *How do you show before/after?* The MERGE is one commit, tagged
  `before_finance_corrections` and `after_finance_corrections`:
  `SELECT ... FROM lake.curated.order_lines VERSION AS OF 'before_finance_corrections'`.

## Step 7: Nana's promotion table

**Problem:** For every promotion: views, cart adds, purchases, orders and
net revenue in its window, against the same window on ordinary days.

**Files:** `jobs/marts.py` (`hourly_activity`, `promo_performance`).

**Likely question:** *What is an "ordinary day"?* The same weekday and the
same clock hours, 1-4 weeks before and after. A day is skipped if any
promotion overlaps that window, if it has no data (the cut-over weekend),
or if it is outside the history. The baseline is the median, so one odd
day cannot move it.

## Step 8: Does Kloud Kart need a cluster?

**Problem:** Prove the answer with measurements.

**Files:**
* `baseline/measure_baseline.py`: runs a script on the 2 GB laptop and
  reads peak memory from the kernel.
* `baseline/streaming_promo_report.py`: the single-machine alternative.
* `decisions/ADR-001-processing-engine-and-run-shape.md`.

**Likely questions:**
* *How do you know your numbers are right?* Two separate implementations
  (the Spark pipeline and the single-machine report) agree on all 74
  promotions, to the order and to the cedi
  (`evidence/analysis/streaming_vs_spark.csv`).
* *What about triple the volume?* Twice the volume was rebuilt in 34.5
  minutes, every row reconciled. That test also found a memory flaw (a list
  held in the driver), which was fixed (`evidence/drills/`).
* *So why use Spark at all?* The report alone fits one
laptop when written carefully: 112.5 s on the 2 GB laptop with the final
code, and 141.7 s, 107.6 s and 203.0 s with earlier versions of the script.
Spark is used for what the report script doesn't do: a curated, corrected,
reconciled history that many people query with SQL, maintained in place.
And it runs on one machine. Neither answer needs a cluster.

## Step 9: Make it fast enough, and prove why

**Files:** `jobs/measure_tuning.py`, `jobs/summarize_event_log.py`,
`runtime_report.md`, ADR-004.

**Likely question:** *Did you meet the targets?*
* Single month: yes, 118-151 s against 180 s with the final code.
* Full rebuild: yes on a warmed-up, quiet laptop: 17.7 and 19.5 minutes.
  Not straight after a restart (23.3 minutes, the raw files read from
  disk) or during an antivirus scan (31.1 minutes); all four runs are in
  the report. The code before the second review took 19.3 and 20.6.
* *What made it faster?* Spark's own event log showed a 62-second job of
  8,555 tasks that read no data: Spark listing the micro-batch quarter's
  files one task per file. Listing them in the driver takes 2-3 seconds
  (`evidence/tuning/20261216T145620Z-listing.json`). The order-line stage
  also stopped re-reading each period just to write an empty quarantine.

## Step 10: The mid-lab requirement changes

**Files:** `jobs/evolve_tables.py` (run automatically by `run_pipeline.py`),
ADR-005, `evidence/drills/2026-12-15_sort_order_double_count.md`.

**Likely question:** *Did you rebuild history to apply them?* No. Both are
metadata changes: the current snapshot ids were the same before and after,
and all 677 files were untouched. Only the history's last three months
(July to September 2026) were reprocessed to pick up the new layout.

## Step 11: Layout and maintenance

**Files:** `jobs/measure_layout.py`, `jobs/maintain_tables.py`, ADR-002.

**Run:** `spark-submit /home/jovyan/work/jobs/maintain_tables.py`

**Likely question:** *What did maintenance actually do?* After the final
rebuild, events went from 3,421 files to 120 sorted ones in 364.5 s (and
again in 387.3 s after the final code's rebuilds, now covering all nine
tables), and 176 leftover metadata files were removed. In the first run, 4,957
unreferenced old files were deleted and the bytes kept for time travel fell
from 10.8 GB to 5.66 GB. Finance's tagged snapshots were kept.

## Step 12: Ready for the incident drills

**Files:** `runbooks/recovery.md`, `postmortems/README.md`,
`evidence/drills/2026-12-14_kill_rehearsal.md`.

**Likely question:** *If I kill your job mid-write, what does Adwoa see?*
The previous version of that period in the table being written. Within one
table, a period (one month in a `--month` run, three months in a full
rebuild) is replaced in one atomic commit; the rehearsal showed the table
still on its last good snapshot and no half-written month. The tables are
separate commits, though: events, then order lines, then Finance's
corrections, then the marts. A kill between them leaves, for example, order
lines without the corrections until the run is repeated
(`runbooks/recovery.md`, section 0).

## Step 13: The improvement beyond the brief

**Files:** `jobs/trust_report.py`, `reports/trust_report.md`, `improvement.md`.

**Likely question:** *Why is this worth it to Nana?* Before a number goes
to her, one command says whether the last run finished, whether every month
reconciles, what was quarantined, what happened to Finance's corrections,
and which promotions still have unfinished orders. It exits with an error
on RED, so Module 5B can refuse to start on a broken build.

---

## Where every deliverable is

| Brief asks for | File |
|---|---|
| Data diagnosis | `data_findings.md` |
| Working pipeline | `jobs/run_pipeline.py` (+ `jobs/maintain_tables.py`) |
| Decision notes | `decisions/ADR-001` to `ADR-005` |
| Measurement report | `runtime_report.md` |
| Memo to Nana | `client_memo.md` |
| Improvement | `improvement.md`, `jobs/trust_report.py` |
| Runbook | `runbooks/recovery.md` |
| Post-mortems | `postmortems/` (written after each drill) |
