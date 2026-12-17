# Two Years of Kloud Kart History

Distributed batch processing with Spark and Iceberg (Module 5A).

Nana Adjei needs to know what two years of promotions actually did, and whether
Kloud Kart needs a cluster to find out. This repository rebuilds a curated,
queryable history of every shopper event and order line from the raw exports,
applies Finance's corrections with a before/after audit trail, scores every
promotion against comparable ordinary days, and measures what it takes to do
that on ordinary hardware.

**Start here:** [`docs/lab_walkthrough.md`](docs/lab_walkthrough.md) walks
through the solution step by step and names the file behind each step.

## Deliverables

| Brief asks for | Where it is |
|---|---|
| Data diagnosis | [`data_findings.md`](data_findings.md), evidence in [`evidence/diagnosis/`](evidence/diagnosis/) |
| Working pipeline (rebuild, single month, promotion table, maintenance) | [`jobs/`](jobs/), commands below |
| Decision notes | [`decisions/`](decisions/) |
| Measurement report | [`runtime_report.md`](runtime_report.md), evidence in [`evidence/`](evidence/) |
| Memo to Nana | [`client_memo.md`](client_memo.md) |
| Improvement beyond the brief | [`improvement.md`](improvement.md) |
| Runbook | [`runbooks/recovery.md`](runbooks/recovery.md) |
| Post-mortems (written after each incident drill) | [`postmortems/`](postmortems/) |

## Quick start

Requirements: Docker Desktop (or Docker Engine with Compose v2), about 8 GB of
free memory and 12 GB of free disk (about 20 GB more for the optional
twice-volume test). Everything runs in the containers defined by the
bundle's `docker-compose.yml`, with the bundle's pinned limits (Spark:
4 CPUs and 6 GB; the Pandas "laptop": 2 CPUs and 2 GB). No package is
installed on top of the pinned image: the exact versions it ships are in
[`environment.lock.txt`](environment.lock.txt) (Python 3.13.14, Spark 4.1.2,
Iceberg 1.11.0). Tested with Docker 29.9.3 and Compose 5.7.0 on Windows 11.
Commands are written for bash; in PowerShell they are the same except `cp`
is `Copy-Item`, and in Git Bash prefix `docker compose exec` with
`MSYS_NO_PATHCONV=1` so container paths are not rewritten.

1. **Configure.** Copy the example and set your cohort and a Jupyter token
   (a long random string of your own). `.env` is git-ignored and is the only
   place a secret is written.

   ```bash
   cp .env.example .env
   ```

2. **Start the environment** (first start downloads the image and the Iceberg jar):

   ```bash
   docker compose up -d
   docker compose ps          # iceberg-jar "exited (0)", spark "running"
   ```

3. **Generate the data** into the data volume (dev copy first, then the full history):

   ```bash
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
   ```

4. **Build the curated history:**

   ```bash
   docker compose exec spark spark-submit /home/jovyan/work/jobs/run_pipeline.py --all
   ```

5. **Query it** (Adwoa's view):

   ```bash
   docker compose exec spark spark-sql --conf spark.sql.session.timeZone=UTC \
     -e "SELECT * FROM lake.marts.promo_performance ORDER BY starts_at"
   ```

## Commands

| What | Command (inside `docker compose exec spark ...`) |
|---|---|
| Full rebuild | `spark-submit /home/jovyan/work/jobs/run_pipeline.py --all` |
| Reprocess one month only | `spark-submit /home/jovyan/work/jobs/run_pipeline.py --month 2026-02` |
| Same, on the dev copy | add `--dataset dev` |
| Table maintenance | `spark-submit /home/jovyan/work/jobs/maintain_tables.py` |
| Mid-lab table changes | `spark-submit /home/jovyan/work/jobs/evolve_tables.py` |
| Data diagnosis checks | `spark-submit /home/jovyan/work/jobs/diagnose.py --dataset history` |
| Effect of each data problem on the promotions | `spark-submit /home/jovyan/work/jobs/measure_effects.py` |
| File layout experiments | `spark-submit /home/jovyan/work/jobs/measure_layout.py` |
| Tuning steps on one month | `spark-submit /home/jovyan/work/jobs/measure_tuning.py --month 2025-12` |
| Time listing the micro-batch quarter's files | `spark-submit /home/jovyan/work/jobs/measure_listing.py` |
| The promotion figures the client memo quotes | `spark-submit /home/jovyan/work/jobs/promotion_summary.py` |
| Compare the Spark promotion table with the single-machine report | `spark-submit /home/jovyan/work/jobs/compare_with_streaming.py --streaming-report evidence/baseline/<stamp>_streaming_history_report.csv` |
| Prove a month run matches the full rebuild | `spark-submit /home/jovyan/work/jobs/check_month_matches_full.py --month <m> --before <events snapshot> --before-lines <order_lines snapshot>` |
| Trust report (the improvement) | `spark-submit /home/jovyan/work/jobs/trust_report.py` |
| Per-stage evidence from a finished run | `python /home/jovyan/work/jobs/summarize_event_log.py --app-name kk-<run_id> --out evidence/spark_ui/<name>.json` |

The Pandas baseline and the single-machine alternative run on the 2 GB laptop:

```bash
docker compose --profile baseline run --rm --entrypoint python pandas \
  /home/jovyan/work/baseline/measure_baseline.py --dataset history --script analyst
docker compose --profile baseline run --rm --entrypoint python pandas \
  /home/jovyan/work/baseline/measure_baseline.py --dataset history --script streaming
```

## Repository map

| Path | What it is |
|---|---|
| `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py`, `analyst_promo_report.py`, `.env.example` | The resources bundle, unchanged except `.env.example` (see its `WORK_DIR` comment) |
| `bundle/README_bundle.md` | The bundle's own README |
| `jobs/settings.py` | Every path, table name, business rule and tuning value |
| `jobs/schemas.py` | Explicit schema of every raw source |
| `jobs/contracts.py` | Stops a run when a raw file's columns differ from its schema |
| `jobs/raw_sources.py` | Lists the raw files that can hold a month (read-only) |
| `jobs/transform_events.py`, `jobs/transform_orders.py` | Raw rows to curated rows, built-in functions only |
| `jobs/reference.py` | Product catalogue and promotion calendar |
| `jobs/corrections.py` | Finance's corrections: checked, applied in one MERGE, tagged |
| `jobs/marts.py` | Hourly activity and the promotion-performance table |
| `jobs/tables.py` | The Iceberg tables (created once, never dropped) |
| `jobs/stages.py` | The pipeline's stages |
| `jobs/run_pipeline.py` | The orchestrator: `--all` or `--month` |
| `jobs/runlog.py` | Run logs: stage timings, counts, errors, environment |
| `jobs/spark_session.py` | The one Spark session builder |
| `jobs/evolve_tables.py` | The mid-lab schema and partition changes |
| `jobs/maintain_tables.py` | Compaction, snapshot expiry, orphan clean-up |
| `jobs/diagnose.py` | The checks behind `data_findings.md` |
| `jobs/measure_effects.py` | What each data problem would have done to the promotion figures |
| `jobs/measure_layout.py` | File-layout experiments, and timing Adwoa's queries on the live table |
| `jobs/measure_tuning.py` | Before/after tuning steps on one month |
| `jobs/measure_listing.py` | Times listing the 8,555 July-September 2025 micro-batch files with Spark's default listing threshold against a raised one; output `evidence/tuning/<run_id>-listing.json` |
| `jobs/promotion_summary.py` | The memo's promotion figures (flash-sale totals, Black Friday lifts, the rest of each sale day, the bulk account's share); output `evidence/analysis/promotion_summary.json` |
| `jobs/compare_with_streaming.py` | Joins the Spark promotion table with the single-machine report, promotion by promotion; output `evidence/analysis/streaming_vs_spark.csv` |
| `jobs/check_month_matches_full.py` | Proves a single-month run equals the full rebuild |
| `jobs/summarize_event_log.py` | Per-stage figures from a Spark event log |
| `jobs/trust_report.py` | The improvement: "can I trust today's numbers?" |
| `reports/trust_report.md`, `reports/trust_report.json` | Its latest output |
| `baseline/measure_baseline.py` | Runs a report script on the 2 GB laptop, records peak memory |
| `baseline/streaming_promo_report.py` | The single-machine alternative |
| `evidence/run_logs/` | One `.log` and `.json` per job run (stages, timings, counts, environment) |
| `evidence/diagnosis/`, `evidence/analysis/` | Diagnosis checks and their effects on the promotions |
| `evidence/baseline/`, `evidence/tuning/`, `evidence/layout/`, `evidence/spark_ui/` | Measurements |
| `evidence/equivalence/` | Month-run versus full-rebuild proofs |
| `evidence/drills/` | The kill rehearsal, the sort-order incident and the twice-volume out-of-memory incident |
| `evidence/generation/` | Generator logs (times and sizes of the generated data) |
| `evidence/equivalence_before_snapshots.txt` | Snapshot ids of both curated tables before the first month-versus-full-rebuild check (15 December, 07:46-07:47 UTC) |
| `evidence/evolution_before_snapshots.txt` | Snapshot ids of both curated tables just before the mid-lab changes |
| `evidence/evolution_after_metadata_change.txt` | The same tables just after them: unchanged snapshot ids, all 677 event files still on the first partition spec, and the order lines' new reason columns |
| `evidence/final_rebuild_before_snapshots.txt` | Snapshot ids of both curated tables before rebuild 5 (`20261215T105157Z`), used by its equivalence check |
| `evidence/host_load_during_rebuild_20261216T153446Z.txt`, `evidence/host_load_during_rebuild_20261217T073346Z.txt`, `evidence/host_load_during_rebuild_20261217T075859Z.txt` | The Windows host's CPU load during three of the final code's full rebuilds (the antivirus and the Spark VM, once a minute for the two on 17 December) |
| `evidence/retuned_rebuild_before_snapshots.txt` | Snapshot ids of both curated tables before the re-tuned final rebuilds of 16 December, used by their equivalence check |
| `evidence/final_session_2026-12-15.log` | Timeline of the final measurement session on 15 December (UTC): snapshot ids before and after the final rebuild, the exit code of each step, then the rebuild with adaptive execution off and its equivalence check |
| `environment.lock.txt` | Exact package versions of the pinned image |
| `data_findings.md`, `runtime_report.md`, `client_memo.md`, `improvement.md` | The written deliverables |
| `decisions/` | Architecture decision records |
| `runbooks/recovery.md` | How to recover a failed run |
| `docs/lab_walkthrough.md` | Step-by-step guide to the solution |

## Where things live

| Path in the container | Stored in | What |
|---|---|---|
| `/home/jovyan/work` | this repository | code, evidence, documents |
| `/home/jovyan/data` | Docker volume `kk-data` | generated raw exports (read-only by rule) |
| `/home/jovyan/lake/warehouse` | Docker volume `kk-lake` | Iceberg catalog `lake` (the full history) |
| `/home/jovyan/lake/warehouse_<dataset>` | Docker volume `kk-lake` | the same catalog for other datasets (dev, scale_2.0), kept apart |

## Data, privacy and metric definitions

**All data is synthetic.** Every customer id, order id, event, product,
promotion and money figure in this repository was made by the bundle's
generator, `generate_history.py`, from the cohort name (`cohort_1`). The
same cohort and scale always give the same data. No real Kloud Kart
customer appears anywhere.

**Personal data.** The exports hold no names, email addresses, phone numbers
or street addresses. A shopper appears only as a synthetic customer number
(null for anonymous shoppers), a session id, a device and a city. The
curated tables keep those columns and add nothing that identifies a person.
What is kept, and for how long:

* **Raw exports:** kept unchanged in the `kk-data` volume. They are evidence
  and are never modified.
* **Curated tables:** the full two-year history.
* **Older table versions (snapshots):** expired after 7 days by
  `jobs/maintain_tables.py` (`SNAPSHOT_RETENTION_HOURS = 7 * 24` in
  `jobs/settings.py`). The 5 most recent snapshots of each table and
  Finance's two tagged versions are always kept.
* **`evidence/` and `reports/`:** counts and totals. A customer number
  appears only where a finding needs it: customer 100001, the bulk buyer
  (`data_findings.md` F-07).

**The promotion table** (`lake.marts.promo_performance`, built by
`jobs/marts.py`):

* **Grain:** one row per promotion in the promotion calendar (74 rows).
* **Window:** the promotion's own start and end, in whole hours (start
  included, end excluded). Times are UTC, which is Ghana time (UTC+0, no
  summer time). Orders use the corrected order time (`data_findings.md` F-01).
* **Category:** every measure counts only the promotion's own category; the
  2 store-wide promotions (category `ALL`) count every category.
* **Refresh:** rebuilt in full at the end of every `jobs/run_pipeline.py` run
  (`--all` or `--month`), after Finance's corrections. Nothing schedules it
  in this lab, so it is as fresh as the last successful run; the trust
  report shows when that was.

| Column | Definition | Unit |
|---|---|---|
| `views`, `cart_adds`, `purchases` | Events of that type in the window | count |
| `orders` | Distinct orders with at least one delivered or pending line in the window | count |
| `net_revenue_ghs` | Sum over those lines of quantity x unit price, minus the discount after Finance's corrections. Cancelled and returned lines are left out | GH₵ |
| `discount_ghs` | Discount on those lines, after Finance's corrections | GH₵ |
| `baseline_windows` | Usable comparison windows: the same weekday and clock window 1 to 4 weeks before and after (at most 8), skipping any that overlap a promotion, contain a day with no data or one of the two cut-over days (12-13 July 2025, `CUTOVER_DAYS` in `jobs/settings.py`), or fall outside the history | count |
| `baseline_views`, `baseline_cart_adds`, `baseline_purchases`, `baseline_orders`, `baseline_net_revenue_ghs` | The median of the same measure over the usable comparison windows | as the measure |
| `lift_orders_pct` | (`orders` / `baseline_orders` - 1) x 100. Empty when there is no baseline or it is 0 | per cent |
| `lift_net_revenue_pct` | (`net_revenue_ghs` / `baseline_net_revenue_ghs` - 1) x 100, empty in the same cases | per cent |
| `extra_net_revenue_ghs` | `net_revenue_ghs` - `baseline_net_revenue_ghs` | GH₵ |
| `pending_share` | Pending lines / all delivered and pending lines in the window. The trust report flags 0.25 and above (a heuristic) | fraction, 0 to 1 |
