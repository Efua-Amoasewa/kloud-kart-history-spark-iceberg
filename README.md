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
free memory and 12 GB of free disk. Everything runs in the containers defined
by the bundle's `docker-compose.yml`, with the bundle's pinned limits (Spark:
4 CPUs and 6 GB; the Pandas "laptop": 2 CPUs and 2 GB). Commands below are
written for bash; in PowerShell they are the same except `cp` is `Copy-Item`.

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
| File layout experiments | `spark-submit /home/jovyan/work/jobs/measure_layout.py` |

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
| `jobs/measure_layout.py` | File-layout experiments |
| `baseline/measure_baseline.py` | Runs a report script on the 2 GB laptop, records peak memory |
| `baseline/streaming_promo_report.py` | The single-machine alternative |
| `evidence/` | Run logs, measurements, diagnosis output |
| `decisions/` | Architecture decision records |
| `runbooks/recovery.md` | How to recover a failed run |
| `docs/lab_walkthrough.md` | Step-by-step guide to the solution |

## Where things live

| Path in the container | Stored in | What |
|---|---|---|
| `/home/jovyan/work` | this repository | code, evidence, documents |
| `/home/jovyan/data` | Docker volume `kk-data` | generated raw exports (read-only by rule) |
| `/home/jovyan/lake/warehouse` | Docker volume `kk-lake` | Iceberg catalog `lake` |
