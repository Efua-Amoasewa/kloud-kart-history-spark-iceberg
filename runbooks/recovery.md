# Runbook: recovering the curated history

For whoever gets the call when a batch job fails. Every command runs from the
repository folder on the lab machine. Commands that start with `spark-sql` run
inside the container:

```bash
docker compose exec spark spark-sql --conf spark.sql.session.timeZone=UTC
```

## 0. Facts to know before you start

* **Within one table, a period is replaced in one commit.** A *period* is
  a single month in a `--month` run and three months in an `--all` rebuild.
  A job killed mid-write leaves that table on its previous snapshot, so
  Adwoa never sees half a period in one table. What it does leave behind is
  *orphan files*: data files written but never committed. They are
  invisible to queries and only cost disk space (section 4).
* **Across tables there are gaps.** The events, the order lines, Finance's
  corrections and the marts are separate commits, made one after another:
  * between the events commit and the order-lines commit, the two tables
    come from different builds of that period;
  * between the order-lines commit and the corrections MERGE, a rebuilt
    month shows the *recorded* discounts (for March 2026, FS2603A's revenue
    is GH₵347,582.51 too high) until the MERGE commits;
  * the marts are rebuilt last, so until then they describe the previous
    build.

  A run that stops in one of these gaps leaves that state behind (section 2
  shows each one and what to do).
* **Every run writes a log.** `evidence/run_logs/<run_id>.json` has the run's
  status, each stage's timing and counts, and the error if a stage failed.
  `<run_id>.log` has the full text.
* **Rerunning is safe.** `run_pipeline.py --month` replaces exactly one month,
  `--all` replaces everything (three months per commit), and the corrections
  step skips lines that already carry Finance's discount.
* **A period that fails its own checks puts itself back.** If a period's
  rows don't balance, or more than 1% of them fail the value checks, the
  events or order-lines job rolls that table back to its previous snapshot
  and stops with the reason. On a brand-new, empty table there is no
  previous snapshot, so the period's rows are deleted instead.
* **Never touch `/home/jovyan/data`.** The raw exports are evidence.

## 1. Did the last run finish?

The fastest first answer is the trust report. It reads the run logs and the
audit tables, changes no table (it writes only `reports/trust_report.md` and
`reports/trust_report.json`), and is safe to run at any time:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/trust_report.py
```

`reports/trust_report.md` says GREEN, AMBER or RED and why; RED also makes
the command exit with code 2. For the detail:

1. Find the newest run log:

   ```bash
   ls -t evidence/run_logs/*.json | head -3
   ```

2. Read its status: `"status": "succeeded"`, `"failed"` or `"running"`.

   ```bash
   python -c "import json,sys; r=json.load(open(sys.argv[1])); print(r['status']); [print(s['stage'], s['status']) for s in r['stages'][-5:]]" evidence/run_logs/<run_id>.json
   ```

3. **"running" but nothing is running** means the job was killed (power cut,
   container restart, `kill`). Check for a live job:

   ```bash
   docker compose exec spark pgrep -af run_pipeline.py || echo "no job running"
   ```

   If nothing is running, treat the run as failed. Its last listed stage is
   the one it died in.

4. Confirm from the tables themselves. Each successful period (a month, or
   three months in a full rebuild) leaves one overwrite snapshot per table,
   and a period that failed its own checks leaves a snapshot followed by a
   rollback to the one before it:

   ```sql
   SELECT committed_at, snapshot_id, operation,
          summary['added-records'] AS added, summary['deleted-records'] AS deleted
   FROM lake.curated.events.snapshots ORDER BY committed_at DESC LIMIT 5;
   ```

   A period whose stage was killed has **no** snapshot from that run. The
   table still shows the previous version of those months.

## 2. Recover from a failed run

| The log's last stage was... | State of the tables | What to do |
|---|---|---|
| `check_raw_contracts` failed | Nothing written | A raw file's columns changed, or a file has rows with no timestamp (they would belong to no month). Read the message: it names each file and the problem. **Do not** edit the file. Go to section 5. |
| `events_<period>` or `order_lines_<period>` (a month, e.g. `events_2026-02`, or a full rebuild's quarter, e.g. `events_2026-01..2026-03`) | Periods before it rebuilt; that period and later still hold the previous build. If the stage failed a balance or quarantine check, the job has already rolled that table back to its previous snapshot (on a brand-new, empty table it deleted the period's rows instead) | Rerun the months of that period and after (section 3), or rerun `--all`. |
| `reconcile_totals` | All months written, but rows do not add up | Stop. Do not hand numbers to Nana. The message names the gap. Usually an event arrived later than `LATE_ARRIVAL_DAYS` in `jobs/settings.py`: raise it and rerun `--all`. |
| `apply_finance_corrections` | Months rebuilt, corrections not yet re-applied | Rerun the same command; corrections run again and skip what is done. |
| `hourly_activity` / `promo_performance` | Curated tables fine, marts stale | Rerun the same command. |

After any recovery, check that the reconciliation balanced for the months you
touched:

```sql
SELECT period, stage, row_count FROM lake.audit.row_reconciliation
WHERE run_id = (SELECT MAX(run_id) FROM lake.audit.row_reconciliation)
ORDER BY period, stage;
```

For every period: `raw_in_period` = `written` + `quarantined` +
`duplicates_removed` (events) or + `superseded_by_reexport` (order lines).
The job itself stops if they differ.

## 3. Re-run one month safely

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_pipeline.py --month 2026-02
```

* It reads only the exports that can hold that month: the month's own event
  folders plus the late-arrival folders after it (the next 10 days' platform
  folders, `LATE_ARRIVAL_DAYS`, or the next month's folder for legacy
  months), and every order export dated after the month starts, since a
  later export can re-export the month. Filters on the event and order
  times let the Parquet reader skip row groups outside the month.
* It replaces that month in `curated.events`, `curated.order_lines` and
  `marts.hourly_activity`, one commit per table. No other month is written.
* It re-applies Finance's corrections, so corrected lines in that month keep
  their corrected discount, and it rescores every promotion.
* Check the new run log says `succeeded`, then compare the month's totals
  with the previous snapshot if you need to show nothing else moved
  (section 6 shows how to query an older snapshot).

## 4. Clean up what a failed run left behind

A killed write leaves data files that no snapshot refers to. **Only when no
job is running** (section 1, step 3), list them first:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --orphans-older-than-hours 1 --dry-run-orphans
```

The run log lists how many orphan files each table has, with examples. Then
delete them:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --orphans-older-than-hours 1
```

The one-hour margin protects files a running job has written but not yet
committed. That is why this must never run while a pipeline job is running.

## 5. A raw export changed its columns

The pipeline stops before writing anything and names every file and column
that differs. Nothing in the curated tables changed. Then:

1. Look at the new file's columns:
   `python -c "import pyarrow.parquet as pq,sys; print(pq.read_schema(sys.argv[1]))" <file>`
2. Decide what the change *means* before changing any code. A renamed column
   with the same meaning can be mapped. A changed unit or type (cedis to
   pesewas, number to text) needs a conversion. A column that disappeared
   means the export is incomplete: ask the platform team.
3. Change `jobs/schemas.py` (and the transform, if values need converting) on
   purpose, record why in a decision note, and rerun the affected months.

## 6. Roll a table back to a known-good version

1. Find the version to return to (the snapshot before the bad run):

   ```sql
   SELECT h.made_current_at, h.snapshot_id, s.operation, s.summary['added-records'] AS added
   FROM lake.curated.order_lines.history h
   JOIN lake.curated.order_lines.snapshots s ON h.snapshot_id = s.snapshot_id
   ORDER BY h.made_current_at DESC LIMIT 10;
   ```

2. Check its numbers before switching anything. Time travel reads it without
   changing it:

   ```sql
   SELECT SUM(net_revenue_ghs) FROM lake.curated.order_lines VERSION AS OF <snapshot_id>;
   SELECT SUM(net_revenue_ghs) FROM lake.curated.order_lines VERSION AS OF 'before_finance_corrections';
   ```

3. Roll back. This is itself recorded in the table's history, so it can be
   undone the same way:

   ```sql
   CALL lake.system.rollback_to_snapshot('curated.order_lines', <snapshot_id>);
   ```

4. Rebuild the marts from the rolled-back tables so Nana's promotion table
   matches. Rerun the affected month (section 3) or the last command.

Snapshots are kept for 7 days by `maintain_tables.py` (the last 5 are always
kept, and so are the tagged Finance before/after snapshots). Older versions
cannot be rolled back to.
