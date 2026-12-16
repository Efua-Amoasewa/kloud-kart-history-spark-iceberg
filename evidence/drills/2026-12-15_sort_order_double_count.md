# Incident: sort order doubled the in-write row counts (2026-12-15)

Not one of the instructor's drills: found while applying the mid-lab
change. It is recorded the same way, because it tested the same safety nets.

## What happened (UTC)

| Time | Event | Source |
|---|---|---|
| 08:04:22 | `evolve_tables.py` added the correction columns, the `category` partition field, and a time sort order (`WRITE ORDERED BY event_ts`) | `evidence/run_logs/20261215T080422Z-evolve.json` |
| 08:05 | `--month 2026-07`: the write committed snapshot 9152955213969725585 (5,404,456 rows) | events `.history` |
| 08:06:46 | The balance check failed: the observed raw count was 10,808,912, exactly twice the 5,404,456 written. The month was rolled back 0.2 s later to 4505186959725812894 | run log `20261215T080505Z-month-2026-07` |
| 08:08:41 | `--month 2026-08`: written (8764628090504404377). The balance check failed the same way, and the rollback itself failed: "not an ancestor of the current state" | run log `20261215T080652Z-month-2026-08` |
| 08:10:26 | `--month 2026-09`: written, failed, rolled back 0.36 s later to 8764628090504404377 | run log `20261215T080849Z-month-2026-09` |

## Why

* **Doubled count.** With a sort order on the table, Spark runs the write's
  input plan twice. The `Observation` that counts raw and quarantined rows
  *during* the write counted both passes. The rows written were right (each
  month's row count equals the full rebuild's); only the counter was wrong.
* **Failed rollback.** `current_snapshot_id()` took "the newest commit" as
  the current version. After July's rollback, the newest commit (July's) was
  no longer current, so August's rollback pointed at a snapshot outside the
  table's lineage.

## Effect on Nana's numbers

None. Every committed version held correct rows: the counter, not the data,
was wrong. July and September were visible for 0.2 s and 0.36 s before the
rollback, and August kept its correct new version. The months' row counts
afterwards: 5,404,456 / 5,517,841 / 5,429,284, the same as the full rebuild.

## What worked

The balance check refused to trust a month whose numbers did not add up,
and the automatic rollback put two of the three months back on their
previous version.

## Follow-up actions taken

| Action | Where |
|---|---|
| Time sort order removed; tables kept unordered (ADR-004 had already measured range/sort writes as slower) | `jobs/evolve_tables.py` (`keep_writes_unordered`) |
| Rollback target is now the head of the `main` branch (`.refs`), not the newest commit | `jobs/stages.py` `current_snapshot_id` |
| July to September 2026 reprocessed after the fix, and the equivalence check rerun | see the following commits |
