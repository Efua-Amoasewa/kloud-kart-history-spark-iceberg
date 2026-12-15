# Incident: twice-volume rebuild killed for memory in the duplicate quarter (2026-12-15)

Found by the twice-volume test (`--dataset scale_2.0`), not by a drill.

## What happened (UTC)

| Time | Event | Source |
|---|---|---|
| 09:49:44 | `run_pipeline.py --all --dataset scale_2.0` started (separate warehouse `warehouse_scale_2.0`) | run log `20261215T094944Z-all` |
| 09:49-10:12 | Five quarters of 2024-10 to 2025-12 written and reconciled: 124,115,869 events and 5,871,638 order lines written | same run log |
| 10:14:06 | Stage `events_2026-01..2026-03` failed after 76.8 s: `ConnectionRefusedError` from the Spark gateway. Docker reports the container's JVM `OOMKilled=true` | run log, `docker inspect` |

## Why

January-March 2026 is the quarter with the platform's re-sent events. At
twice the volume it holds about twice the history's 429,495 repeated ids.
The month build collected the repeated-id list into the Python driver and
sent it back to Spark as a new table. At today's volume that fitted. At
twice the volume, the driver's Python memory plus the JVM's 4 GB heap
exceeded the container's 6 GB, and the kernel killed the JVM.

## Effect on Nana's numbers

None. Each quarter is one atomic commit: the killed quarter left no new
version, and the run log says `failed` at that stage. The history's own
tables (the normal warehouse) were not involved.

## What it showed

The design held a list whose size grows with the data in the driver: a
scaling limit that only appears above today's volume.

## Follow-up actions taken

| Action | Where |
|---|---|
| The repeated ids stay a Spark table (persisted, counted with an aggregate, joined without a broadcast hint), so nothing proportional to the data passes through the driver | `jobs/stages.py` `build_period_events`, `jobs/transform_events.py` `drop_exact_resends` |
| Twice-volume rebuild rerun with the fix | next commits |
