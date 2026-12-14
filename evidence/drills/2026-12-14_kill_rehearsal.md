# Rehearsal: job killed mid-write (2026-12-14)

Before the instructor's unannounced drill, the runbook was tried on a real kill.

* Run: `run_pipeline.py --all --dataset history` (run id `20261214T143927Z-all`,
  untuned settings: Iceberg's default hash write distribution).
* Killed: 2026-12-14T14:46:44Z, 20 seconds after the `events_2024-12` write
  stage became active. The Spark driver JVM got `kill -9` inside the container.

What the evidence showed (runbook sections 1 and 4):

| Check | Result |
|---|---|
| Run log status | `failed`, last stage `events_2024-12` (120.6 s in) |
| Pipeline processes left | none |
| Latest `curated.events` snapshot | 14:44:26, the November 2024 overwrite (+3,439,383 / -69,379 rows) |
| December 2024 rows visible | 99,500: the previous version, untouched |
| Data files written after the last commit | none under `curated/events/data` (the single writer task had not flushed a file yet) |

Conclusion: no half-written month was visible; the month kept its previous
version. Recovery is rerunning the build (runbook section 2). This rehearsal
had no orphan files to clean; the real drill may.
