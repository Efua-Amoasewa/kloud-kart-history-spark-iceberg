# ADR-001: Run Kloud Kart's history on one machine, with no cluster, in month-sized commits

- **Status:** Accepted
- **Date:** 2026-12-15 (figures updated 2026-12-17, after the second review's re-measurement)
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Adwoa's promotion script is killed for running out of memory on her 2 GB
laptop. Someone has suggested renting a cluster; someone else a bigger
laptop. Nana wants to know which, if either, is true, at today's volume
(about 4,000 orders a day) and at triple it, with no cloud budget. The
measurements come from the provided containers with their pinned limits
(`runtime_report.md`, `evidence/baseline/`, `evidence/run_logs/`; data
sizes from `evidence/generation/history_generation.log` and
`evidence/generation/scale_2.0_generation.log`, which count the Parquet
files; the 2 CSV files, the promotion list and Finance's corrections, are
in the file counts of the `evidence/baseline/` runs):

| What | Today's volume (the history) | Twice the volume (`--scale 2.0`, the generator's maximum) |
|---|---|---|
| Data | 2.16 GB, 9,257 files (9,255 Parquet, 2 CSV), 113.2 million rows | 4.13 GB, 9,281 files (9,279 Parquet, 2 CSV), 226.6 million rows |
| Adwoa's script, 2 GB laptop | killed at 2,048 MiB after 44.2 s; survives at most 2.5% of the history | not run (it fails at 3% of today) |
| Same question, written to work through the history in pieces, 2 GB laptop | finished with 8-day chunks: 112.5 s with the final code (141.7 s, 107.6 s and 203.0 s with earlier versions), script's own peak 1,526-1,551 MiB; also finished with 4-day chunks (136.6 s) | killed with 8-day chunks; **finished with 4-day chunks: 231.7 s (1,675 MiB own peak) and 243.9 s**, and with 2-day chunks (268.2 s); all earlier versions of the script |
| Full curated history, one machine, 4 CPUs / 6 GB | final code: 1,062 s and 1,172 s (17.7 and 19.5 min) once the machine is warmed up; 1,397 s (23.3 min) straight after a restart; 1,867 s (31.1 min) during an antivirus scan. Earlier code: 1,155 s (rebuild 5) | **2,069 s (34.5 min)** with the rebuild-5 code, every row reconciled (216,001,964 events, 10,621,155 order lines) |
| One month reprocessed | 118-151 s with the final code | 189-218 s with the rebuild-5 code |

## Decision

I build the curated history with PySpark in local mode on one ordinary
machine (the lab container's 4 CPUs and 6 GB), in month-sized commits
through one code path, and rent no cluster. I keep the streaming
single-machine report (`baseline/streaming_promo_report.py`) as the measured
cheaper alternative and as an independent cross-check of the promotion figures.

## Alternatives considered

### Alternative A: Rent a cluster

- **How it would work:** A managed Spark cluster reads the exports from
  cloud storage.
- **Why it is attractive:** More cores would bring the full rebuild under
  20 minutes, and it grows without anyone re-tuning.
- **Why rejected:**
  * There is no cloud budget, and the data doesn't need one. The whole
    history is 2.16 GB on disk, 108 million events. One machine rebuilds it
    in about 20 minutes and reprocesses a month in about 2.
  * A cluster adds what Kloud Kart has no one to run: networking,
    credentials and costs that accrue while idle.
  * The work that has to happen often (a month at a time) already takes a
    little over two minutes on one machine.

### Alternative B: A bigger laptop for the existing script

- **How it would work:** The same script with more memory.
- **Why it is attractive:** No code changes.
- **Why rejected:** The script's peak memory grows with the data: the
  container peaked at 1,486 MiB at 2% of the history and 1,774 MiB at 2.5%
  (the script's own peak at 2.5%, measured in a rerun, was 1,824 MiB). It loads
  every column of every file before it does anything, so in proportion the
  full history would need tens of gigabytes, and triple volume three times
  that. A bigger laptop moves the wall without removing it. The script also
  gives the wrong answers (data_findings.md F-01 to F-03) whatever it runs on.

### Alternative C: Only the streaming single-machine script, no Spark

- **How it would work:** The streaming version, scheduled, writes the
  promotion table.
- **Why it is attractive:** It answers Nana's question on Adwoa's own 2 GB
  laptop in 112.5 s with the final code, under two minutes,
  with nothing new to install.
- **Why rejected:** Not as the system of record. The brief asks for more than
  one table:
  * a curated history everyone queries with SQL;
  * Finance's corrections, with a before/after an auditor can see;
  * single months reprocessed atomically;
  * schema and partition changes without a rebuild;
  * a base for Module 5B to append to.

  Those need a table format with snapshots and an engine that writes it
  reliably. Spark in local mode does that on the same single machine.
  The streaming script stays: it proves the cheaper alternative was
  measured, and it recomputes the promotion figures independently.

### Alternative D: An embedded analytical database on the laptop

- **How it would work:** A single-file SQL engine reading the Parquet directly.
- **Why it is attractive:** Probably fast, and SQL for Adwoa.
- **Why rejected:** Not run here, so no claim is made for or against it.
  The streaming script is the single-machine alternative that was actually
  measured.

## Consequences

- **What this buys:**
  * No cloud spend, and no infrastructure to run.
  * Everything runs where Adwoa already works.
  * The figures that matter day to day (one month in about two minutes;
    Adwoa's question on her laptop in about two) are met with room to
    spare.
- **What this costs:**
  * The full-rebuild target (20 minutes) has little margin: the final code
    took 17.7 and 19.5 minutes on a warmed-up machine, but 23.3 straight
    after a restart and 31.1 during an antivirus scan (`runtime_report.md`,
    Caveats).
  * One machine means one at a time: a rebuild and maintenance cannot run
    together.
- **What it costs the client if I am wrong:**
  * If volume grows much faster than tripled, a full rebuild could reach an
    hour on this machine. Months would still reprocess in minutes.
  * Moving to a cluster later reuses the same jobs: only the session
    builder's master and the catalog's storage change.
- **What would make me revisit this:**
  * A single month taking longer than 3 minutes on the lab machine.
  * A full rebuild needed more than occasionally.
  * Module 5B's live load leaving no quiet window for batch jobs.

## What this survives

- **Triple today's volume:**
  * *The report on one laptop:* memory follows the chunk size, not the
    history. At 2x the volume, 4-day chunks peaked at 1,675 MiB resident;
    in proportion, triple volume fits in 2 GB with chunks of about 2-3
    days. That is a projection from the 1x and 2x measurements; triple
    itself can't be generated (the generator stops at 2.0).
  * *The curated history on one machine:* twice the volume rebuilt in
    2,069 s against 1,155 s for the 1x run of exactly the same code, 1.79x
    the time for twice the data, because fixed costs are spread over more
    rows. A straight line through those two measured points gives about
    2,983 s (50 minutes) at triple volume:
    a projection, not a measurement. That is slow for a full rebuild, but a
    full rebuild is rare. One month at twice the volume took
    189-218 s, just over the 3-minute target. The same straight line puts a
    month at triple volume at roughly 4-5 minutes (projection).
    Spark spread both runs over all four cores, so a machine with more
    cores, still one ordinary machine and no cluster, is the expected next
    step. That expectation was not measured here.
  * *A scaling flaw found by this test:* the first 2x run was killed for
    memory. The duplicate-removal step collected about 863,000 repeated ids
    into the driver. It now keeps them inside Spark, and the rerun succeeded
    (`evidence/drills/2026-12-15_2x_driver_out_of_memory.md`).
- **Module 5B:** it appends to the same tables on the same machine. If
  that ever needs more cores, it is the first thing to move.
