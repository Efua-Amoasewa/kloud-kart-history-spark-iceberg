# ADR-001: Run Kloud Kart's history on one machine, with no cluster, in month-sized commits

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Esther Efua Acquandoh (data engineer)

## Context

Adwoa's promotion script is killed for running out of memory on her 2 GB
laptop. Someone has suggested renting a cluster; someone else a bigger
laptop. Nana wants to know which, if either, is true, at today's volume
(about 4,000 orders a day) and at triple it, with no cloud budget. The
measurements come from the provided containers with their pinned limits
(`runtime_report.md`, `evidence/baseline/`, `evidence/run_logs/`):

| What | Today's volume (the history) | Twice the volume (`--scale 2.0`, the generator's maximum) |
|---|---|---|
| Data | 2.16 GB, 9,257 files, 113.2 million rows | 4.13 GB, 9,279 Parquet files |
| Adwoa's script, 2 GB laptop | killed at 2,048 MiB after 44.2 s; survives at most 2.5% of the history | not run (it fails at 3% of today) |
| Same question, written to work through the history in pieces, 2 GB laptop | finished: 107.6-203.0 s, script's own peak 1,548 MiB (8-day chunks) | killed with 8-day chunks; **finished with 4-day chunks: 231.7 s, 1,675 MiB** |
| Full curated history, one machine, 4 CPUs / 6 GB | 1,341 s (22.4 min) | see "What this survives" |
| One month reprocessed | 131-139 s | |

## Decision

No cluster and no bigger laptop. The curated history is built by PySpark in
local mode on one ordinary machine: the lab container's 4 CPUs and 6 GB.
It works month by month: a single month in one commit, or a full rebuild as
quarter-sized commits through the same code. Adwoa's own question does not
need Spark at all once it is written to stream, and that version is kept
(`baseline/streaming_promo_report.py`) as both the cheaper alternative and
a cross-check.

## Alternatives considered

### Alternative A: Rent a cluster

- **How it would work:** A managed Spark cluster reads the exports from
  cloud storage.
- **Why it is attractive:** More cores would bring the full rebuild under
  20 minutes, and it grows without anyone re-tuning.
- **Why rejected:**
  * There is no cloud budget, and the data doesn't need one. The whole
    history is 2.16 GB on disk, 108 million events. One machine rebuilds it
    in 22 minutes and reprocesses a month in about 2.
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
  laptop in about three and a half minutes, with nothing new to install.
- **Why rejected as the system of record:** The brief asks for more than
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
- **Why not chosen:** Not run here, so no claim is made for or against it.
  The streaming script is the single-machine alternative that was actually
  measured.

## Consequences

- **What this buys:**
  * No cloud spend, and no infrastructure to run.
  * Everything runs where Adwoa already works.
  * The figures that matter day to day (one month in about two minutes;
    Adwoa's question on her laptop in under four) are met with room to
    spare.
- **What this costs:**
  * The full-rebuild target (20 minutes) is missed by 2.4 minutes on this
    machine (`runtime_report.md`, Caveats).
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
  * *The curated history on one machine:* see the measured 2x rebuild
    below, and the projection from it.
- **Module 5B:** it appends to the same tables on the same machine. If
  that ever needs more cores, it is the first thing to move.
