# Requirements checklist: what Lab 05A asked for, and where it is met

Every requirement of the brief, every rubric criterion, and every kind of
professional-hygiene deduction from earlier labs, with its status and the
file that proves it. Status: **Met**, **Borderline** (met, but with little
margin; stated as such), or **Later** (cannot exist yet).

## 1. Deliverables

| Brief asks for | Status | Where |
|---|---|---|
| Data diagnosis: every problem, how detected, effect on Nana's numbers, ranked by danger | Met | `data_findings.md` (F-01 to F-10), `evidence/diagnosis/history/`, `evidence/analysis/` |
| Every row reconciled from exports to curated tables, with reasons | Met | `data_findings.md` Reconciliation; checked on every full rebuild against file footers (`jobs/stages.py` `reconcile_totals`) |
| What looked wrong but isn't | Met | `data_findings.md` "Looked wrong, is not wrong" (8 items) |
| PySpark jobs that rebuild end to end from the exports and `.env` | Met | `jobs/run_pipeline.py --all` |
| A command that reprocesses one month on its own | Met | `jobs/run_pipeline.py --month YYYY-MM` |
| The promotion-performance table | Met | `lake.marts.promo_performance` (`jobs/marts.py`) |
| A table-maintenance job | Met | `jobs/maintain_tables.py` |
| 4-6 ADRs in `decisions/` | Met (5) | `decisions/ADR-001` to `ADR-005` |
| ADR: distributed processing at today's volume and triple, tested against a single-machine alternative actually run | Met | ADR-001; alternative run at 1x and 2x (`evidence/baseline/`) |
| ADR: layout of the curated tables (partitioning, file size, compression) | Met | ADR-002 |
| ADR: how duplicates and corrections are applied | Met | ADR-003 |
| ADR: how uneven work across tasks was dealt with | Met | ADR-004 |
| Measurement report using the shared template | Met | `runtime_report.md` |
| Pandas failure: where, why, peak memory, largest scale survived | Met | `runtime_report.md`: survives 2.5%, killed at 3% |
| Same job in Spark with UI evidence (stages, shuffle, spill, skew) | Met | `evidence/spark_ui/` (first version, the 15 December rebuild and the final code's rebuilds) |
| Tuning steps (partitioning, shuffle, adaptive execution) as before/after rows | Met | `runtime_report.md` Before/after; `evidence/tuning/` |
| File-layout experiments (count, size, compression, partitioning; runtime and bytes scanned) | Met | `runtime_report.md`; `evidence/layout/` |
| Whether the 20-minute and 3-minute targets held | See section 3 | `runtime_report.md` Target and Results |
| One-page memo to Nana, business language, no tool names | Met | `client_memo.md` |
| One improvement beyond the brief, built and justified | Met | `improvement.md`, `jobs/trust_report.py`, `reports/trust_report.md` |
| Runbook before the drills: did a run finish, recover, rerun a month, roll back | Met | `runbooks/recovery.md` |
| Two blameless post-mortems, within a day of each drill | Later | The instructor runs the drills live; template in `postmortems/README.md` |

## 2. Constraints

| Constraint | Status | How |
|---|---|---|
| Measurements only inside the provided containers, limits unchanged | Met | Bundle `docker-compose.yml` unchanged; run logs since the final review also record the container's CPU quota (`container_cpu_quota`: 4.0) |
| Built-in Spark functions only on the hot path; no Python or pandas UDFs | Met | No `udf`/`pandas_udf` anywhere in `jobs/` |
| Every source read with an explicit schema; no inference, no schema merging | Met | `jobs/schemas.py`; footer check `jobs/contracts.py` |
| Raw exports never modified, moved or deleted | Met | Everything written goes to the Iceberg catalog or this repository |
| Curated history stored as Apache Iceberg tables | Met | `jobs/tables.py` |
| Every raw row accounted for, with a reason for each that doesn't make it | Met | Per-period balance check plus full-footer reconciliation |
| Performance claims backed by reproducible timings and Spark UI evidence | Met | `evidence/run_logs/`, `evidence/spark_ui/`, `jobs/summarize_event_log.py` |
| No secret written anywhere except `.env`, which is never committed | Met | `.gitignore`; the token is in no committed file or commit |
| Mid-lab changes on the existing tables, without rebuilding history | Met | ADR-005; identical snapshot ids before and after |

## 3. Targets

| Target | Measured | Status |
|---|---|---|
| Full rebuild under 20 minutes | Final code: 1,062 s (17.7 min) and 1,172 s (19.5 min) on a warmed-up laptop; 1,397 s (23.3 min) straight after a restart; 1,867 s (31.1 min) during an antivirus scan (`runtime_report.md`, host load for three of the four runs in `evidence/host_load_during_rebuild_*.txt`) | Met on a warmed-up laptop; Borderline overall |
| One month under 3 minutes, others untouched | 118-151 s (3 months, final code); other months' fingerprints unchanged | Met |
| Single-month result identical to a full rebuild | Reprocessed month has identical row counts and hash fingerprints (a sum of 64-bit row hashes per month, not a row-by-row diff); other 23 months unchanged (`evidence/equivalence/`) | Met |

## 4. Rubric criteria

| Criterion | Where it is answered |
|---|---|
| Analyze: diagnosis and the single-machine failure | `data_findings.md`; `runtime_report.md` Results |
| Apply / Create: quality of the batch pipeline | `jobs/`; `runtime_report.md`; `evidence/equivalence/` |
| Apply: open table format operations | ADR-003, ADR-005; time travel in `evidence/analysis/corrections_time_travel.csv`; maintenance run logs |
| Evaluate: file layout | ADR-002; `runtime_report.md` layout tables |
| Evaluate: quality of reasoning | ADR-001 to ADR-005 |
| Evaluate / Create: what reaches the client | `client_memo.md`, `improvement.md` |
| Operate: drills, runbook, post-mortems | `runbooks/recovery.md`; rehearsal and two incidents in `evidence/drills/`; post-mortems later |

## 5. Professional hygiene: every past deduction checked

| Earlier deduction | Status here | How it is handled |
|---|---|---|
| Imports inside functions, several per line | Clear | All imports at the top, one per line |
| Statements chained with `;`, dense one-liners | Clear | Split into named steps (reviewed) |
| Cryptic or single-letter names (`out_`, `in_`, `p`, `q`) | Clear | Renamed throughout (reviewed) |
| Unexplained numbers | Clear | Named constants with a comment, mostly in `jobs/settings.py` |
| Positional `GROUP BY 1, 2`, missing `;` in SQL | Clear | None present |
| Mutating another module's globals; lambdas bundling side effects | Clear | Settings passed as arguments; only pure sort-key lambdas |
| Settings scattered across files (trainer comment) | Clear | `jobs/settings.py` holds every pipeline setting |
| Output swallowed; stage errors without names | Clear | `jobs/runlog.py`: every stage logged, errors re-raised with the stage name |
| Error handlers missing setup or final steps | Clear | Every job's setup and final writes run inside its handler (reviewed) |
| No rollback or cleanup on failure | Clear | Failed periods roll back; experiments and tuning clean up in `finally` |
| Printing instead of a run log (trainer comment) | Clear | Every run writes `.log` and `.json` with times, counts, errors |
| Values checked only for type, not range; nulls slipping through | Clear | Range and null checks with named quarantine reasons; a 1% alarm stops a run |
| dtypes not pinned on reads | Clear | Explicit schemas on every Spark, pyarrow and pandas read |
| Heuristics not labelled | Clear | The 25% pending flag is labelled as a heuristic in the trust report's output. The bulk-buyer cut-off is labelled in `jobs/diagnose.py` (a `basis` column); the committed `evidence/diagnosis/history/bulk_buyers.csv` predates that column, so it appears from the next diagnosis run. The equivalence check is described as a hash fingerprint, not a row-by-row diff, in its docstring (`jobs/check_month_matches_full.py`) and in the docs; its JSON output does not carry that label |
| Invariants only in comments | Clear | Reconciliation and equivalence are checks that stop the run |
| Seeds or tuning values hidden as default arguments | Clear | Module-level constants; no default-argument settings |
| Timings without the environment | Clear | Every run log records OS, CPU model, Python and PySpark versions; logs since the final review add the CPU quota. The five tuning files from 14 December carry no environment of their own; it is in the run log with the same run id in `evidence/run_logs/`. Tuning files from the final session on carry an `environment` block (the first is `evidence/tuning/20261215T160144Z-tuning-2025-12.json`). Baseline files record the OS, Python version and visible CPUs; only `evidence/baseline/20261215T161512Z_streaming_history.json` also records the CPU model and the pandas and pyarrow versions |
| No lock file | Clear | `environment.lock.txt`, referenced in the README quick start |
| Wrong or unverified versions and dates | Clear | Versions read from the container; dates explained |
| Same fact stated differently in different places | Clear | Checked by an independent review and by search |
| README naming files that don't exist | Clear | Every path checked |
| Password inside a connection string or process environment | Clear | No database credentials in this lab; the token only in `.env` |
| Download-suffix file names (` (2)`), truncated files | Clear | Checked |
| Deliverables missing from the repository | Clear | All present (post-mortems come after the drills) |
| A solution that is technically right but not useful (the one-item cart lesson) | Addressed | The trust report, Adwoa's 90-day layout, and the memo's plain answers are aimed at how Nana and Adwoa actually work |
