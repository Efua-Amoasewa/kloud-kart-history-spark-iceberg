# Improvement beyond the brief: a one-page "can I trust today's numbers?" report

## The problem it solves

Nana has been burned by work that had to be redone, and the brief warns that
batch jobs fail at night and the person who wrote them is rarely the one
who gets the call. Today, answering "are the numbers I'm about to send Nana
right?" means:

* finding the newest run log and reading its status;
* querying the reconciliation table month by month;
* counting quarantined rows by reason;
* reading Finance's correction outcomes;
* knowing that order lines exported near a month-end were often still
  *pending*, so the revenue of a promotion on those days can still move.

Adwoa should not have to know any of that. Neither should Module 5B: it is
about to start reading these tables automatically, and if a rebuild failed
overnight it would build on top of a broken history without noticing.

## What I built

`jobs/trust_report.py` answers the question in one page:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/trust_report.py
```

It writes `reports/trust_report.md` for people and `reports/trust_report.json`
for programs. It ends with one verdict and the reasons for it:

| Verdict | Meaning | What triggers it |
|---|---|---|
| **GREEN** | Use the numbers | Last run succeeded, every month reconciles, nothing below applies |
| **AMBER** | Usable, with the listed caveats | Any of Finance's corrections came out `invalid`, `conflicting` or `above_line_value`, or some promotions have at least 25% of their order lines still pending. Corrections for order ids not in the history (`no_matching_line`) and repeated rows (`duplicate_row`) are listed but do not turn the verdict AMBER |
| **RED** | Do not use; follow the runbook | The last pipeline run did not succeed, or any month does not reconcile |

The page then lists:
* the last run: when it finished and whether it succeeded;
* how many source-months were reconciled, and any that don't balance;
* quarantined rows by source and reason;
* Finance's corrections by outcome;
* the months whose order lines include pending statuses, with the share;
* the promotions most exposed to those pending lines.

On RED the program exits with code 2. A scheduler, or the first line of the
Module 5B job, can therefore refuse to run on top of a broken build.

## What it is worth to Nana, Adwoa and Module 5B

- **Nana** gets numbers that come with a stated level of confidence. A
  promotion whose revenue is still a quarter "pending" is flagged before it
  is used to set a budget, not discovered when returns arrive.
- **Adwoa** answers "can I use today's figures?" with one command instead
  of a dozen queries and a reading of the run logs, and she can attach the
  page to what she sends Nana.
- **Module 5B** gets a machine-readable gate. It reads the curated tables
  only when the report is not RED, which turns a silent failure overnight
  into a job that refuses to start, with the reason written down.

## What it cost

* About 200 lines of Python (`jobs/trust_report.py`), using only built-in
  Spark functions. It only reads tables and logs, and writes only its two
  files in `reports/`: it changes no table, so it is safe to run at any
  time, including while a pipeline job is running.
* It judges one dataset at a time (`--dataset`, the full history by
  default), so a development run can never decide the history's verdict.
* Each run starts Spark and reads the audit tables and two small metadata
  queries. The latest run took 23 s from start to finish
  (`evidence/run_logs/20261217T092653Z-trust-report.json`).
* The thresholds are judgement calls. The 25% pending share is set at the
  top of the file (`PENDING_SHARE_FLAG`); the outcomes that count as AMBER
  are listed in its `verdict` function.
