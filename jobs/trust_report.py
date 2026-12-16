"""
trust_report.py -- "can I trust today's numbers?" in one page.

    spark-submit /home/jovyan/work/jobs/trust_report.py

The improvement beyond the brief (improvement.md). Before Adwoa sends a
figure to Nana, or before the Module 5B pipeline reads the curated tables,
this answers in one place what otherwise takes a dozen queries and a look at
the run logs:

    * did the last pipeline run finish, and when;
    * does every month reconcile (raw rows = curated + duplicates +
      superseded + quarantined);
    * how many rows are quarantined, and why;
    * what happened to each of Finance's corrections;
    * which months still contain order lines whose final status was not yet
      known when they were exported, and which promotions that touches.

It ends with a verdict: GREEN (use the numbers), AMBER (usable, with the
listed caveats) or RED (do not use; see the runbook). The process exits with
code 2 on RED, so a scheduler or the Module 5B job can refuse to start on
top of a broken build. Output: reports/trust_report.md (for people) and
reports/trust_report.json (for machines).
"""

import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

import settings
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

REPORT_DIR = Path(settings.WORK_ROOT) / "reports"
RUN_LOG_DIR = Path(settings.RUN_LOG_DIR)

# A promotion is flagged when this share of its window's lines is still
# pending: its revenue could still move by the cancellations and returns
# those lines turn into (about one line in ten historically).
PENDING_SHARE_FLAG = 0.25
RED_EXIT_CODE = 2


def last_pipeline_run(dataset):
    """The newest run_pipeline.py run log for this dataset (any mode)."""
    logs = sorted(RUN_LOG_DIR.glob("*-all.json")) + sorted(RUN_LOG_DIR.glob("*-month-*.json"))
    records = [json.loads(path.read_text(encoding="utf-8")) for path in logs]
    pipeline_runs = [record for record in records
                     if record.get("job") == "run_pipeline" and record.get("dataset") == dataset]
    if not pipeline_runs:
        return None
    latest = max(pipeline_runs, key=lambda record: record["run_id"])
    return {key: latest.get(key) for key in
            ("run_id", "mode", "dataset", "status", "started_at", "finished_at")}


def reconciliation(spark):
    """Latest counts per source and month, and whether each one balances."""
    latest = spark.sql(f"""
        WITH ranked AS (
            SELECT *, MAX(run_id) OVER (PARTITION BY source, period) AS newest
            FROM {settings.RECONCILIATION_TABLE})
        SELECT source, period, stage, row_count FROM ranked WHERE run_id = newest
    """).collect()
    by_month = {}
    for row in latest:
        by_month.setdefault((row["source"], row["period"]), {})[row["stage"]] = row["row_count"]
    unbalanced = []
    for (source, period), stages in sorted(by_month.items()):
        removed = sum(value for stage, value in stages.items()
                      if stage not in ("raw_in_period", "written"))
        if stages.get("raw_in_period") != stages.get("written", 0) + removed:
            unbalanced.append(f"{source} {period}")
    return {"months_checked": len(by_month), "unbalanced": unbalanced}


def quarantine(spark):
    rows = (spark.table(settings.QUARANTINE_TABLE)
            .groupBy("source", "quarantine_reason").count().collect())
    return [{"source": row["source"], "reason": row["quarantine_reason"],
             "rows": row["count"]} for row in rows]


def corrections(spark):
    """Outcomes of the latest run that checked Finance's list (run ids sort by time)."""
    log = spark.table(settings.CORRECTIONS_LOG_TABLE)
    latest_run = log.agg(F.max("run_id").alias("run_id")).first()["run_id"]
    rows = log.filter(F.col("run_id") == latest_run).groupBy("outcome").count().collect()
    return {row["outcome"]: row["count"] for row in rows}


def pending_by_month(spark):
    """Months whose order lines include any not-yet-final status."""
    rows = (spark.table(settings.ORDER_LINES_TABLE)
            .groupBy(F.date_format("order_ts", "yyyy-MM").alias("month"))
            .agg(F.count(F.lit(1)).alias("lines"),
                 F.count(F.when(~F.col("status_is_final"), 1)).alias("pending"))
            .filter(F.col("pending") > 0).orderBy("month").collect())
    return [{"month": row["month"], "pending_lines": row["pending"],
             "share": round(row["pending"] / row["lines"], 4)} for row in rows]


def flagged_promotions(spark):
    rows = (spark.table(settings.PROMO_PERFORMANCE_TABLE)
            .filter(F.col("pending_share") >= PENDING_SHARE_FLAG)
            .select("promo_code", "starts_at", "pending_share")
            .orderBy("starts_at").collect())
    return [{"promo_code": row["promo_code"], "starts_at": str(row["starts_at"]),
             "pending_share": round(row["pending_share"], 3)} for row in rows]


def verdict(findings):
    """GREEN / AMBER / RED with the reasons, from the collected findings."""
    reasons_red, reasons_amber = [], []
    run = findings["last_run"]
    if run is None or run["status"] != "succeeded":
        reasons_red.append("the last pipeline run did not succeed")
    if findings["reconciliation"]["unbalanced"]:
        reasons_red.append("months that do not reconcile: "
                           + ", ".join(findings["reconciliation"]["unbalanced"]))
    rejected = {outcome: count for outcome, count in findings["corrections"].items()
                if outcome in ("invalid", "conflicting", "above_line_value")}
    if rejected:
        reasons_amber.append(f"Finance corrections not applied: {rejected}")
    if findings["flagged_promotions"]:
        reasons_amber.append(f"{len(findings['flagged_promotions'])} promotions have at "
                             f"least {PENDING_SHARE_FLAG:.0%} of their lines still pending")
    if reasons_red:
        return "RED", reasons_red + reasons_amber
    if reasons_amber:
        return "AMBER", reasons_amber
    return "GREEN", []


def markdown(findings, colour, reasons):
    run = findings["last_run"] or {}
    lines = [f"# Can I trust today's numbers? **{colour}**", ""]
    lines += [f"- {reason}" for reason in reasons] or ["- Nothing needs attention."]
    lines += ["", "## Last pipeline run", "",
              f"`{run.get('run_id')}` ({run.get('mode')}, {run.get('dataset')}): "
              f"**{run.get('status')}**, finished {run.get('finished_at')}", "",
              "## Reconciliation", "",
              f"{findings['reconciliation']['months_checked']} source-periods checked "
              f"(a month, or a full rebuild's batch of "
              f"{settings.FULL_REBUILD_MONTHS_PER_BATCH} months); "
              f"{len(findings['reconciliation']['unbalanced'])} do not balance.", "",
              "## Quarantined rows", "", "| Source | Reason | Rows |", "|---|---|---|"]
    lines += [f"| {entry['source']} | {entry['reason']} | {entry['rows']:,} |"
              for entry in findings["quarantine"]]
    lines += ["", "## Finance corrections", "", "| Outcome | Rows |", "|---|---|"]
    lines += [f"| {outcome} | {count:,} |" for outcome, count in
              sorted(findings["corrections"].items())]
    lines += ["", "## Months with order lines still pending", "",
              "| Month | Pending lines | Share |", "|---|---|---|"]
    lines += [f"| {month['month']} | {month['pending_lines']:,} | {month['share']:.1%} |"
              for month in findings["pending_by_month"]]
    lines += ["", f"## Promotions with at least {PENDING_SHARE_FLAG:.0%} of lines pending", "",
              f"The {PENDING_SHARE_FLAG:.0%} line is a heuristic, a judgement call rather than a "
              "measured risk level: about one finished line in ten ends cancelled or returned, "
              "so above it a promotion's revenue could still move noticeably.", "",
              "| Promotion | Starts | Pending share |", "|---|---|---|"]
    lines += [f"| {promo['promo_code']} | {promo['starts_at']} | {promo['pending_share']:.1%} |"
              for promo in findings["flagged_promotions"]]
    return "\n".join(lines) + "\n"


def collect(spark, dataset):
    return {"last_run": last_pipeline_run(dataset), "reconciliation": reconciliation(spark),
            "quarantine": quarantine(spark), "corrections": corrections(spark),
            "pending_by_month": pending_by_month(spark),
            "flagged_promotions": flagged_promotions(spark)}


def write_report(findings):
    colour, reasons = verdict(findings)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (REPORT_DIR / "trust_report.md").write_text(markdown(findings, colour, reasons),
                                                encoding="utf-8")
    (REPORT_DIR / "trust_report.json").write_text(
        json.dumps({"verdict": colour, "reasons": reasons, **findings}, indent=2, default=str),
        encoding="utf-8")
    return {"verdict": colour, "reasons": len(reasons)}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="One-page trust report on the curated history.")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET)
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("trust-report")
    run_log = RunLog(run_id, {"job": "trust_report", "dataset": args.dataset}, quiet=args.quiet)
    spark = None
    try:
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        findings = run_stage(run_log, "collect", collect, spark, args.dataset)
        outcome = run_stage(run_log, "write_report", write_report, findings)
    except Exception:
        run_log.finish("failed")
        raise
    finally:
        if spark is not None:
            spark.stop()      # release the driver's memory and the UI port
    run_log.finish("succeeded")
    return outcome


if __name__ == "__main__":
    result = run(parse_args())
    sys.exit(RED_EXIT_CODE if result["verdict"] == "RED" else 0)
