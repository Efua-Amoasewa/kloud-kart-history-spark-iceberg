"""
measure_tuning.py -- the before/after tuning steps in runtime_report.md.

    spark-submit /home/jovyan/work/jobs/measure_tuning.py --month 2025-12

Rebuilds one month of curated events under a sequence of configurations,
changing one thing at a time, and records for each: wall time, and from the
Spark UI's REST API the number of tasks in the write stage, the slowest and
median task, shuffle written and spill. Those figures are what show *why* a
configuration is faster (more tasks doing work in parallel, less spill),
not just that it is.

The month is rebuilt in place with the pipeline's own stage function, so the
table ends up exactly as a normal run would leave it. December 2025 is the
default because it is the busiest month (the run-up to Christmas).
"""

import argparse
import datetime as dt
import json
import time
import urllib.request
from pathlib import Path

import raw_sources
import reference
import settings
import stages
from runlog import RunLog
from runlog import StageError
from runlog import environment
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

EVIDENCE_DIR = Path(settings.WORK_ROOT) / "evidence" / "tuning"
NAME_CHARS = 60          # stage names and descriptions are cut to this length
DESCRIPTION_CHARS = 80

# Spark's own defaults for every setting a step changes. Each step starts
# from these, so a setting changed by one step never leaks into the next.
SPARK_DEFAULTS = {"spark.sql.shuffle.partitions": "200",
                  "spark.sql.adaptive.enabled": "true",
                  "spark.sql.files.maxPartitionBytes": "128m",
                  "spark.sql.files.openCostInBytes": "4m",
                  "spark.sql.sources.parallelPartitionDiscovery.threshold": "32"}

# (step name, Spark settings, Iceberg write distribution for curated.events).
# Each step changes one thing from the step before it.
# The steps record the literal values each was measured with (they are
# evidence, so they don't follow later changes to settings.py). The last two
# steps time the final settings with and without adaptive execution.
FINAL_SETTINGS = {"spark.sql.shuffle.partitions": str(settings.SHUFFLE_PARTITIONS),
                  "spark.sql.files.maxPartitionBytes": settings.MAX_PARTITION_BYTES,
                  "spark.sql.files.openCostInBytes": settings.OPEN_COST_IN_BYTES,
                  "spark.sql.sources.parallelPartitionDiscovery.threshold":
                      str(settings.PARALLEL_LISTING_THRESHOLD),
                  "spark.sql.adaptive.enabled": "true"}

STEPS = [
    ("spark_defaults", {"spark.sql.shuffle.partitions": "200",
                        "spark.sql.adaptive.enabled": "true"}, "hash"),
    ("adaptive_off", {"spark.sql.shuffle.partitions": "200",
                      "spark.sql.adaptive.enabled": "false"}, "hash"),
    ("shuffle_16", {"spark.sql.shuffle.partitions": "16",
                    "spark.sql.adaptive.enabled": "true"}, "hash"),
    ("distribution_none", {"spark.sql.shuffle.partitions": "16",
                           "spark.sql.adaptive.enabled": "true"}, "none"),
    ("distribution_range", {"spark.sql.shuffle.partitions": "16",
                            "spark.sql.adaptive.enabled": "true"}, "range"),
    # After the code changes (no full-row shuffle), the write runs as one task
    # per input split: 128 MB splits gave 5 tasks on 4 CPUs. Smaller splits:
    ("split_128m", {"spark.sql.shuffle.partitions": "16",
                    "spark.sql.files.maxPartitionBytes": "128m"}, "none"),
    ("split_64m", {"spark.sql.shuffle.partitions": "16",
                   "spark.sql.files.maxPartitionBytes": "64m"}, "none"),
    ("split_32m", {"spark.sql.shuffle.partitions": "16",
                   "spark.sql.files.maxPartitionBytes": "32m"}, "none"),
    ("split_16m", {"spark.sql.shuffle.partitions": "16",
                   "spark.sql.files.maxPartitionBytes": "16m"}, "none"),
    # Legacy months only: deal the million-row row groups out across tasks.
    ("legacy_spread", {"spark.sql.shuffle.partitions": "16",
                       "spark.sql.files.maxPartitionBytes": "16m"}, "none"),
]
# Micro-batch months (thousands of ~50 KB files): Spark charges each file a
# 4 MB "open cost" when packing files into tasks, so 16 MB splits hold only
# about 3 tiny files each. A smaller open cost packs more files per task.
STEPS += [
    ("small_files_open_1m", {"spark.sql.shuffle.partitions": "16",
                             "spark.sql.files.maxPartitionBytes": "16m",
                             "spark.sql.files.openCostInBytes": "1m"}, "none"),
    ("small_files_open_256k", {"spark.sql.shuffle.partitions": "16",
                               "spark.sql.files.maxPartitionBytes": "16m",
                               "spark.sql.files.openCostInBytes": "256k"}, "none"),
]
STEPS += [
    ("final_settings", FINAL_SETTINGS, settings.WRITE_DISTRIBUTION_MODE),
    ("final_without_adaptive", {**FINAL_SETTINGS, "spark.sql.adaptive.enabled": "false"},
     settings.WRITE_DISTRIBUTION_MODE),
    # ADR-004's revisit: the legacy spread again, at the final settings.
    ("final_legacy_spread", FINAL_SETTINGS, settings.WRITE_DISTRIBUTION_MODE),
]
SPREAD_STEPS = {"legacy_spread", "final_legacy_spread"}


def rest(spark, path):
    base = spark.sparkContext.uiWebUrl.replace("0.0.0.0", "127.0.0.1")
    app_id = spark.sparkContext.applicationId
    return json.loads(urllib.request.urlopen(f"{base}/api/v1/applications/{app_id}{path}").read())


def parse_ui_time(text):
    """Spark UI timestamps look like 2026-12-14T14:51:30.123GMT; returns milliseconds."""
    moment = dt.datetime.strptime(text.replace("GMT", ""), "%Y-%m-%dT%H:%M:%S.%f")
    return moment.timestamp() * 1000


def stage_ids(spark):
    """Ids of stages that actually ran (skipped stages have no task data)."""
    return {stage["stageId"] for stage in rest(spark, "/stages?status=complete")}


def stage_report(spark, stage_id):
    """Tasks, task-time spread, shuffle and spill of one completed stage."""
    stage = rest(spark, f"/stages/{stage_id}")[0]
    attempt = stage["attemptId"]
    duration_ms = 0
    if stage.get("completionTime") and stage.get("firstTaskLaunchedTime"):
        duration_ms = (parse_ui_time(stage["completionTime"])
                       - parse_ui_time(stage["firstTaskLaunchedTime"]))
    summary = rest(spark, f"/stages/{stage_id}/{attempt}/taskSummary?quantiles=0.5,1.0")
    run_times = summary.get("executorRunTime", [0, 0])
    return {"stage_id": stage_id, "name": stage["name"][:NAME_CHARS], "tasks": stage["numTasks"],
            "duration_ms": duration_ms,
            "description": (stage.get("description") or "")[:DESCRIPTION_CHARS],
            "median_task_ms": round(run_times[0]), "slowest_task_ms": round(run_times[1]),
            "shuffle_write_mib": round(stage["shuffleWriteBytes"] / settings.BYTES_PER_MIB, 1),
            "spill_mib": round(stage["diskBytesSpilled"] / settings.BYTES_PER_MIB, 1),
            "input_mib": round(stage["inputBytes"] / settings.BYTES_PER_MIB, 1)}


def run_step(spark, root, month, products, run_id, name, distribution):
    """
    Rebuild the month's events under the current settings and measure it.
    Only the legacy_spread step deals legacy rows out; every other step
    measures the pipeline without it.
    """
    spark.sql(f"ALTER TABLE {settings.EVENTS_TABLE} SET TBLPROPERTIES "
              f"('write.distribution-mode' = '{distribution}')")
    before = stage_ids(spark)
    started = time.perf_counter()
    counts = stages.build_period_events(spark, root, month, products, f"{run_id}-{name}",
                                        name in SPREAD_STEPS)
    seconds = time.perf_counter() - started
    new_stages = sorted(stage_ids(spark) - before)
    reports = [stage_report(spark, stage_id) for stage_id in new_stages]
    return {"step": name, "distribution": distribution, "seconds": round(seconds, 1),
            "rows_written": counts["written"], "stages": reports}


def restore_table_settings(spark):
    """Put curated.events back on the pipeline's own write distribution."""
    spark.sql(f"ALTER TABLE {settings.EVENTS_TABLE} SET TBLPROPERTIES "
              f"('write.distribution-mode' = '{settings.WRITE_DISTRIBUTION_MODE}')")
    return {"write.distribution-mode": settings.WRITE_DISTRIBUTION_MODE}


def load_products(spark, root):
    return reference.check_products(reference.read_products(spark, root)).cache()


def write_results(results):
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / f"{results['run_id']}.json").write_text(json.dumps(results, indent=2),
                                                            encoding="utf-8")
    return {"steps": len(results["steps"])}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Before/after tuning on one month.")
    parser.add_argument("--month", default="2025-12")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET)
    parser.add_argument("--steps", nargs="*", default=None,
                        help="run only these steps (default: all, in order)")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id(f"tuning-{args.month}")
    run_log = RunLog(run_id, {"job": "measure_tuning", "dataset": args.dataset,
                              "month": args.month}, quiet=args.quiet)
    results = {"run_id": run_id, "month": args.month, "environment": environment(),
               "steps": []}
    spark = None
    first_error = None
    try:
        month = run_stage(run_log, "parse_month", raw_sources.Month.parse, args.month)
        root = run_stage(run_log, "locate_dataset", raw_sources.dataset_root, args.dataset)
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}", args.dataset)
        products = run_stage(run_log, "load_products", load_products, spark, root)
        # Steps run in the order given on the command line (repeats allowed, so
        # a warm repeat of the first step can be timed); default: STEPS order.
        by_name = {step[0]: step for step in STEPS}
        chosen = STEPS if args.steps is None else [by_name[name] for name in args.steps]
        for name, conf, distribution in chosen:
            for key, value in {**SPARK_DEFAULTS, **conf}.items():
                spark.conf.set(key, value)
            outcome = run_stage(run_log, f"step_{name}", run_step, spark, root, month,
                                products, run_id, name, distribution)
            outcome["spark_settings"] = conf
            results["steps"].append(outcome)
        run_stage(run_log, "write_results", write_results, results)
    except Exception as error:
        first_error = error
        raise
    finally:
        # A step leaves the table on that step's distribution; always restore
        # the pipeline's own, even if a step failed. A failed restore is in
        # the run log either way, and raised only if nothing failed before
        # it, so it never hides the error that stopped a step.
        restore_error = None
        if spark is not None:
            try:
                run_stage(run_log, "restore_table_settings", restore_table_settings, spark)
            except StageError as error:
                restore_error = error
            spark.stop()
        failed = first_error is not None or restore_error is not None
        run_log.finish("failed" if failed else "succeeded")
        if restore_error is not None and first_error is None:
            raise restore_error
    return results


if __name__ == "__main__":
    run(parse_args())
