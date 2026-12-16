"""
measure_listing.py -- how long Spark takes to list one period's raw files.

    spark-submit /home/jovyan/work/jobs/measure_listing.py

A full rebuild reads July-September 2025 as 8,555 platform micro-batch files.
Above spark.sql.sources.parallelPartitionDiscovery.threshold paths (Spark's
default is 32), Spark lists them with a distributed job of one task per path;
below it, the driver lists them itself. This times creating the DataFrame
(listing only: no rows are read and no table is written) both ways,
alternating, each trial in a fresh Spark session so no listing is reused.
Results go to evidence/tuning/<run_id>.json.
"""

import argparse
import json
import time
from pathlib import Path

import raw_sources
import schemas
import settings
from runlog import RunLog
from runlog import environment
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark

EVIDENCE_DIR = Path(settings.WORK_ROOT) / "evidence" / "tuning"
LISTING_KEY = "spark.sql.sources.parallelPartitionDiscovery.threshold"
SPARK_DEFAULT_THRESHOLD = "32"
# The micro-batch quarter: the period with by far the most files.
PERIOD_MONTHS = ["2025-07", "2025-08", "2025-09"]
# Each threshold is timed this many times, alternating, so neither always
# runs first against a cold operating-system file cache.
TRIALS_EACH = 2


def micro_batch_files(dataset):
    """The platform event files a full rebuild reads for PERIOD_MONTHS."""
    root = raw_sources.dataset_root(dataset)
    period = raw_sources.Period([raw_sources.Month.parse(text) for text in PERIOD_MONTHS])
    files = raw_sources.platform_event_files(root, period)
    return files, {"files": len(files)}


def time_listing(dataset, files, threshold, run_id, trial):
    """One trial: a fresh session, then the read that lists the files."""
    spark = build_spark(f"kk-{run_id}-{trial}", dataset, {LISTING_KEY: threshold})
    try:
        started = time.perf_counter()
        frame = spark.read.schema(schemas.PLATFORM_EVENTS_SCHEMA).parquet(*files)
        seconds = time.perf_counter() - started
        listed = len(frame.inputFiles())
    finally:
        spark.stop()
    if listed != len(files):
        raise RuntimeError(f"listed {listed} files, expected {len(files)}")
    return {"threshold": threshold, "trial": trial, "seconds": round(seconds, 1),
            "files_listed": listed}


def write_results(results):
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / f"{results['run_id']}.json").write_text(json.dumps(results, indent=2),
                                                            encoding="utf-8")
    return {"trials": len(results["trials"])}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Time listing the micro-batch quarter.")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET)
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def run(args):
    run_id = new_run_id("listing")
    run_log = RunLog(run_id, {"job": "measure_listing", "dataset": args.dataset},
                     quiet=args.quiet)
    thresholds = [SPARK_DEFAULT_THRESHOLD, str(settings.PARALLEL_LISTING_THRESHOLD)]
    results = {"run_id": run_id, "period": PERIOD_MONTHS, "environment": environment(),
               "trials": []}
    try:
        files, _ = run_stage(run_log, "find_files", micro_batch_files, args.dataset)
        for trial in range(1, TRIALS_EACH + 1):
            for threshold in thresholds:
                outcome = run_stage(run_log, f"list_threshold_{threshold}_trial_{trial}",
                                    time_listing, args.dataset, files, threshold, run_id,
                                    trial)
                results["trials"].append(outcome)
        run_stage(run_log, "write_results", write_results, results)
    except Exception:
        run_log.finish("failed")
        raise
    run_log.finish("succeeded")
    return results


if __name__ == "__main__":
    run(parse_args())
