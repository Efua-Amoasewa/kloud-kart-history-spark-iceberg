"""
run_pipeline.py -- build Kloud Kart's curated history, all of it or one month.

    # full rebuild of the two-year history
    spark-submit /home/jovyan/work/jobs/run_pipeline.py --all

    # reprocess one month only; every other month is left untouched
    spark-submit /home/jovyan/work/jobs/run_pipeline.py --month 2026-02

    # the same against the small development copy
    spark-submit /home/jovyan/work/jobs/run_pipeline.py --all --dataset dev

Stages run in a fixed order, each timed and logged by runlog.run_stage, so the
run log in evidence/run_logs/ always says how far a run got. A full rebuild
processes the months one by one with exactly the code a single-month run
uses, so reprocessing a month cannot drift from a rebuild
(decisions/ADR-001-processing-engine-and-run-shape.md).
"""

import argparse

import evolve_tables
import raw_sources
import settings
import stages
from runlog import RunLog
from runlog import new_run_id
from runlog import run_stage
from spark_session import build_spark
from spark_session import tuning_config


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Build the curated Kloud Kart history (all months, or one).")
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--all", action="store_true", help="rebuild the whole history")
    which.add_argument("--month", help="reprocess one month only, e.g. 2026-02")
    parser.add_argument("--dataset", default=settings.DEFAULT_DATASET,
                        help="generated dataset folder under /home/jovyan/data "
                             "(history or dev)")
    parser.add_argument("--quiet", action="store_true",
                        help="write progress to the run log only, not the console")
    parser.add_argument("--spark-conf", action="append", default=[], metavar="KEY=VALUE",
                        help="override one Spark setting for this run (measurement "
                             "runs only; recorded in the run log)")
    return parser.parse_args(argv)


def spark_overrides(pairs):
    """['spark.sql.shuffle.partitions=200'] -> {'spark.sql.shuffle.partitions': '200'}."""
    overrides = {}
    for pair in pairs:
        key, separator, value = pair.partition("=")
        if not separator or not key.startswith("spark."):
            raise ValueError(f"--spark-conf needs spark.key=value, got {pair!r}")
        overrides[key] = value
    return overrides


def months_to_build(args):
    """Every history month for --all, or the one month asked for."""
    if args.all:
        return raw_sources.history_months()
    month = raw_sources.Month.parse(args.month)
    history_starts = [history_month.first_day for history_month in raw_sources.history_months()]
    if month.first_day not in history_starts:
        raise ValueError(f"{args.month} is outside the history "
                         f"({settings.HISTORY_START} to {settings.HISTORY_END})")
    return [month]


def periods_to_build(args, months):
    """
    A full rebuild works FULL_REBUILD_MONTHS_PER_BATCH months per commit, to
    spread each Spark job's fixed costs over more rows; a single-month run is
    one period of one month. Both go through the same stage functions.
    """
    size = settings.FULL_REBUILD_MONTHS_PER_BATCH if args.all else 1
    return raw_sources.periods_of(months, size)


def build_periods(run_log, spark, root, periods, products, run_id):
    """Events then order lines, period by period (one atomic commit each)."""
    for period in periods:
        run_stage(run_log, f"events_{period}", stages.build_period_events,
                  spark, root, period, products, run_id, settings.SPREAD_LEGACY_ROW_GROUPS)
        run_stage(run_log, f"order_lines_{period}", stages.build_period_order_lines,
                  spark, root, period, products, run_id)


def run(args):
    label = "all" if args.all else f"month-{args.month}"
    run_id = new_run_id(label)
    run_log = RunLog(run_id, {"job": "run_pipeline", "dataset": args.dataset,
                              "mode": label, "spark_overrides": args.spark_conf},
                     quiet=args.quiet)
    run_log.logger.info("run %s started: dataset=%s cohort=%s",
                        run_id, args.dataset, settings.COHORT)
    spark = None
    try:
        # Inside the try, so a mistyped --spark-conf still leaves a failed run log.
        overrides = spark_overrides(args.spark_conf)
        months = run_stage(run_log, "plan", months_to_build, args)
        root = run_stage(run_log, "locate_dataset", raw_sources.dataset_root, args.dataset)
        run_stage(run_log, "check_raw_contracts", stages.check_raw_contracts, root, months,
                  args.all)
        spark = run_stage(run_log, "start_spark", build_spark, f"kk-{run_id}",
                          args.dataset, overrides)
        run_log.record_spark_settings(spark, tuning_config())
        run_stage(run_log, "create_tables", stages.create_tables, spark)
        # The mid-lab changes, applied the same way on an existing warehouse
        # and on a clean clone (each is skipped if already in place).
        evolve_tables.apply_all(run_log, spark)
        products, _ = run_stage(run_log, "load_reference", stages.load_reference,
                                spark, root, run_id)
        periods = periods_to_build(args, months)
        build_periods(run_log, spark, root, periods, products, run_id)
        if args.all:
            run_stage(run_log, "quarantine_outside_history", stages.quarantine_outside_history,
                      spark, root, products, run_id)
            run_stage(run_log, "reconcile_totals", stages.reconcile_totals, spark, root,
                      run_id)
        run_stage(run_log, "apply_finance_corrections", stages.apply_finance_corrections,
                  spark, root, run_id)
        run_stage(run_log, "hourly_activity", stages.build_hourly_activity, spark, periods,
                  args.all)
        run_stage(run_log, "promo_performance", stages.build_promo_performance, spark)
    except Exception:
        run_log.finish("failed")
        run_log.logger.error("run %s FAILED; see %s", run_id, run_log.json_path)
        raise
    finally:
        if spark is not None:
            spark.stop()      # release the driver's memory and the UI port
    run_log.finish("succeeded")
    run_log.logger.info("run %s succeeded; its stages took %.1fs in total; log %s",
                        run_id, run_log.total_seconds(), run_log.json_path)
    return run_log.record


if __name__ == "__main__":
    run(parse_args())
