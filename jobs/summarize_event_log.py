"""
summarize_event_log.py -- per-stage evidence from a finished Spark application.

    docker compose exec spark python /home/jovyan/work/jobs/summarize_event_log.py \
        --app-name kk-20261214T143927Z-all \
        --out evidence/spark_ui/untuned_rebuild_hash_distribution.json

Every job writes a Spark event log (spark-defaults.conf turns them on), the
same file the history server (http://localhost:18080) draws its pages from.
This reads it directly and keeps, for every stage: tasks, wall time, the
spread of task times (median and slowest, the skew signal), input, shuffle
written and read, and spill. The ADRs and runtime_report.md quote these files,
so every "why it was slow" claim points at a stage the reader can open in
the history server too. Plain Python: no Spark session needed.
"""

import argparse
import io
import json
import statistics
import sys
from pathlib import Path

import zstandard

import settings

EVENT_LOG_DIR = Path(settings.SPARK_EVENT_LOG_DIR)
WORK_ROOT = Path(settings.WORK_ROOT)
STAGE_NAME_CHARS = 60           # stage names are cut to this length
SLOWEST_STAGES_PRINTED = 5      # the console shows this many; the JSON has all


def events_in(log_dir):
    """
    Every event of one application, in order. Spark 4 writes rolling,
    zstd-compressed files (events_1_<app>.zstd, events_2_...) in a folder per
    application. A log cut short by a killed job ends mid-stream; the events
    before the cut are still returned.
    """
    files = sorted(log_dir.glob("events_*"),
                   key=lambda path: int(path.name.split("_")[1]))
    for path in files:
        with open(path, "rb") as raw:
            stream = (zstandard.ZstdDecompressor().stream_reader(raw)
                      if path.suffix == ".zstd" else raw)
            text = io.TextIOWrapper(stream, encoding="utf-8")
            try:
                for line in text:
                    yield json.loads(line)
            except (zstandard.ZstdError, json.JSONDecodeError) as error:
                # Expected for a job that was killed mid-write; said out loud
                # so a cut-short log is never mistaken for a complete one.
                print(f"warning: {path.name} ends early ({type(error).__name__}); "
                      f"events after that point are missing", file=sys.stderr)
                return


def find_log(app_name):
    """The event-log folder whose application name matches (folders are named by app id)."""
    for log_dir in sorted(EVENT_LOG_DIR.glob("eventlog_v2_*")):
        for event in events_in(log_dir):
            if event.get("Event") == "SparkListenerApplicationStart":
                if event.get("App Name") == app_name:
                    return log_dir
                break
    raise FileNotFoundError(f"no event log for application {app_name!r} in {EVENT_LOG_DIR}")


def metric(task_metrics, *keys):
    value = task_metrics
    for key in keys:
        value = (value or {}).get(key, 0)
    return value or 0


def summarize(path):
    """Stage-level summary built from task-end and stage-completed events."""
    tasks, stages = {}, {}
    for event in events_in(path):
        kind = event.get("Event")
        if kind == "SparkListenerTaskEnd":
            info, task_metrics = event["Task Info"], event.get("Task Metrics") or {}
            tasks.setdefault(event["Stage ID"], []).append({
                "ms": info["Finish Time"] - info["Launch Time"],
                "input": metric(task_metrics, "Input Metrics", "Bytes Read"),
                "shuffle_write": metric(task_metrics, "Shuffle Write Metrics",
                                        "Shuffle Bytes Written"),
                "shuffle_read": metric(task_metrics, "Shuffle Read Metrics",
                                       "Remote Bytes Read")
                + metric(task_metrics, "Shuffle Read Metrics", "Local Bytes Read"),
                "spill": metric(task_metrics, "Disk Bytes Spilled")})
        elif kind == "SparkListenerStageCompleted":
            info = event["Stage Info"]
            stages[info["Stage ID"]] = {
                "name": info["Stage Name"][:STAGE_NAME_CHARS],
                "wall_ms": (info.get("Completion Time", 0) or 0)
                - (info.get("Submission Time", 0) or 0)}
    report = []
    for stage_id in sorted(stages):
        stage_tasks = tasks.get(stage_id, [])
        if not stage_tasks:
            continue
        times = sorted(task["ms"] for task in stage_tasks)
        median_ms = statistics.median(times)
        slowest_ms = times[-1]
        report.append({
            "stage_id": stage_id, **stages[stage_id], "tasks": len(times),
            "median_task_ms": round(median_ms),
            "slowest_task_ms": slowest_ms,
            # max(..., 1) keeps the ratio defined when every task took 0 ms
            "slowest_over_median": round(slowest_ms / max(median_ms, 1), 1),
            "input_mib": total_mib(stage_tasks, "input"),
            "shuffle_write_mib": total_mib(stage_tasks, "shuffle_write"),
            "shuffle_read_mib": total_mib(stage_tasks, "shuffle_read"),
            "spill_mib": total_mib(stage_tasks, "spill")})
    return report


def total_mib(stage_tasks, field):
    """Sum of one byte counter over a stage's tasks, in MiB."""
    return round(sum(task[field] for task in stage_tasks) / settings.BYTES_PER_MIB, 1)


def main():
    parser = argparse.ArgumentParser(description="Summarise a Spark event log per stage.")
    parser.add_argument("--app-name", required=True, help="e.g. kk-20261214T143927Z-all")
    parser.add_argument("--out", required=True, help="path under the repository")
    args = parser.parse_args()
    path = find_log(args.app_name)
    report = {"app_name": args.app_name, "event_log": path.name, "stages": summarize(path)}
    out = WORK_ROOT / args.out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    slowest = sorted(report["stages"], key=lambda stage: -stage["wall_ms"])
    for stage in slowest[:SLOWEST_STAGES_PRINTED]:
        print(json.dumps(stage))


if __name__ == "__main__":
    main()
