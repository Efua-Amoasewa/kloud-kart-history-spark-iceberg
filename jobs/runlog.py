"""
runlog.py -- how every job records what it did.

Each job run writes two files to evidence/run_logs/:
    <run_id>.log   everything the job printed, with timestamps
    <run_id>.json  status, each stage's timing and counts, errors, and the
                   machine and software it ran on

A stage that fails is recorded with its error and re-raised with its name
attached, so neither the log nor the console can hide where a run stopped.
"""

import datetime as dt
import json
import logging
import os
import platform
import subprocess
import sys
import time
import traceback
from pathlib import Path

import pyspark

import settings


CGROUP_CPU_MAX = "/sys/fs/cgroup/cpu.max"
# The repository is mounted from the host, so git sees another owner;
# safe.directory lets it read the repository anyway (read-only commands).
# core.autocrlf=input matches the host's setting, so a file saved with
# Windows line endings does not count as a change to the code.
GIT_COMMAND = ["git", "-c", "safe.directory=*", "-c", "core.autocrlf=input",
               "-C", settings.WORK_ROOT]


class StageError(RuntimeError):
    """A stage failed; the message starts with the stage's name."""


def utc_now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def new_run_id(label):
    """Sortable, unique per second: 20261214T151500Z-all."""
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-{label}"


def cpu_model():
    """The CPU model as Linux reports it inside the container."""
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as cpuinfo:
            for line in cpuinfo:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def container_cpu_quota():
    """CPUs the container may use (cgroup v2 cpu.max), e.g. 4.0; None if not limited."""
    try:
        quota, period = Path(CGROUP_CPU_MAX).read_text(encoding="utf-8").split()
    except (OSError, ValueError):
        return None
    if quota == "max":
        return None
    return round(int(quota) / int(period), 2)


def git_state():
    """
    The commit the code ran from, and whether jobs/ differed from it (an
    uncommitted change). Both None if git cannot be run.
    """
    try:
        commit = subprocess.run(GIT_COMMAND + ["rev-parse", "HEAD"], capture_output=True,
                                text=True, check=True).stdout.strip()
        changed = subprocess.run(GIT_COMMAND + ["status", "--porcelain", "--", "jobs"],
                                 capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return {"git_commit": None, "jobs_changed_since_commit": None}
    return {"git_commit": commit, "jobs_changed_since_commit": bool(changed)}


def environment():
    """
    Machine and software facts recorded with every run's timings.

    cpus_visible is what the operating system reports (the host's logical
    CPUs); container_cpu_quota is the limit the container actually runs
    under. The settings_* values are settings.py's; a job that overrides
    Spark settings records its overrides next to this block.
    """
    return {
        "python": platform.python_version(),
        "pyspark": pyspark.__version__,
        "os": platform.platform(),
        "cpu_model": cpu_model(),
        "cpus_visible": os.cpu_count(),
        "container_cpu_quota": container_cpu_quota(),
        "spark_master": settings.SPARK_MASTER,
        "settings_shuffle_partitions": settings.SHUFFLE_PARTITIONS,
        "settings_adaptive_execution": settings.ADAPTIVE_EXECUTION,
        **git_state(),
    }


class RunLog:
    """Collects stage results and rewrites the JSON file after every stage."""

    def __init__(self, run_id, details, log_dir=settings.RUN_LOG_DIR, quiet=False):
        log_dir = Path(log_dir)
        log_dir.mkdir(parents=True, exist_ok=True)
        self.json_path = log_dir / f"{run_id}.json"
        self.logger = configure_logging(log_dir / f"{run_id}.log", quiet, run_id)
        self.record = {"run_id": run_id, "command": " ".join(sys.argv),
                       "cohort": settings.COHORT, **details,
                       "started_at": utc_now(), "finished_at": None, "status": "running",
                       "environment": environment(), "stages": []}
        self.save()

    def add_stage(self, name, seconds, counts, status, error=None):
        entry = {"stage": name, "seconds": round(seconds, 1), "status": status,
                 "counts": counts}
        if error:
            entry["error"] = error
        self.record["stages"].append(entry)
        self.save()

    def record_spark_settings(self, spark, keys):
        """The values the running session actually uses (overrides included)."""
        self.record["spark_settings_effective"] = {key: spark.conf.get(key) for key in keys}
        self.save()

    def finish(self, status):
        self.record["status"] = status
        self.record["finished_at"] = utc_now()
        self.save()

    def total_seconds(self):
        return sum(stage["seconds"] for stage in self.record["stages"])

    def save(self):
        self.json_path.write_text(json.dumps(self.record, indent=2, default=str),
                                  encoding="utf-8")


def configure_logging(log_path, quiet, run_id):
    """Log to the run's .log file always, and to the console unless quiet."""
    handlers = [logging.FileHandler(log_path, encoding="utf-8")]
    if not quiet:
        handlers.append(logging.StreamHandler(sys.stdout))
    logging.basicConfig(level=logging.INFO, handlers=handlers, force=True,
                        format="%(asctime)s %(levelname)s %(message)s")
    return logging.getLogger(run_id)


def run_stage(run_log, name, function, *args):
    """
    Run one stage: time it, log its counts, and on failure record the error
    and re-raise it with the stage's name attached. Returns the stage's result.

    A stage may return a dict of counts, or a (value, counts) tuple when the
    next stage needs the value.
    """
    logger = run_log.logger
    logger.info("stage %s: started", name)
    started = time.perf_counter()
    try:
        result = function(*args)
    except Exception as error:
        seconds = time.perf_counter() - started
        run_log.add_stage(name, seconds, {}, "failed",
                          error=f"{type(error).__name__}: {error}")
        logger.error("stage %s: FAILED after %.1fs\n%s", name, seconds, traceback.format_exc())
        raise StageError(f"stage '{name}' failed: {error}") from error
    seconds = time.perf_counter() - started
    counts = result[1] if isinstance(result, tuple) else result
    if not isinstance(counts, dict):
        counts = {}   # the stage returned a value (a session, a path), not counts
    run_log.add_stage(name, seconds, counts, "ok")
    logger.info("stage %s: ok in %.1fs %s", name, seconds, counts or "")
    return result
