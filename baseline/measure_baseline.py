"""
measure_baseline.py -- run a promotion-report script on the 2 GB "laptop" and
record how it ends: exit code, wall time and peak memory.

Runs inside the bundle's `pandas` service (2 CPUs, 2 GB, no swap):

    docker compose --profile baseline run --rm --entrypoint python pandas \
        /home/jovyan/work/baseline/measure_baseline.py --dataset dev

    # the streaming single-machine alternative instead of Adwoa's script
    docker compose --profile baseline run --rm --entrypoint python pandas \
        /home/jovyan/work/baseline/measure_baseline.py --dataset history --script streaming

Two memory figures are recorded:
  * peak_memory_mib: the container cgroup's memory.peak. It includes the
    kernel's file cache, which is reclaimed under pressure, so a script that
    reads a lot of data shows close to 2 GB here without being in danger.
  * process_peak_rss_mib: the script's own peak resident memory
    (getrusage of the child), the memory it actually needs.
Being killed is the decisive signal either way: exit code 137 (or -9 seen
from Python) means the kernel killed the script for running out of memory.
One JSON file per run is written to evidence/baseline/, with the child's full
stderr beside it when it fails. This program's own exit code is 0 when the
measurement worked (the script finished, or was killed for memory, which is
the result being measured) and the script's exit code for any other crash.
"""

import argparse
import datetime as dt
import json
import os
import platform
import resource
import subprocess
import sys
import time
from pathlib import Path

import pandas
import pyarrow

# The same folders as jobs/settings.py. This launcher runs in the bundle's
# pandas container without the jobs folder on its import path; it hands that
# path to the streaming script, which imports settings itself.
DATA_ROOT = Path("/home/jovyan/data")
EVIDENCE_DIR = Path("/home/jovyan/work/evidence/baseline")
JOBS_DIR = "/home/jovyan/work/jobs"
SCRIPTS = {
    # Adwoa's script, exactly as given (mounted read-only by the bundle).
    "analyst": "/home/jovyan/baseline/analyst_promo_report.py",
    # The single-machine alternative from this repository.
    "streaming": "/home/jovyan/work/baseline/streaming_promo_report.py",
}
CGROUP_PEAK_FILES = ("/sys/fs/cgroup/memory.peak",                    # cgroup v2
                     "/sys/fs/cgroup/memory/memory.max_usage_in_bytes")  # cgroup v1
CGROUP_LIMIT_FILES = ("/sys/fs/cgroup/memory.max",
                      "/sys/fs/cgroup/memory/memory.limit_in_bytes")
OOM_KILLED_EXIT_CODES = (137, -9)   # 128 + SIGKILL from the shell, or -SIGKILL from Python
OUTPUT_TAIL_CHARS = 2000        # last characters of stdout/stderr kept in the JSON
KIB_PER_MIB = 1024              # getrusage reports ru_maxrss in KiB on Linux
BYTES_PER_MIB = 1024 * 1024


def read_first(paths):
    """The first readable cgroup file's value, or None."""
    for path in paths:
        try:
            return Path(path).read_text(encoding="utf-8").strip()
        except OSError:
            continue
    return None


def as_mib(raw_value):
    if raw_value is None or not raw_value.isdigit():
        return None
    return round(int(raw_value) / BYTES_PER_MIB, 1)


def dataset_size(folder):
    files = [path for path in folder.rglob("*") if path.is_file()]
    return {"files": len(files), "bytes": sum(path.stat().st_size for path in files)}


def cpu_model():
    """CPU model from /proc/cpuinfo (Linux, inside the container)."""
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as cpuinfo:
            for line in cpuinfo:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def count_data_rows(csv_path):
    """Rows in a CSV report, not counting its header line."""
    with open(csv_path, encoding="utf-8") as report:
        return sum(1 for _ in report) - 1


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Time a promotion report on the 2 GB laptop.")
    parser.add_argument("--dataset", required=True,
                        help="folder under /home/jovyan/data, e.g. dev, history, scale_0.20")
    parser.add_argument("--script", choices=sorted(SCRIPTS), default="analyst")
    parser.add_argument("--chunk-days", type=int,
                        help="streaming script only: days of events per chunk")
    return parser.parse_args(argv)


def main():
    args = parse_args()
    data = DATA_ROOT / args.dataset
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_csv = str(EVIDENCE_DIR / f"{stamp}_{args.script}_{args.dataset}_report.csv")
    command = [sys.executable, SCRIPTS[args.script], "--data", str(data), "--out", out_csv]
    if args.chunk_days is not None:
        command += ["--chunk-days", str(args.chunk_days)]
    started = time.perf_counter()
    # The streaming script imports the pipeline's own settings and file lists.
    child_env = {**os.environ, "PYTHONPATH": JOBS_DIR}
    completed = subprocess.run(command, capture_output=True, text=True, env=child_env)
    seconds = time.perf_counter() - started
    result = {
        "measured_at": stamp,
        "script": args.script,
        "dataset": args.dataset,
        "chunk_days": args.chunk_days,
        "dataset_size": dataset_size(data),
        "exit_code": completed.returncode,
        "killed_out_of_memory": completed.returncode in OOM_KILLED_EXIT_CODES,
        "wall_seconds": round(seconds, 1),
        "peak_memory_mib": as_mib(read_first(CGROUP_PEAK_FILES)),
        "process_peak_rss_mib": round(
            resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / KIB_PER_MIB, 1),
        "memory_limit_mib": as_mib(read_first(CGROUP_LIMIT_FILES)),
        "cpus_visible": os.cpu_count(),
        "cpu_model": cpu_model(),
        "python": platform.python_version(),
        "pandas": pandas.__version__,
        "pyarrow": pyarrow.__version__,
        "os": platform.platform(),
        "stdout_tail": completed.stdout[-OUTPUT_TAIL_CHARS:],
        "stderr_tail": completed.stderr[-OUTPUT_TAIL_CHARS:],
    }
    if completed.returncode == 0 and Path(out_csv).exists():
        result["report_rows"] = count_data_rows(out_csv)
    if completed.returncode != 0:
        full_stderr = EVIDENCE_DIR / f"{stamp}_{args.script}_{args.dataset}.stderr.txt"
        full_stderr.write_text(completed.stderr, encoding="utf-8")
        result["stderr_file"] = full_stderr.name
    out_json = EVIDENCE_DIR / f"{stamp}_{args.script}_{args.dataset}.json"
    out_json.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps({key: result[key] for key in
                      ("script", "dataset", "exit_code", "killed_out_of_memory",
                       "wall_seconds", "peak_memory_mib", "process_peak_rss_mib")}))
    if completed.returncode == 0 or result["killed_out_of_memory"]:
        return 0
    return completed.returncode


if __name__ == "__main__":
    sys.exit(main())
