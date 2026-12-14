"""
measure_baseline.py -- run a promotion-report script on the 2 GB "laptop" and
record how it ends: exit code, wall time and peak memory.

Runs inside the bundle's `pandas` service (2 CPUs, 2 GB, no swap):

    docker compose --profile baseline run --rm --entrypoint python pandas \
        /home/jovyan/work/baseline/measure_baseline.py --dataset dev

    # the streaming single-machine alternative instead of Adwoa's script
    docker compose --profile baseline run --rm --entrypoint python pandas \
        /home/jovyan/work/baseline/measure_baseline.py --dataset history --script streaming

Peak memory is read from the container's own cgroup (memory.peak), which is
the figure the kernel compares with the 2 GB limit. Exit code 137 means the
kernel killed the script for running out of memory. One JSON file per run is
written to evidence/baseline/.
"""

import argparse
import datetime as dt
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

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


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Time a promotion report on the 2 GB laptop.")
    parser.add_argument("--dataset", required=True,
                        help="folder under /home/jovyan/data, e.g. dev, history, scale_0.20")
    parser.add_argument("--script", choices=sorted(SCRIPTS), default="analyst")
    return parser.parse_args(argv)


def main():
    args = parse_args()
    data = DATA_ROOT / args.dataset
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_csv = str(EVIDENCE_DIR / f"{stamp}_{args.script}_{args.dataset}_report.csv")
    command = [sys.executable, SCRIPTS[args.script], "--data", str(data), "--out", out_csv]
    started = time.perf_counter()
    # The streaming script imports the pipeline's own settings and file lists.
    child_env = {**os.environ, "PYTHONPATH": JOBS_DIR}
    completed = subprocess.run(command, capture_output=True, text=True, env=child_env)
    seconds = time.perf_counter() - started
    result = {
        "measured_at": stamp,
        "script": args.script,
        "dataset": args.dataset,
        "dataset_size": dataset_size(data),
        "exit_code": completed.returncode,
        "killed_out_of_memory": completed.returncode in OOM_KILLED_EXIT_CODES,
        "wall_seconds": round(seconds, 1),
        "peak_memory_mib": as_mib(read_first(CGROUP_PEAK_FILES)),
        "memory_limit_mib": as_mib(read_first(CGROUP_LIMIT_FILES)),
        "cpus_visible": os.cpu_count(),
        "python": platform.python_version(),
        "os": platform.platform(),
        "stdout_tail": completed.stdout[-2000:],
        "stderr_tail": completed.stderr[-2000:],
    }
    if completed.returncode == 0 and Path(out_csv).exists():
        result["report_rows"] = sum(1 for _ in open(out_csv, encoding="utf-8")) - 1
    out_json = EVIDENCE_DIR / f"{stamp}_{args.script}_{args.dataset}.json"
    out_json.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps({key: result[key] for key in
                      ("script", "dataset", "exit_code", "killed_out_of_memory",
                       "wall_seconds", "peak_memory_mib")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
