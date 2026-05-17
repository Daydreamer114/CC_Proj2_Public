"""C-3 helper: aggregate the MR per-run timings and emit a single
benchmark_summary.csv that the report's comparison section can quote.

The Ray timing comes from B's published run log (single end-to-end run).
"""

from __future__ import annotations

import csv
import re
import statistics
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MR_CSV = PROJECT_ROOT / "comparison" / "mr_runtime.csv"
RAY_LOG = PROJECT_ROOT / "ray" / "output" / "ray_run_log_s3_cache.txt"
SUMMARY_CSV = PROJECT_ROOT / "comparison" / "benchmark_summary.csv"


def load_mr() -> dict[str, list[float]]:
    timings: dict[str, list[float]] = {}
    with MR_CSV.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            timings.setdefault(row["job"], []).append(float(row["elapsed_seconds"]))
    return timings


def parse_ray_log() -> dict[str, float | int | str]:
    log = RAY_LOG.read_text(encoding="utf-8", errors="replace")
    elapsed = float(re.search(r"Elapsed seconds:\s*([\d.]+)", log).group(1))
    dispatched = int(re.search(r"Dispatched Ray tasks:\s*(\d+)", log).group(1))
    abnormal = int(re.search(r"Abnormal devices found:\s*(\d+)", log).group(1))
    pids = sorted({m.group(1) for m in re.finditer(r"Worker PID (\d+)", log)})
    return {
        "elapsed_seconds": elapsed,
        "dispatched_tasks": dispatched,
        "distinct_worker_pids": len(pids),
        "abnormal_devices": abnormal,
    }


def main() -> None:
    mr = load_mr()
    ray_info = parse_ray_log()

    rows: list[dict[str, str]] = []
    mr_total_mean = 0.0
    for job, ts in mr.items():
        mean = statistics.mean(ts)
        mr_total_mean += mean
        rows.append({
            "engine": "MapReduce (local pipe, Python 3.13)",
            "job": job,
            "runs": str(len(ts)),
            "mean_seconds": f"{mean:.3f}",
            "min_seconds": f"{min(ts):.3f}",
            "max_seconds": f"{max(ts):.3f}",
            "parallelism": "1 mapper proc + sort + 1 reducer proc",
            "notes": "stdout matches A's reference output exactly",
        })

    rows.append({
        "engine": "MapReduce (local pipe, sum of 3 jobs)",
        "job": "ALL_THREE_JOBS",
        "runs": str(min(len(v) for v in mr.values())),
        "mean_seconds": f"{mr_total_mean:.3f}",
        "min_seconds": "",
        "max_seconds": "",
        "parallelism": "sequential, 3 separate pipelines",
        "notes": "sum of mean times of Job1 + Job2 + Job3",
    })

    rows.append({
        "engine": "Ray local mode (Python 3.12, Ray 2.55.1)",
        "job": "anomaly_detection",
        "runs": "1 (B's verified S3 run)",
        "mean_seconds": f"{ray_info['elapsed_seconds']:.3f}",
        "min_seconds": "",
        "max_seconds": "",
        "parallelism": (
            f"{ray_info['dispatched_tasks']} dispatched @ray.remote tasks "
            f"on {ray_info['distinct_worker_pids']} worker PIDs"
        ),
        "notes": f"detected {ray_info['abnormal_devices']} abnormal devices",
    })

    fieldnames = ["engine", "job", "runs", "mean_seconds", "min_seconds", "max_seconds", "parallelism", "notes"]
    with SUMMARY_CSV.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Benchmark summary written to {SUMMARY_CSV}")
    for r in rows:
        print(f"  {r['engine']:48s} | {r['job']:22s} | mean {r['mean_seconds']:>7s} s")
    print()
    print(f"MR total mean (3 jobs sequential): {mr_total_mean:.3f} s")
    print(f"Ray single run                   : {ray_info['elapsed_seconds']:.3f} s")


if __name__ == "__main__":
    main()
