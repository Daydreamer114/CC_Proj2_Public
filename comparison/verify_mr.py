"""C-1 verification: run all 3 MapReduce jobs end-to-end, time them, and
diff the results against Member A's reference outputs.

Pipeline simulated:  csv  ->  mapper.py  ->  external sort  ->  reducer.py

Each MR job is run REPEATS times so we can report mean / min wall-clock time.
"""

from __future__ import annotations

import csv
import io
import statistics
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_FILE = PROJECT_ROOT / "data" / "Comp3006J MiniProject 2 Dataset.csv"
MR_DIR = PROJECT_ROOT / "mapreduce"
MR_OUTPUT_DIR = MR_DIR / "output"
C_OUTPUT_DIR = PROJECT_ROOT / "comparison" / "c_runs"
C_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

REPEATS = 3

JOBS = [
    {
        "name": "Job1_sensor_count",
        "script": MR_DIR / "output1_sensor_count.py",
        "reference": MR_OUTPUT_DIR / "output1_sensor_event_count.txt",
        "ref_header": ["sensor_type", "count"],
        "raw_output": C_OUTPUT_DIR / "c_run_output1_sensor_count.tsv",
        "csv_output": C_OUTPUT_DIR / "c_run_output1_sensor_count.csv",
    },
    {
        "name": "Job2_building_alert",
        "script": MR_DIR / "output2_building_alert.py",
        "reference": MR_OUTPUT_DIR / "output2_building_alert.txt",
        "ref_header": ["building", "status", "count"],
        "raw_output": C_OUTPUT_DIR / "c_run_output2_building_alert.tsv",
        "csv_output": C_OUTPUT_DIR / "c_run_output2_building_alert.csv",
    },
    {
        "name": "Job3_top_devices",
        "script": MR_DIR / "output3_top_devices.py",
        "reference": MR_OUTPUT_DIR / "output3_top_devices.txt",
        "ref_header": ["device_id", "count"],
        "raw_output": C_OUTPUT_DIR / "c_run_output3_top_devices.tsv",
        "csv_output": C_OUTPUT_DIR / "c_run_output3_top_devices.csv",
    },
]


def run_pipeline(script: Path, raw_data: bytes) -> tuple[bytes, float]:
    """Run mapper | python_sort | reducer and return (stdout_bytes, elapsed_s)."""
    start = time.perf_counter()
    mapper = subprocess.run(
        [sys.executable, str(script), "--mapper"],
        input=raw_data,
        capture_output=True,
        check=True,
    )
    sorted_lines = b"\n".join(sorted(mapper.stdout.splitlines())) + b"\n"
    reducer = subprocess.run(
        [sys.executable, str(script), "--reducer"],
        input=sorted_lines,
        capture_output=True,
        check=True,
    )
    elapsed = time.perf_counter() - start
    return reducer.stdout, elapsed


def parse_tsv_output(stdout: bytes, header: list[str]) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for line in stdout.decode("utf-8").splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) != len(header):
            raise ValueError(f"unexpected reducer line: {line!r}")
        rows.append(dict(zip(header, parts)))
    return rows


def load_reference_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        return [dict(row) for row in reader]


def diff_rows(c_rows: list[dict[str, str]], ref_rows: list[dict[str, str]], job_name: str) -> bool:
    """Compare by key=tuple(all-but-count), value=count. Order-insensitive."""
    def to_dict(rows: list[dict[str, str]]) -> dict[tuple, int]:
        out: dict[tuple, int] = {}
        for r in rows:
            key = tuple(v for k, v in r.items() if k != "count")
            out[key] = int(r["count"])
        return out

    c_map = to_dict(c_rows)
    ref_map = to_dict(ref_rows)

    if c_map == ref_map:
        print(f"  [OK] {job_name}: {len(c_map)} keys, all counts match.")
        return True

    print(f"  [DIFF] {job_name}: mismatch detected.")
    only_c = set(c_map) - set(ref_map)
    only_ref = set(ref_map) - set(c_map)
    val_diffs = {k: (c_map[k], ref_map[k]) for k in c_map.keys() & ref_map.keys() if c_map[k] != ref_map[k]}
    if only_c:
        print(f"    keys only in C run: {sorted(only_c)}")
    if only_ref:
        print(f"    keys only in reference: {sorted(only_ref)}")
    if val_diffs:
        print(f"    value diffs: {val_diffs}")
    return False


def write_csv(path: Path, header: list[str], rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    print(f"Project root : {PROJECT_ROOT}")
    print(f"Dataset      : {DATA_FILE}")
    print(f"Repeats per job: {REPEATS}")
    if not DATA_FILE.exists():
        sys.exit(f"Dataset missing at {DATA_FILE}")

    raw_data = DATA_FILE.read_bytes()
    print(f"Dataset size : {len(raw_data):,} bytes ({len(raw_data.splitlines()) - 1:,} records)")
    print()

    summary_path = PROJECT_ROOT / "comparison" / "mr_runtime.csv"
    with summary_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["job", "run_index", "elapsed_seconds", "stdout_bytes"])

        all_pass = True
        for job in JOBS:
            print(f">>> {job['name']}")
            elapsed_list: list[float] = []
            last_stdout = b""
            for i in range(1, REPEATS + 1):
                stdout, elapsed = run_pipeline(job["script"], raw_data)
                writer.writerow([job["name"], i, f"{elapsed:.4f}", len(stdout)])
                elapsed_list.append(elapsed)
                last_stdout = stdout
                print(f"  run {i}: {elapsed:.3f} s, {len(stdout)} bytes stdout")

            job["raw_output"].write_bytes(last_stdout)

            rows = parse_tsv_output(last_stdout, job["ref_header"])
            write_csv(job["csv_output"], job["ref_header"], rows)

            ref_rows = load_reference_csv(job["reference"])
            ok = diff_rows(rows, ref_rows, job["name"])
            all_pass = all_pass and ok

            mean = statistics.mean(elapsed_list)
            mn = min(elapsed_list)
            mx = max(elapsed_list)
            print(f"  timing: mean={mean:.3f}s  min={mn:.3f}s  max={mx:.3f}s")
            print()

    print(f"Per-run timings written to: {summary_path}")
    if all_pass:
        print("RESULT: All 3 MR jobs reproduce Member A's reference outputs exactly.")
    else:
        print("RESULT: Mismatch found. See messages above.")
        sys.exit(2)


if __name__ == "__main__":
    main()
