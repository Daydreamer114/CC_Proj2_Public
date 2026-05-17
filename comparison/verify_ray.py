"""C-2 verification of Member B's Ray deliverable.

Because this workstation runs Python 3.13 and Ray currently ships no wheel
for 3.13, C re-executes verification *without* re-running Ray itself.
Verification covers four points:

1. Dataset identity: SHA256 of the shared dataset matches the SHA256 that
   Member B documented for the S3-sourced CSV.
2. Output integrity: SHA256 of B's anomaly_devices_s3.txt matches the
   SHA256 B published in ray/README.md.
3. Output schema and self-consistency: file has the required header
   (device_id, building, reason), every reason token is one of the three
   project-specified reasons, and the row count matches B's run log.
4. Parallel evidence: B's run log contains evidence of multiple Ray remote
   tasks executed by multiple worker PIDs.
"""

from __future__ import annotations

import csv
import hashlib
import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATASET = PROJECT_ROOT / "data" / "Comp3006J MiniProject 2 Dataset.csv"
RAY_OUTPUT = PROJECT_ROOT / "ray" / "output" / "anomaly_devices_s3.txt"
RAY_LOG = PROJECT_ROOT / "ray" / "output" / "ray_run_log_s3_cache.txt"

EXPECTED_DATASET_SHA256 = "81F4514EAE5C93F6EC540A5CC7E3D8E04182A2F3741484DBC4F8F4F56624B882"
EXPECTED_OUTPUT_SHA256 = "6AF66392FFD16F5EB57F9E2BCC8EE8C2273AFB3E2A800511BB972C56874D18AD"
ALLOWED_REASONS = {"low battery", "repeated errors", "repeated high temperature"}


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest().upper()


def check(label: str, ok: bool, detail: str = "") -> bool:
    tag = "OK  " if ok else "FAIL"
    suffix = f" -- {detail}" if detail else ""
    print(f"  [{tag}] {label}{suffix}")
    return ok


def main() -> int:
    print(f"Dataset    : {DATASET}")
    print(f"Ray output : {RAY_OUTPUT}")
    print(f"Ray log    : {RAY_LOG}")
    print()

    all_ok = True

    print(">>> 1) Dataset SHA256 (project shared dataset == B's S3 cache)")
    ds_sha = sha256_of(DATASET)
    all_ok &= check(
        "dataset SHA256 matches B's documented S3 SHA256",
        ds_sha == EXPECTED_DATASET_SHA256,
        f"observed={ds_sha}",
    )
    print()

    print(">>> 2) Ray output SHA256 (B's anomaly_devices_s3.txt == documented hash)")
    out_sha = sha256_of(RAY_OUTPUT)
    all_ok &= check(
        "anomaly_devices_s3.txt SHA256 matches B's published hash",
        out_sha == EXPECTED_OUTPUT_SHA256,
        f"observed={out_sha}",
    )
    print()

    print(">>> 3) Output schema and content sanity")
    with RAY_OUTPUT.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        header_ok = reader.fieldnames == ["device_id", "building", "reason"]
        rows = list(reader)

    all_ok &= check(
        "header is exactly [device_id, building, reason]",
        header_ok,
        f"got {reader.fieldnames}",
    )

    bad_reason_rows = []
    bad_id_rows = []
    bad_building_rows = []
    for row in rows:
        for token in row["reason"].split("; "):
            if token not in ALLOWED_REASONS:
                bad_reason_rows.append((row["device_id"], token))
                break
        if not re.fullmatch(r"D\d{3,5}", row["device_id"] or ""):
            bad_id_rows.append(row["device_id"])
        if not row["building"]:
            bad_building_rows.append(row["device_id"])

    all_ok &= check(
        "every reason token is in the project-specified set",
        not bad_reason_rows,
        f"violations: {bad_reason_rows[:5]}" if bad_reason_rows else "",
    )
    all_ok &= check(
        "every device_id matches D\\d+ pattern",
        not bad_id_rows,
        f"violations: {bad_id_rows[:5]}" if bad_id_rows else "",
    )
    all_ok &= check(
        "every row has a building label",
        not bad_building_rows,
        f"empty building for: {bad_building_rows[:5]}" if bad_building_rows else "",
    )

    log_text = RAY_LOG.read_text(encoding="utf-8", errors="replace")
    abnormal_in_log = re.search(r"Abnormal devices found:\s*(\d+)", log_text)
    log_count = int(abnormal_in_log.group(1)) if abnormal_in_log else -1
    all_ok &= check(
        "row count in output matches the count printed in B's run log",
        log_count == len(rows),
        f"output rows={len(rows)}, log says {log_count}",
    )
    print()

    print(">>> 4) Parallel-execution evidence in B's run log")
    dispatched_match = re.search(r"Dispatched Ray tasks:\s*(\d+)", log_text)
    dispatched = int(dispatched_match.group(1)) if dispatched_match else 0
    pid_lines = re.findall(r"Worker PID (\d+) processed chunk (\d+):\s*(\d+) rows,\s*(\d+) devices", log_text)
    distinct_pids = {pid for pid, _c, _r, _d in pid_lines}
    elapsed_match = re.search(r"Elapsed seconds:\s*([\d.]+)", log_text)
    elapsed = float(elapsed_match.group(1)) if elapsed_match else -1.0

    all_ok &= check(
        "log declares >= 2 dispatched Ray tasks",
        dispatched >= 2,
        f"dispatched={dispatched}",
    )
    all_ok &= check(
        "log shows >= 2 distinct worker PIDs (i.e. real parallelism)",
        len(distinct_pids) >= 2,
        f"distinct PIDs={sorted(distinct_pids)}",
    )
    all_ok &= check(
        "log records elapsed seconds for the run",
        elapsed > 0,
        f"elapsed={elapsed}s",
    )
    print()

    print("Summary:")
    print(f"  abnormal devices in B's output : {len(rows)}")
    print(f"  dispatched Ray tasks (from log): {dispatched}")
    print(f"  distinct worker PIDs           : {len(distinct_pids)}  ({sorted(distinct_pids)})")
    print(f"  Ray elapsed seconds (from log) : {elapsed}")
    print()

    if all_ok:
        print("RESULT: Ray deliverable verified -- output, schema and parallel evidence all consistent.")
        return 0
    print("RESULT: At least one Ray verification check failed.")
    return 2


if __name__ == "__main__":
    sys.exit(main())
