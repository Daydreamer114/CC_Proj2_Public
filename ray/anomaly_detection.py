"""Ray-based abnormal device detection for MiniProject 2.

The detector follows the project specification:
- battery_level < 20
- status = ERROR in at least 3 records
- temperature value > 32 in at least 3 records

The CSV is split into chunks and each chunk is analysed by a Ray remote task.
Partial per-device counts are then merged into one final abnormal-device list.
"""

from __future__ import annotations

import argparse
import csv
import io
import math
import os
import subprocess
import time
from collections import defaultdict
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pandas as pd
import ray


DEFAULT_INPUT = Path("data") / "Comp3006J MiniProject 2 Dataset.csv"
DEFAULT_OUTPUT = Path("ray") / "output" / "anomaly_devices.txt"

LOW_BATTERY_THRESHOLD = 20
REPEATED_ERROR_THRESHOLD = 3
HIGH_TEMPERATURE_THRESHOLD = 32.0
REPEATED_HIGH_TEMPERATURE_THRESHOLD = 3

REASON_ORDER = (
    "low battery",
    "repeated errors",
    "repeated high temperature",
)


@ray.remote
def analyse_chunk(chunk_id: int, records: list[dict[str, Any]]) -> dict[str, Any]:
    """Analyse one CSV chunk and return partial device-level statistics."""
    device_stats: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "building": "",
            "low_battery": False,
            "error_count": 0,
            "high_temperature_count": 0,
            "record_count": 0,
        }
    )

    for row in records:
        device_id = str(row.get("device_id", "")).strip()
        if not device_id:
            continue

        stats = device_stats[device_id]
        stats["record_count"] += 1
        if not stats["building"]:
            stats["building"] = str(row.get("building", "")).strip()

        battery_level = _safe_float(row.get("battery_level"))
        if battery_level is not None and battery_level < LOW_BATTERY_THRESHOLD:
            stats["low_battery"] = True

        if str(row.get("status", "")).strip().upper() == "ERROR":
            stats["error_count"] += 1

        if str(row.get("sensor_type", "")).strip().lower() == "temperature":
            value = _safe_float(row.get("value"))
            if value is not None and value > HIGH_TEMPERATURE_THRESHOLD:
                stats["high_temperature_count"] += 1

    return {
        "chunk_id": chunk_id,
        "rows": len(records),
        "devices": dict(device_stats),
        "worker_pid": os.getpid(),
    }


def _safe_float(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        if isinstance(value, float) and math.isnan(value):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Detect abnormal IoT devices with Ray remote tasks."
    )
    parser.add_argument(
        "--input",
        default=str(DEFAULT_INPUT),
        help=f"Input CSV path. Default: {DEFAULT_INPUT}",
    )
    parser.add_argument(
        "--output",
        default=str(DEFAULT_OUTPUT),
        help=f"Output path. Default: {DEFAULT_OUTPUT}",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=5000,
        help="Number of CSV rows sent to each Ray task.",
    )
    parser.add_argument(
        "--num-cpus",
        type=int,
        default=None,
        help="Optional CPU count for ray.init in local mode.",
    )
    parser.add_argument(
        "--ray-address",
        default=None,
        help="Optional Ray cluster address. Omit for local mode.",
    )
    return parser.parse_args()


def is_url(input_source: str) -> bool:
    parsed = urlparse(input_source)
    return parsed.scheme in {"http", "https"}


def download_url_to_buffer(input_source: str) -> io.BytesIO:
    """Download a remote CSV URL into memory for pandas chunked reading."""
    completed = subprocess.run(
        ["curl.exe", "--noproxy", "*", "-L", "-f", "-sS", "--retry", "3", input_source],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return io.BytesIO(completed.stdout)


def load_chunks(input_source: str, chunk_size: int) -> list[tuple[int, list[dict[str, Any]]]]:
    chunks: list[tuple[int, list[dict[str, Any]]]] = []
    csv_source: str | io.BytesIO
    csv_source = download_url_to_buffer(input_source) if is_url(input_source) else input_source

    for chunk_id, df in enumerate(pd.read_csv(csv_source, chunksize=chunk_size), start=1):
        chunks.append((chunk_id, df.to_dict(orient="records")))
    return chunks


def merge_partial_results(partials: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "building": "",
            "low_battery": False,
            "error_count": 0,
            "high_temperature_count": 0,
            "record_count": 0,
        }
    )

    for partial in partials:
        for device_id, stats in partial["devices"].items():
            target = merged[device_id]
            if not target["building"]:
                target["building"] = stats["building"]
            target["low_battery"] = target["low_battery"] or bool(stats["low_battery"])
            target["error_count"] += int(stats["error_count"])
            target["high_temperature_count"] += int(stats["high_temperature_count"])
            target["record_count"] += int(stats["record_count"])

    return dict(merged)


def build_anomaly_rows(merged: dict[str, dict[str, Any]]) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for device_id, stats in merged.items():
        reasons: list[str] = []
        if stats["low_battery"]:
            reasons.append("low battery")
        if stats["error_count"] >= REPEATED_ERROR_THRESHOLD:
            reasons.append("repeated errors")
        if stats["high_temperature_count"] >= REPEATED_HIGH_TEMPERATURE_THRESHOLD:
            reasons.append("repeated high temperature")

        if reasons:
            rows.append(
                {
                    "device_id": device_id,
                    "building": str(stats["building"]),
                    "reason": "; ".join(
                        reason for reason in REASON_ORDER if reason in reasons
                    ),
                }
            )

    rows.sort(key=lambda row: (row["device_id"], row["building"]))
    return rows


def write_output(output_path: Path, rows: list[dict[str, str]]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["device_id", "building", "reason"])
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    args = parse_args()
    input_source = args.input
    output_path = Path(args.output)

    if args.chunk_size <= 0:
        raise ValueError("--chunk-size must be a positive integer")
    if not is_url(input_source) and not Path(input_source).exists():
        raise FileNotFoundError(
            f"Input dataset not found: {input_source}. "
            "Use the shared relative path data/Comp3006J MiniProject 2 Dataset.csv "
            "or an http/https CSV URL."
        )

    start_time = time.perf_counter()
    ray.init(address=args.ray_address, num_cpus=args.num_cpus, ignore_reinit_error=True)
    try:
        chunks = load_chunks(input_source, args.chunk_size)
        print(
            f"Ray mode: {'cluster ' + args.ray_address if args.ray_address else 'local'}"
        )
        print(f"Input: {input_source}")
        print(f"Chunk size: {args.chunk_size}")
        print(f"Dispatched Ray tasks: {len(chunks)}")

        futures = [analyse_chunk.remote(chunk_id, records) for chunk_id, records in chunks]
        partials = ray.get(futures)

        for partial in sorted(partials, key=lambda item: item["chunk_id"]):
            print(
                "Worker PID {pid} processed chunk {chunk_id}: "
                "{rows} rows, {devices} devices".format(
                    pid=partial["worker_pid"],
                    chunk_id=partial["chunk_id"],
                    rows=partial["rows"],
                    devices=len(partial["devices"]),
                )
            )

        merged = merge_partial_results(partials)
        anomaly_rows = build_anomaly_rows(merged)
        write_output(output_path, anomaly_rows)

        elapsed = time.perf_counter() - start_time
        print(f"Total devices scanned: {len(merged)}")
        print(f"Abnormal devices found: {len(anomaly_rows)}")
        print(f"Output: {output_path}")
        print(f"Elapsed seconds: {elapsed:.3f}")
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
