#!/usr/bin/env python3
import argparse
import csv
import math
import os
import time
from collections import defaultdict

import ray


SLOW_THRESHOLD_MS = 800
SLOW_RATE_THRESHOLD = 0.20
SERVER_ERROR_RATE_THRESHOLD = 0.10
TIMEOUT_THRESHOLD = 5


def parse_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def empty_stats():
    return {
        "total_requests": 0,
        "slow_requests": 0,
        "server_errors": 0,
        "timeout_errors": 0,
    }


@ray.remote
def process_chunk(chunk):
    """
    Ray remote task.

    Each task processes one chunk of CSV rows and returns partial
    service-level statistics:
    - total requests
    - slow requests
    - server errors
    - Timeout errors
    """
    partial = defaultdict(empty_stats)

    for row in chunk:
        service = row.get("service_name", "").strip()
        if not service:
            continue

        status_code = parse_int(row.get("status_code"))
        response_time_ms = parse_int(row.get("response_time_ms"))
        error_type = row.get("error_type", "").strip()

        partial[service]["total_requests"] += 1

        if response_time_ms > SLOW_THRESHOLD_MS:
            partial[service]["slow_requests"] += 1

        if status_code >= 500:
            partial[service]["server_errors"] += 1

        if error_type == "Timeout":
            partial[service]["timeout_errors"] += 1

    return dict(partial)


def read_csv_rows(input_path):
    with open(input_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return list(reader)


def split_into_chunks(rows, num_chunks):
    if not rows:
        return []

    chunk_size = math.ceil(len(rows) / num_chunks)
    chunks = []

    for i in range(0, len(rows), chunk_size):
        chunks.append(rows[i:i + chunk_size])

    return chunks


def merge_partial_results(partial_results):
    merged = defaultdict(empty_stats)

    for partial in partial_results:
        for service, stats in partial.items():
            merged[service]["total_requests"] += stats["total_requests"]
            merged[service]["slow_requests"] += stats["slow_requests"]
            merged[service]["server_errors"] += stats["server_errors"]
            merged[service]["timeout_errors"] += stats["timeout_errors"]

    return dict(merged)


def detect_degraded_services(service_stats):
    degraded = []

    for service, stats in sorted(service_stats.items()):
        total = stats["total_requests"]
        if total == 0:
            continue

        slow_rate = stats["slow_requests"] / total
        server_error_rate = stats["server_errors"] / total
        timeout_count = stats["timeout_errors"]

        reasons = []

        if slow_rate > SLOW_RATE_THRESHOLD:
            reasons.append("high slow request rate")

        if server_error_rate > SERVER_ERROR_RATE_THRESHOLD:
            reasons.append("high server error rate")

        if timeout_count >= TIMEOUT_THRESHOLD:
            reasons.append("repeated timeout errors")

        if reasons:
            degraded.append({
                "service_name": service,
                "reason": "; ".join(reasons),
                "total_requests": total,
                "slow_requests": stats["slow_requests"],
                "server_errors": stats["server_errors"],
                "timeout_errors": timeout_count,
                "slow_rate": slow_rate,
                "server_error_rate": server_error_rate,
            })

    return degraded


def write_degraded_output(degraded_services, output_path):
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    with open(output_path, "w", encoding="utf-8") as f:
        for item in degraded_services:
            f.write(f"{item['service_name']},{item['reason']}\n")


def write_metrics_output(degraded_services, metrics_output_path):
    os.makedirs(os.path.dirname(metrics_output_path), exist_ok=True)

    with open(metrics_output_path, "w", encoding="utf-8") as f:
        f.write(
            "service_name,total_requests,slow_requests,server_errors,"
            "timeout_errors,slow_rate,server_error_rate,reason\n"
        )

        for item in degraded_services:
            f.write(
                f"{item['service_name']},"
                f"{item['total_requests']},"
                f"{item['slow_requests']},"
                f"{item['server_errors']},"
                f"{item['timeout_errors']},"
                f"{item['slow_rate']:.4f},"
                f"{item['server_error_rate']:.4f},"
                f"{item['reason']}\n"
            )


def append_runtime(runtime_path, runtime_seconds):
    os.makedirs(os.path.dirname(runtime_path), exist_ok=True)

    with open(runtime_path, "a", encoding="utf-8") as f:
        f.write("\nRay degraded-service detection:\n")
        f.write(f"- Runtime real time: {runtime_seconds:.3f} seconds\n")
        f.write("- Output file: outputs/ray_degraded_services.txt\n")
        f.write("- Metrics file: outputs/ray_degraded_service_metrics.csv\n")


def main():
    parser = argparse.ArgumentParser(
        description="Ray degraded-service detection for cloud service logs."
    )
    parser.add_argument(
        "input_csv",
        nargs="?",
        default="data/cloud_service_logs.csv",
        help="Input cloud service log CSV file."
    )
    parser.add_argument(
        "output_file",
        nargs="?",
        default="outputs/ray_degraded_services.txt",
        help="Output file for degraded services."
    )
    parser.add_argument(
        "--metrics-output",
        default="outputs/ray_degraded_service_metrics.csv",
        help="Detailed metrics output file."
    )
    parser.add_argument(
        "--runtime-output",
        default="outputs/runtime_results.txt",
        help="Runtime evidence output file."
    )
    parser.add_argument(
        "--num-chunks",
        type=int,
        default=4,
        help="Number of chunks / Ray tasks."
    )

    args = parser.parse_args()

    start_time = time.time()

    ray.init(ignore_reinit_error=True)

    rows = read_csv_rows(args.input_csv)
    chunks = split_into_chunks(rows, args.num_chunks)

    futures = [process_chunk.remote(chunk) for chunk in chunks]
    partial_results = ray.get(futures)

    service_stats = merge_partial_results(partial_results)
    degraded_services = detect_degraded_services(service_stats)

    write_degraded_output(degraded_services, args.output_file)
    write_metrics_output(degraded_services, args.metrics_output)

    runtime_seconds = time.time() - start_time
    append_runtime(args.runtime_output, runtime_seconds)

    print("Ray degraded-service detection completed.")
    print(f"Input records processed: {len(rows)}")
    print(f"Number of Ray chunks/tasks: {len(chunks)}")
    print(f"Degraded services detected: {len(degraded_services)}")
    print(f"Runtime: {runtime_seconds:.3f} seconds")
    print(f"Output written to: {args.output_file}")
    print(f"Detailed metrics written to: {args.metrics_output}")

    ray.shutdown()


if __name__ == "__main__":
    main()
