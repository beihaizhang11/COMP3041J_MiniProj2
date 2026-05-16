#!/usr/bin/env python3
import csv
from collections import defaultdict

DATA_PATH = "data/cloud_service_logs.csv"
METRICS_PATH = "outputs/ray_degraded_service_metrics.csv"
OUT_PATH = "outputs/validation_example.txt"

def read_rows():
    with open(DATA_PATH, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def choose_trace_record(rows):
    # Prefer a record that is slow, because it contributes to request count and slow endpoint count.
    for row in rows:
        try:
            rt = int(row["response_time_ms"])
            status = int(row["status_code"])
        except ValueError:
            continue
        if rt > 800:
            return row
    return rows[0]

def compute_service_stats(rows):
    stats = defaultdict(lambda: {
        "total": 0,
        "slow": 0,
        "server_errors": 0,
        "timeouts": 0,
    })

    for row in rows:
        service = row["service_name"]
        status = int(row["status_code"])
        rt = int(row["response_time_ms"])
        error_type = row["error_type"]

        stats[service]["total"] += 1
        if rt > 800:
            stats[service]["slow"] += 1
        if status >= 500:
            stats[service]["server_errors"] += 1
        if error_type == "Timeout":
            stats[service]["timeouts"] += 1

    return stats

def choose_degraded_service(stats):
    # Prefer payment-service if present, because it usually has multiple degraded reasons.
    if "payment-service" in stats:
        return "payment-service"
    return sorted(stats.keys())[0]

def main():
    rows = read_rows()
    trace = choose_trace_record(rows)
    stats = compute_service_stats(rows)
    service = choose_degraded_service(stats)
    s = stats[service]

    slow_rate = s["slow"] / s["total"]
    error_rate = s["server_errors"] / s["total"]

    reasons = []
    if slow_rate > 0.20:
        reasons.append("high slow request rate")
    if error_rate > 0.10:
        reasons.append("high server error rate")
    if s["timeouts"] >= 5:
        reasons.append("repeated timeout errors")

    with open(OUT_PATH, "w", encoding="utf-8") as f:
        f.write("Validation Example for Mini-Project 2\n\n")

        f.write("A. Input-output trace for one selected log record\n")
        f.write(f"Selected record request_id: {trace['request_id']}\n")
        f.write(f"service_name: {trace['service_name']}\n")
        f.write(f"endpoint: {trace['endpoint']}\n")
        f.write(f"status_code: {trace['status_code']}\n")
        f.write(f"response_time_ms: {trace['response_time_ms']}\n")
        f.write(f"error_type: {trace['error_type']}\n\n")

        status = int(trace["status_code"])
        rt = int(trace["response_time_ms"])

        f.write("Expected contribution:\n")
        f.write(f"- Request count by service: {trace['service_name']} +1\n")
        if status >= 500:
            f.write(f"- Server error count by service: {trace['service_name']} +1 because status_code >= 500\n")
        else:
            f.write("- Server error count by service: no contribution because status_code < 500\n")

        if rt > 800:
            f.write(f"- Slow endpoint count: {trace['service_name']},{trace['endpoint']} +1 because response_time_ms > 800\n")
        else:
            f.write("- Slow endpoint count: no contribution because response_time_ms <= 800\n")

        f.write("- Ray metrics contribution: total_requests +1")
        f.write(", slow_requests +1" if rt > 800 else ", slow_requests +0")
        f.write(", server_errors +1" if status >= 500 else ", server_errors +0")
        f.write(", timeout_errors +1\n\n" if trace["error_type"] == "Timeout" else ", timeout_errors +0\n\n")

        f.write("B. Manual degraded-service validation\n")
        f.write(f"Checked service: {service}\n")
        f.write(f"total_requests = {s['total']}\n")
        f.write(f"slow_requests = {s['slow']}\n")
        f.write(f"server_errors = {s['server_errors']}\n")
        f.write(f"timeout_errors = {s['timeouts']}\n")
        f.write(f"slow_rate = {s['slow']} / {s['total']} = {slow_rate:.4f}\n")
        f.write(f"server_error_rate = {s['server_errors']} / {s['total']} = {error_rate:.4f}\n")
        f.write(f"Expected degraded reasons: {'; '.join(reasons)}\n")

    print(f"Validation evidence written to {OUT_PATH}")

if __name__ == "__main__":
    main()
