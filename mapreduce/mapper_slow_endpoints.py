#!/usr/bin/env python3
import sys
import csv

SLOW_THRESHOLD_MS = 800

def main():
    reader = csv.DictReader(sys.stdin)

    for row in reader:
        service = row.get("service_name", "").strip()
        endpoint = row.get("endpoint", "").strip()
        response_time_text = row.get("response_time_ms", "").strip()

        if not service or not endpoint or not response_time_text:
            continue

        try:
            response_time_ms = int(response_time_text)
        except ValueError:
            continue

        if response_time_ms > SLOW_THRESHOLD_MS:
            print(f"{service},{endpoint}\t1")

if __name__ == "__main__":
    main()
