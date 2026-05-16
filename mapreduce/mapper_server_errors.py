#!/usr/bin/env python3
import sys
import csv

def main():
    reader = csv.DictReader(sys.stdin)

    for row in reader:
        service = row.get("service_name", "").strip()
        status_code_text = row.get("status_code", "").strip()

        if not service or not status_code_text:
            continue

        try:
            status_code = int(status_code_text)
        except ValueError:
            continue

        if status_code >= 500:
            print(f"{service}\t1")

if __name__ == "__main__":
    main()
