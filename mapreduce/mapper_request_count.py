#!/usr/bin/env python3
import sys
import csv

def main():
    reader = csv.DictReader(sys.stdin)

    for row in reader:
        service = row.get("service_name", "").strip()

        if service:
            print(f"{service}\t1")

if __name__ == "__main__":
    main()
