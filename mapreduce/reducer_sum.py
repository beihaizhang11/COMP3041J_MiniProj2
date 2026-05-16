#!/usr/bin/env python3
import sys

def emit(key, total):
    if key is not None:
        print(f"{key}\t{total}")

def main():
    current_key = None
    current_total = 0

    for line in sys.stdin:
        line = line.strip()

        if not line:
            continue

        try:
            key, value = line.rsplit("\t", 1)
            value = int(value)
        except ValueError:
            continue

        if current_key is None:
            current_key = key
            current_total = value
        elif key == current_key:
            current_total += value
        else:
            emit(current_key, current_total)
            current_key = key
            current_total = value

    emit(current_key, current_total)

if __name__ == "__main__":
    main()
