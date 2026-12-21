#!/usr/bin/env python3
import sys

current_key = None
temp_sum = 0.0
count_sum = 0
printed_header = False

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    key, value = line.split("\t")
    temp, count = value.split(",")

    temp = float(temp)
    count = int(count)

    if not printed_header:
        print("station, year, average_temperature")
        printed_header = True

    if key == current_key:
        temp_sum += temp
        count_sum += count
    else:
        if current_key is not None:
            station, year = current_key.split(",")
            avg = temp_sum / count_sum
            print(f"{station}, {year}, {avg:.2f}")

        current_key = key
        temp_sum = temp
        count_sum = count

if current_key is not None:
    station, year = current_key.split(",")
    avg = temp_sum / count_sum
    print(f"{station}, {year}, {avg:.2f}")