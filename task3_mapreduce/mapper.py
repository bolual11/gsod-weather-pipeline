#!/usr/bin/env python3
import sys
import csv

reader = csv.reader(sys.stdin)

for row in reader:
    if not row:
        continue

    if row[0] == "STATION":
        continue

    if len(row) <= 6:
        continue

    station = row[0].strip()
    date = row[1].strip()
    temp = row[6].strip()

    if temp == "" or temp == "9999.9":
        continue

    temp_check = temp.replace(".", "", 1).replace("-", "", 1)
    if not temp_check.isdigit():
        continue

    year = date[:4]

    print(f"{station},{year}\t{temp},1")