#!/usr/bin/env python3
"""MapReduce Job 2: Count WARNING/ERROR events by building.

Usage (standalone, reads from S3 URL):
    python mapreduce/output2_building_alert.py

Usage (Hadoop Streaming):
    hadoop jar hadoop-streaming-*.jar \
      -files mapreduce/output2_building_alert.py \
      -mapper "python output2_building_alert.py --mapper" \
      -reducer "python output2_building_alert.py --reducer" \
      -input /user/root/input/* \
      -output /user/root/output2
"""

import sys
import csv

DATASET_URL = "https://cc-mini-project2-group4.s3.ap-northeast-1.amazonaws.com/Comp3006J+MiniProject+2+Dataset.csv"


def mapper():
    reader = csv.reader(sys.stdin)
    header = next(reader, None)
    for row in reader:
        if len(row) >= 9:
            status = row[8]
            if status in ("WARNING", "ERROR"):
                building = row[2]
                print(f"{building}\t{status}\t1")


def reducer():
    counts = {}
    for line in sys.stdin:
        parts = line.strip().split("\t")
        if len(parts) == 3:
            building, status, val = parts
            key = f"{building},{status}"
            counts[key] = counts.get(key, 0) + int(val)
    for key in sorted(counts):
        building, status = key.split(",", 1)
        print(f"{building}\t{status}\t{counts[key]}")


if __name__ == "__main__":
    if "--mapper" in sys.argv:
        mapper()
    elif "--reducer" in sys.argv:
        reducer()
    else:
        import subprocess
        import urllib.request
        data = urllib.request.urlopen(DATASET_URL).read()
        mapper_out = subprocess.run(
            [sys.executable, __file__, "--mapper"],
            input=data, capture_output=True,
        )
        sort_out = subprocess.run(
            ["sort"], input=mapper_out.stdout, capture_output=True,
        )
        result = subprocess.run(
            [sys.executable, __file__, "--reducer"],
            input=sort_out.stdout, capture_output=True,
        )
        sys.stdout.buffer.write(result.stdout)
