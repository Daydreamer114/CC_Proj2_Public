#!/usr/bin/env python3
"""MapReduce Job 1: Count events by sensor type.

Usage (standalone, reads from S3 URL):
    python mapreduce/output1_sensor_count.py

Usage (Hadoop Streaming):
    hadoop jar hadoop-streaming-*.jar \
      -files mapreduce/output1_sensor_count.py \
      -mapper "python output1_sensor_count.py --mapper" \
      -reducer "python output1_sensor_count.py --reducer" \
      -input /user/root/input/* \
      -output /user/root/output1
"""

import sys
import csv

DATASET_URL = "https://cc-mini-project2-group4.s3.ap-northeast-1.amazonaws.com/Comp3006J+MiniProject+2+Dataset.csv"


def mapper():
    reader = csv.reader(sys.stdin)
    header = next(reader, None)
    for row in reader:
        if len(row) >= 6:
            sensor_type = row[5]
            print(f"{sensor_type}\t1")


def reducer():
    counts = {}
    for line in sys.stdin:
        key, val = line.strip().split("\t", 1)
        counts[key] = counts.get(key, 0) + int(val)
    for key in sorted(counts):
        print(f"{key}\t{counts[key]}")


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
