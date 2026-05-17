#!/usr/bin/env python3
"""MapReduce Job 3: Top 10 most active devices by event count.

Usage (standalone, reads from S3 URL):
    python mapreduce/output3_top_devices.py

Usage (Hadoop Streaming):
    hadoop jar hadoop-streaming-*.jar \
      -D mapreduce.job.output.key.comparator.class=org.apache.hadoop.mapreduce.lib.partition.InverseComparator \
      -files mapreduce/output3_top_devices.py \
      -mapper "python output3_top_devices.py --mapper" \
      -reducer "python output3_top_devices.py --reducer" \
      -input /user/root/input/* \
      -output /user/root/output3
"""

import sys
import csv

DATASET_URL = "https://cc-mini-project2-group4.s3.ap-northeast-1.amazonaws.com/Comp3006J+MiniProject+2+Dataset.csv"


def mapper():
    reader = csv.reader(sys.stdin)
    header = next(reader, None)
    for row in reader:
        if len(row) >= 2:
            device_id = row[1]
            print(f"{device_id}\t1")


def reducer():
    counts = {}
    for line in sys.stdin:
        key, val = line.strip().split("\t", 1)
        counts[key] = counts.get(key, 0) + int(val)
    top10 = sorted(counts.items(), key=lambda x: x[1], reverse=True)[:10]
    for device_id, count in top10:
        print(f"{device_id}\t{count}")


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
