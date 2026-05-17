# Smart Campus IoT Log Analysis (From MapReduce to Ray)

Cloud Computing Module — Mini-Project 2

## Project Workflow

IoT log dataset → cloud object storage → MapReduce baseline analytics → Ray extension analytics → comparison

## Directory Structure

```
submission/
├── data/
│   └── Comp3006J MiniProject 2 Dataset.csv   # Original dataset (50,000 records)
├── mapreduce/                                 # Member A: MapReduce baseline
│   ├── output1_sensor_count.py                # Job 1: event count by sensor type
│   ├── output2_building_alert.py              # Job 2: WARNING/ERROR count by building
│   ├── output3_top_devices.py                 # Job 3: top 10 most active devices
│   └── output/                                # MapReduce run results
│       ├── output1_sensor_event_count.txt
│       ├── output2_building_alert.txt
│       └── output3_top_devices.txt
├── ray/                                       # Member B: Ray parallel detection
│   ├── anomaly_detection.py                   # Ray abnormal-device detection
│   ├── requirements.txt                       # Python dependencies
│   └── output/                                # Ray run results
│       ├── anomaly_devices_s3.txt
│       └── ray_run_log_s3_cache.txt
├── comparison/                                # Member C: verification & benchmark
│   ├── verify_mr.py                           # MapReduce output verification
│   ├── verify_ray.py                          # Ray output verification
│   ├── benchmark_summary.py                   # Runtime benchmark script
│   ├── benchmark_summary.csv                  # Benchmark results
│   └── mr_runtime.csv                         # MapReduce runtime measurements
├── screenshot/                                # S3 storage evidence
│   └── s3 url.png
├── WORK_DIVISION.md                           # Team division of labour
└── README.md                                  # This file
```

## Quick Start

### MapReduce (Member A)

Standalone mode — fetches data directly from S3:

```bash
python mapreduce/output1_sensor_count.py
python mapreduce/output2_building_alert.py
python mapreduce/output3_top_devices.py
```

Pipe mode (local file):

```bash
cat "data/Comp3006J MiniProject 2 Dataset.csv" | python mapreduce/output1_sensor_count.py --mapper | sort | python mapreduce/output1_sensor_count.py --reducer
```

### Ray (Member B)

Install dependencies first:

```bash
pip install -r ray/requirements.txt
```

Run with local dataset:

```bash
python ray/anomaly_detection.py --input "data/Comp3006J MiniProject 2 Dataset.csv" --output "ray/output/anomaly_devices_s3.txt" --chunk-size 5000 --num-cpus 4
```

### Verification (Member C)

```bash
python comparison/verify_mr.py
python comparison/verify_ray.py
python comparison/benchmark_summary.py
```

## Dataset

- 50,000 synthetic IoT log records, ~3.45 MB
- Format: `timestamp,device_id,building,floor,room,sensor_type,event_type,value,status,battery_level`
- Cloud storage: AWS S3, region `ap-northeast-1`

## MapReduce Outputs

| Output | Description | Result |
|--------|-------------|--------|
| 1 | Event count by sensor type | 6 types, 50,000 total events |
| 2 | WARNING/ERROR count by building | 7,319 events (14.6%) across 6 buildings |
| 3 | Top 10 most active devices | Counts 657–695 |

## Ray Output

- 226 abnormal devices detected
- Rules: low battery (<20), repeated errors (≥3 ERROR), repeated high temperature (≥3 records >32°C)
- 10 Ray tasks, 4 workers, ~6.6s end-to-end
