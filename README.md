# Real-Time Highway Traffic Streaming Pipeline

![ci](https://github.com/sravanik976/traffic-streaming-pipeline/actions/workflows/ci.yml/badge.svg)

A streaming pipeline for highway detector and toll gantry events. A Python
producer simulates vehicles on an I-95 corridor. The events go through Kafka
(or Kinesis) into a PySpark Structured Streaming job that computes rolling
5-minute congestion metrics per road segment, lands raw and curated Parquet in
an S3 data lake, and writes live congestion alerts to DynamoDB. A Lambda on
the DynamoDB stream turns those alerts into SNS notifications.

Everything runs locally for $0 with Kafka and LocalStack in Docker. The same
code runs on AWS with Kinesis, S3 and DynamoDB.

```mermaid
flowchart LR
    P[Python producer<br/>vehicle events] -->|keyed by segment| K[(Kafka / Kinesis)]
    K --> S[PySpark Structured Streaming]
    S -->|dedup, append| R[(S3 raw/<br/>Parquet by date/hour)]
    S -->|rejects| Q[(S3 quarantine/)]
    S -->|5-min sliding windows,<br/>append after watermark| C[(S3 curated/<br/>segment_metrics_5m)]
    S -->|same windows, update mode<br/>HEAVY / SEVERE only| D[(DynamoDB<br/>congestion alerts)]
    D -->|stream, INSERT only| L[Lambda notifier]
    L --> N[SNS]
```

## The data

Each event is one vehicle crossing a segment detector:

```json
{
  "event_id": "4c0f8e0a-...", "event_ts": "2024-05-14T07:42:13.512Z",
  "sensor_id": "I95-NB-0015-D1", "segment_id": "I95-NB-0015", "direction": "NB",
  "lane": 2, "vehicle_class": "TRUCK_5AX", "axle_count": 5, "speed_mph": 52.4,
  "vehicle_hash": "9b1f0c2e7d1a4f3b", "toll_plaza": "PLZ-16", "toll_amount": 22.5,
  "payment_method": "ETC"
}
```

The segments, lane counts, free-flow speeds and toll classes are in
`config/segments.json`. The simulator (`producer/simulator.py`) models:

- a weekday time-of-day volume profile with recurring AM/PM peak slowdowns
- random incidents: speed and throughput collapse on one segment, and the
  queue spills back to the segment upstream
- feed problems a real system has: late events (up to 4 minutes),
  re-sent duplicates, and some malformed payloads

Plate numbers are hashed before they leave the "roadside", so no raw PII
enters the pipeline.

## Streaming job

`streaming/job.py` starts four queries off the same source:

| Query | Output | Mode |
|---|---|---|
| `raw_events` | `raw/vehicle_events/event_date=/event_hour=` Parquet | append, deduplicated on `event_id` within the watermark |
| `rejected_events` | `quarantine/vehicle_events/` JSON | append |
| `segment_metrics_5m` | `curated/segment_metrics_5m/window_date=` Parquet | append: a window is written once, after the watermark closes it |
| `congestion_alerts` | DynamoDB | update: windows are re-emitted on every trigger while they change |

Per segment, per 5-minute window, sliding every minute: vehicle count, average,
85th percentile, minimum and standard deviation of speed, heavy vehicle share,
toll revenue, plate-toll count, flow in vehicles per hour per lane, and a
**speed index** (average speed / free-flow speed). The congestion level comes
from the speed index:

| speed index | level |
|---|---|
| ≥ 0.85 | FREE_FLOW |
| ≥ 0.65 | MODERATE |
| ≥ 0.40 | HEAVY |
| < 0.40 | SEVERE |
| fewer than 5 vehicles | INSUFFICIENT_DATA |

HEAVY and SEVERE windows are written to DynamoDB, keyed by
`(segment_id, window_start)` with a 7-day TTL.

## Alert notifier (Lambda)

Because windows slide every minute, one incident produces a burst of alert
items. `lambdas/alert_notifier/handler.py` reads INSERT events from the
DynamoDB stream and sends **one** SNS notification per segment per 15-minute
cooldown. A HEAVY → SEVERE escalation gets through the cooldown. The cooldown
is a conditional `PutItem` on a marker item, so it holds even with concurrent
Lambda invocations. Failures are reported per record
(`ReportBatchItemFailures`), so one bad record doesn't make the whole batch
retry.

## Running locally

Requirements: Python 3.10+, Java 17, Docker.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

make up          # Kafka (KRaft) + LocalStack
make setup       # topic, S3 bucket, DynamoDB table
make produce INCIDENT=I95-NB-0015      # terminal 1
make stream                            # terminal 2: alerts print to the console
```

To write to S3/DynamoDB on LocalStack instead of local disk, use
`make stream-aws`.

**Without Docker:** `make backfill` writes an hour of events (with an
incident) to files and runs the same job over them once with
`trigger(availableNow=True)`. `make report` then queries the curated zone with
DuckDB.

## Deploying to AWS

`infra/cloudformation.yaml` creates the S3 lake bucket (encrypted,
lifecycle rules), an on-demand Kinesis stream, the DynamoDB table (stream +
TTL + PITR), the SNS topic, the Lambda with its event source mapping, and an
IAM policy to attach to whatever runs Spark (EMR Serverless, Glue or EC2).

```bash
./infra/deploy.sh <artifact-bucket> traffic-stream you@example.com

python -m producer.producer --sink kinesis --stream traffic-stream-vehicle-events

spark-submit streaming/job.py --source kinesis --stream traffic-stream-vehicle-events \
  --output s3a://<lake-bucket>/lake --checkpoints s3a://<lake-bucket>/checkpoints \
  --alerts dynamodb --dynamodb-table traffic-stream-congestion-alerts
```

The Kinesis source uses the
[awslabs Spark Kinesis connector](https://github.com/awslabs/spark-sql-kinesis-connector);
the job adds the jar automatically.

## Tests

```bash
make test
```

- simulator: schema, determinism, incidents slow the right segments, late
  and duplicate delivery
- Spark transforms: parsing/rejects, dedup, window metrics, congestion levels
- Lambda (moto): a burst of alerts → one notification, escalation, ignored
  MODIFY / marker records
- end to end: 30 simulated minutes with an incident through the real job →
  Parquet lake + DynamoDB (moto); asserts no duplicates in raw and that the
  incident segment raised an alert

CI runs all of it and lints the CloudFormation template on every push.

## Design notes

**Event time, not processing time.** Windows are on `event_ts` with a
10-minute watermark. Late events still land in the right window as long as
they arrive within the watermark. The raw zone is partitioned by event date and
hour, not arrival time, so downstream batch jobs can find them.

**Two outputs from one aggregation.** Curated Parquet needs final numbers
written once (append mode), but alerting can't wait for the watermark, which
would add 10+ minutes of delay. The alert query runs the same aggregation in
update mode and upserts into DynamoDB. The key is deterministic per
(segment, window), so re-emitted windows and replayed micro-batches overwrite
instead of duplicating.

**Dedup only where it's allowed.** `dropDuplicatesWithinWatermark` plus a
window aggregation is two stateful operators, which Spark only supports in
append mode. The update-mode alert branch skips dedup. With a ~0.5% duplicate
rate, that shifts a count by one or two, which doesn't change a congestion
level.

**Partitioning.** Producer records are keyed by `segment_id`, so one
segment's events stay ordered on one Kafka partition or Kinesis shard.

**RocksDB state store.** Keeps dedup and window state off the JVM heap.

## Layout

```
producer/        simulator + Kafka/Kinesis/file producer
streaming/       Spark job, transforms, foreachBatch DynamoDB writer
lambdas/         DynamoDB stream -> SNS notifier
infra/           CloudFormation, deploy script, local resource setup
config/          corridor segments and vehicle classes
scripts/         DuckDB report over the curated zone
tests/
```
