"""
PySpark Structured Streaming job: vehicle events -> S3 data lake + DynamoDB alerts.

Queries started by this job (all read the same source):

  raw        deduplicated events             -> {output}/raw/vehicle_events        (Parquet, by event_date/event_hour)
  rejects    unparseable / incomplete events -> {output}/quarantine/vehicle_events (JSON)
  curated    final 5-minute rolling metrics  -> {output}/curated/segment_metrics_5m (Parquet, by window_date)
  alerts     live metrics, update mode       -> DynamoDB (HEAVY / SEVERE windows only)

Local, with Kafka from docker-compose:
    python -m streaming.job --source kafka --output ./data/lake --alerts console

AWS:
    spark-submit ... streaming/job.py --source kinesis --output s3a://my-bucket/traffic \
        --checkpoints s3a://my-bucket/checkpoints/traffic --alerts dynamodb
"""
from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from .sinks import ConsoleAlertWriter, DynamoDBAlertWriter
from .transforms import deduplicate, load_segments, parse_events, segment_metrics

log = logging.getLogger("traffic-stream")

SPARK_VERSION = "3.5.5"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.3.4"
# awslabs connector isn't on Maven Central; AWS publishes the jar on S3
KINESIS_CONNECTOR_JAR = (
    "https://awslabs-code-us-east-1.s3.amazonaws.com/spark-sql-kinesis-connector/"
    "spark-streaming-sql-kinesis-connector_2.12-1.0.0.jar"
)

DEFAULT_SEGMENTS = Path(__file__).resolve().parent.parent / "config" / "segments.json"


def build_spark(args) -> SparkSession:
    packages, jars = [], []
    if args.source == "kafka":
        packages.append(KAFKA_PACKAGE)
    if args.source == "kinesis":
        jars.append(os.getenv("KINESIS_CONNECTOR_JAR", KINESIS_CONNECTOR_JAR))
    if args.output.startswith("s3a://") or args.checkpoints.startswith("s3a://"):
        packages.append(HADOOP_AWS_PACKAGE)

    builder = (
        SparkSession.builder.appName("traffic-congestion-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        # RocksDB keeps large dedup/window state off the JVM heap
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.sql.parquet.compression.codec", "snappy")
    )
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))
    if jars:
        builder = builder.config("spark.jars", ",".join(jars))
    if any(p == HADOOP_AWS_PACKAGE for p in packages):
        builder = builder.config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )
        if os.getenv("AWS_ENDPOINT_URL"):  # LocalStack
            builder = (
                builder.config("spark.hadoop.fs.s3a.endpoint", os.environ["AWS_ENDPOINT_URL"])
                .config("spark.hadoop.fs.s3a.path.style.access", "true")
            )
    return builder.getOrCreate()


def read_source(spark: SparkSession, args) -> DataFrame:
    if args.source == "kafka":
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_records_per_trigger)
            .option("failOnDataLoss", "false")
            .load()
            .selectExpr("cast(value as string) as value")
        )
    if args.source == "kinesis":
        endpoint = os.getenv("AWS_ENDPOINT_URL", f"https://kinesis.{args.region}.amazonaws.com")
        return (
            spark.readStream.format("aws-kinesis")
            .option("kinesis.region", args.region)
            .option("kinesis.streamName", args.stream)
            .option("kinesis.endpointUrl", endpoint)
            .option("kinesis.consumerType", "GetRecords")
            .option("kinesis.startingposition", "TRIM_HORIZON" if args.starting_offsets == "earliest" else "LATEST")
            .load()
            .selectExpr("cast(data as string) as value")
        )

    # files: newline-delimited JSON dropped into a folder (offline runs, tests)
    return (
        spark.readStream.format("text")
        .option("maxFilesPerTrigger", args.max_files_per_trigger)
        .load(args.input)
    )


def start_queries(spark: SparkSession, args):
    raw = read_source(spark, args)
    events, rejects = parse_events(raw)
    segments = load_segments(spark, args.segments)
    out, ckpt = args.output.rstrip("/"), args.checkpoints.rstrip("/")

    def trigger(writer):
        return writer.trigger(availableNow=True) if args.available_now else \
            writer.trigger(processingTime=f"{args.trigger_seconds} seconds")

    queries = []

    deduped = deduplicate(events, args.watermark)

    queries.append(trigger(
        deduped.writeStream.queryName("raw_events")
        .format("parquet")
        .option("path", f"{out}/raw/vehicle_events")
        .option("checkpointLocation", f"{ckpt}/raw_events")
        .partitionBy("event_date", "event_hour")
        .outputMode("append")
    ).start())

    queries.append(trigger(
        rejects.writeStream.queryName("rejected_events")
        .format("json")
        .option("path", f"{out}/quarantine/vehicle_events")
        .option("checkpointLocation", f"{ckpt}/rejected_events")
        .outputMode("append")
    ).start())

    # final metrics: a window is written once, after the watermark closes it
    curated = segment_metrics(deduped, segments, args.window, args.slide)
    queries.append(trigger(
        curated.writeStream.queryName("segment_metrics_5m")
        .format("parquet")
        .option("path", f"{out}/curated/segment_metrics_5m")
        .option("checkpointLocation", f"{ckpt}/segment_metrics_5m")
        .partitionBy("window_date")
        .outputMode("append")
    ).start())

    # live metrics for alerting: every trigger re-emits windows that changed.
    # Update mode allows only one stateful operator, so this branch skips the
    # dedup step; a re-sent event nudges a count by one, which doesn't move
    # a congestion level.
    if args.alerts != "none":
        live = segment_metrics(events, segments, args.window, args.slide, watermark=args.watermark)
        writer = (DynamoDBAlertWriter(args.dynamodb_table, args.region)
                  if args.alerts == "dynamodb" else ConsoleAlertWriter())
        queries.append(trigger(
            live.writeStream.queryName("congestion_alerts")
            .foreachBatch(writer)
            .option("checkpointLocation", f"{ckpt}/congestion_alerts")
            .outputMode("update")
        ).start())

    return queries


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["kafka", "kinesis", "files"], default="kafka")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "traffic.vehicle-events"))
    p.add_argument("--stream", default=os.getenv("KINESIS_STREAM", "traffic-vehicle-events"))
    p.add_argument("--region", default=os.getenv("AWS_REGION", "us-east-1"))
    p.add_argument("--input", default="./data/incoming", help="folder for --source files")
    p.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    p.add_argument("--max-records-per-trigger", type=int, default=200_000)
    p.add_argument("--max-files-per-trigger", type=int, default=50)
    p.add_argument("--output", default=os.getenv("LAKE_ROOT", "./data/lake"))
    p.add_argument("--checkpoints", default=os.getenv("CHECKPOINT_ROOT", "./data/checkpoints"))
    p.add_argument("--segments", default=str(DEFAULT_SEGMENTS))
    p.add_argument("--alerts", choices=["dynamodb", "console", "none"], default="console")
    p.add_argument("--dynamodb-table", default=os.getenv("ALERTS_TABLE", "traffic_congestion_alerts"))
    p.add_argument("--window", default="5 minutes")
    p.add_argument("--slide", default="1 minute")
    p.add_argument("--watermark", default="10 minutes")
    p.add_argument("--trigger-seconds", type=int, default=30)
    p.add_argument("--available-now", action="store_true",
                   help="process what's available and stop (backfills, tests)")
    p.add_argument("--shuffle-partitions", type=int, default=8)
    return p.parse_args(argv)


def run(argv=None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    args = parse_args(argv)
    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")

    queries = start_queries(spark, args)
    log.info("started %d queries: %s", len(queries), ", ".join(q.name for q in queries))

    if args.available_now:
        for q in queries:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run()
