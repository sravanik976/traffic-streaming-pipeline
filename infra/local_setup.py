"""
Creates the Kafka topic and the AWS resources the job needs, against the
docker-compose stack (LocalStack) or a real account.

    AWS_ENDPOINT_URL=http://localhost:4566 python infra/local_setup.py
"""
from __future__ import annotations

import argparse
import os

import boto3


def create_topic(bootstrap: str, topic: str, partitions: int) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1,
                                      topic_configs={"retention.ms": str(24 * 3600 * 1000)})])
        print(f"created topic {topic} ({partitions} partitions)")
    except TopicAlreadyExistsError:
        print(f"topic {topic} exists")
    finally:
        admin.close()


def create_alerts_table(ddb, name: str) -> None:
    existing = ddb.list_tables()["TableNames"]
    if name in existing:
        print(f"table {name} exists")
        return
    ddb.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": "segment_id", "AttributeType": "S"},
            {"AttributeName": "window_start", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "segment_id", "KeyType": "HASH"},
            {"AttributeName": "window_start", "KeyType": "RANGE"},
        ],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
    )
    ddb.get_waiter("table_exists").wait(TableName=name)
    ddb.update_time_to_live(TableName=name, TimeToLiveSpecification={"Enabled": True, "AttributeName": "expires_at"})
    print(f"created table {name}")


def create_bucket(s3, name: str, region: str) -> None:
    try:
        if region == "us-east-1":
            s3.create_bucket(Bucket=name)
        else:
            s3.create_bucket(Bucket=name, CreateBucketConfiguration={"LocationConstraint": region})
        print(f"created bucket {name}")
    except s3.exceptions.BucketAlreadyOwnedByYou:
        print(f"bucket {name} exists")


def create_stream(kinesis, name: str) -> None:
    try:
        kinesis.create_stream(StreamName=name, StreamModeDetails={"StreamMode": "ON_DEMAND"})
        print(f"created kinesis stream {name}")
    except kinesis.exceptions.ResourceInUseException:
        print(f"stream {name} exists")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--region", default=os.getenv("AWS_REGION", "us-east-1"))
    p.add_argument("--bucket", default=os.getenv("LAKE_BUCKET", "traffic-lake"))
    p.add_argument("--table", default=os.getenv("ALERTS_TABLE", "traffic_congestion_alerts"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "traffic.vehicle-events"))
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--stream", default=os.getenv("KINESIS_STREAM", "traffic-vehicle-events"))
    p.add_argument("--skip-kafka", action="store_true")
    p.add_argument("--with-kinesis", action="store_true")
    args = p.parse_args()

    endpoint = os.getenv("AWS_ENDPOINT_URL")
    kw = {"region_name": args.region, "endpoint_url": endpoint}

    if not args.skip_kafka:
        create_topic(args.bootstrap, args.topic, partitions=8)
    create_bucket(boto3.client("s3", **kw), args.bucket, args.region)
    create_alerts_table(boto3.client("dynamodb", **kw), args.table)
    if args.with_kinesis:
        create_stream(boto3.client("kinesis", **kw), args.stream)


if __name__ == "__main__":
    main()
