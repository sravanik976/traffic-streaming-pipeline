"""
DynamoDB Streams -> SNS congestion notifications.

The Spark job writes one alert item per (segment, 5-minute window), and the
windows slide every minute, so a single incident produces a burst of items.
This function turns that burst into one notification per segment, with a
cooldown, and sends another only if the incident escalates from HEAVY to
SEVERE.

The cooldown is a conditional write to a marker item in the same table
(sort key "#NOTIFY"), so it holds even when several Lambda instances process
shards in parallel.
"""
from __future__ import annotations

import json
import logging
import os
import time

import boto3
from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

log = logging.getLogger()
log.setLevel(logging.INFO)

TABLE_NAME = os.environ.get("ALERTS_TABLE", "traffic_congestion_alerts")
TOPIC_ARN = os.environ.get("ALERTS_TOPIC_ARN", "")
COOLDOWN_SECONDS = int(os.environ.get("COOLDOWN_SECONDS", "900"))
MARKER_KEY = "#NOTIFY"

_deserializer = TypeDeserializer()
_ddb = None
_sns = None


def _clients():
    global _ddb, _sns
    if _ddb is None:
        _ddb = boto3.resource("dynamodb").Table(TABLE_NAME)
        _sns = boto3.client("sns")
    return _ddb, _sns


def _image(record: dict) -> dict:
    raw = record.get("dynamodb", {}).get("NewImage", {})
    return {k: _deserializer.deserialize(v) for k, v in raw.items()}


def claim_notification(table, segment_id: str, level: str, now: int) -> bool:
    """True if this caller won the right to notify for the segment."""
    condition = "attribute_not_exists(segment_id) OR notified_at < :cutoff"
    values = {":cutoff": now - COOLDOWN_SECONDS}
    if level == "SEVERE":
        # escalation from HEAVY gets through the cooldown
        condition += " OR last_level = :heavy"
        values[":heavy"] = "HEAVY"
    try:
        table.put_item(
            Item={
                "segment_id": segment_id,
                "window_start": MARKER_KEY,
                "notified_at": now,
                "last_level": level,
                "expires_at": now + 86400,
            },
            ConditionExpression=condition,
            ExpressionAttributeValues=values,
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def build_message(alert: dict) -> tuple[str, str]:
    subject = f"[{alert['congestion_level']}] congestion on {alert['segment_id']}"
    body = {
        "segment_id": alert["segment_id"],
        "direction": alert.get("direction"),
        "congestion_level": alert["congestion_level"],
        "window_start": alert["window_start"],
        "window_end": alert.get("window_end"),
        "avg_speed_mph": float(alert["avg_speed_mph"]),
        "free_flow_mph": float(alert["free_flow_mph"]) if alert.get("free_flow_mph") is not None else None,
        "speed_index": float(alert["speed_index"]),
        "vehicle_count": int(alert["vehicle_count"]),
    }
    return subject[:100], json.dumps(body)


def handler(event, context):
    table, sns = _clients()
    failures = []
    now = int(time.time())

    for record in event.get("Records", []):
        try:
            if record.get("eventName") != "INSERT":
                continue
            alert = _image(record)
            if alert.get("window_start", "").startswith("#"):
                continue
            if not claim_notification(table, alert["segment_id"], alert["congestion_level"], now):
                continue
            subject, message = build_message(alert)
            sns.publish(
                TopicArn=TOPIC_ARN,
                Subject=subject,
                Message=message,
                MessageAttributes={
                    "congestion_level": {"DataType": "String", "StringValue": alert["congestion_level"]},
                    "segment_id": {"DataType": "String", "StringValue": alert["segment_id"]},
                },
            )
            log.info("notified %s (%s)", alert["segment_id"], alert["congestion_level"])
        except Exception:
            log.exception("failed on record %s", record.get("eventID"))
            failures.append({"itemIdentifier": record["dynamodb"]["SequenceNumber"]})

    # with ReportBatchItemFailures, only the failed records are retried
    return {"batchItemFailures": failures}
