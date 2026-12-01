import json
from decimal import Decimal
from importlib import reload

import boto3
import pytest
from boto3.dynamodb.types import TypeSerializer
from moto import mock_aws

TABLE = "alerts_test"


def stream_record(seq, item, event_name="INSERT"):
    ser = TypeSerializer()
    return {
        "eventID": f"ev{seq}",
        "eventName": event_name,
        "dynamodb": {
            "SequenceNumber": str(seq),
            "NewImage": {k: ser.serialize(v) for k, v in item.items()},
        },
    }


def alert(segment="I95-NB-0015", level="HEAVY", window="2024-05-14T08:00:00+00:00"):
    return {
        "segment_id": segment,
        "window_start": window,
        "congestion_level": level,
        "avg_speed_mph": 30,
        "free_flow_mph": 60,
        "speed_index": Decimal("0.5"),
        "vehicle_count": 40,
    }


@pytest.fixture
def env(aws_env, monkeypatch):
    with mock_aws():
        ddb = boto3.client("dynamodb")
        ddb.create_table(
            TableName=TABLE,
            AttributeDefinitions=[{"AttributeName": "segment_id", "AttributeType": "S"},
                                  {"AttributeName": "window_start", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "segment_id", "KeyType": "HASH"},
                       {"AttributeName": "window_start", "KeyType": "RANGE"}],
            BillingMode="PAY_PER_REQUEST",
        )
        sns = boto3.client("sns")
        topic = sns.create_topic(Name="alerts")["TopicArn"]
        sqs = boto3.client("sqs")
        queue_url = sqs.create_queue(QueueName="inbox")["QueueUrl"]
        queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=queue_arn)

        monkeypatch.setenv("ALERTS_TABLE", TABLE)
        monkeypatch.setenv("ALERTS_TOPIC_ARN", topic)
        import handler
        reload(handler)

        def received():
            msgs = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10).get("Messages", [])
            return [json.loads(json.loads(m["Body"])["Message"]) for m in msgs]

        yield handler, received


def test_burst_of_windows_sends_one_notification(env):
    handler, received = env
    records = [stream_record(i, alert(window=f"2024-05-14T08:0{i}:00+00:00")) for i in range(5)]
    assert handler.handler({"Records": records}, None) == {"batchItemFailures": []}
    msgs = received()
    assert len(msgs) == 1
    assert msgs[0]["segment_id"] == "I95-NB-0015"


def test_escalation_to_severe_notifies_again(env):
    handler, received = env
    handler.handler({"Records": [stream_record(1, alert(level="HEAVY"))]}, None)
    handler.handler({"Records": [stream_record(2, alert(level="SEVERE", window="2024-05-14T08:05:00+00:00"))]}, None)
    handler.handler({"Records": [stream_record(3, alert(level="SEVERE", window="2024-05-14T08:06:00+00:00"))]}, None)
    assert [m["congestion_level"] for m in received()] == ["HEAVY", "SEVERE"]


def test_modify_events_and_marker_items_are_ignored(env):
    handler, received = env
    handler.handler({"Records": [
        stream_record(1, alert(), event_name="MODIFY"),
        stream_record(2, {**alert(), "window_start": "#NOTIFY"}),
    ]}, None)
    assert received() == []


def test_separate_segments_notify_separately(env):
    handler, received = env
    handler.handler({"Records": [
        stream_record(1, alert(segment="I95-NB-0015")),
        stream_record(2, alert(segment="I95-SB-0018")),
    ]}, None)
    assert {m["segment_id"] for m in received()} == {"I95-NB-0015", "I95-SB-0018"}
