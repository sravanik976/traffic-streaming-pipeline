"""
Runs the real streaming job end to end on a file source: simulated events
with an injected incident in, Parquet lake + DynamoDB alerts out.
"""
import boto3
import pyarrow.dataset as ds
from moto import mock_aws

from infra.local_setup import create_alerts_table
from producer import producer
from streaming import job


def test_incident_flows_through_to_lake_and_alerts(tmp_path, spark, aws_env):
    incoming, lake, ckpt = tmp_path / "in", tmp_path / "lake", tmp_path / "ckpt"
    producer.main(["--sink", "files", "--out", str(incoming), "--minutes", "30",
                   "--incident", "I95-SB-0018", "--seed", "3", "--rate-scale", "0.25"])

    with mock_aws():
        create_alerts_table(boto3.client("dynamodb"), "alerts")

        args = job.parse_args([
            "--source", "files", "--input", str(incoming),
            "--output", str(lake), "--checkpoints", str(ckpt),
            "--alerts", "dynamodb", "--dynamodb-table", "alerts",
            "--available-now", "--shuffle-partitions", "2",
        ])
        for q in job.start_queries(spark, args):
            q.awaitTermination()

        items = boto3.resource("dynamodb").Table("alerts").scan()["Items"]

    raw = ds.dataset(str(lake / "raw" / "vehicle_events"), partitioning="hive").to_table()
    ids = raw.column("event_id").to_pylist()
    assert len(ids) > 1000
    assert len(ids) == len(set(ids)), "duplicates reached the raw zone"

    curated = ds.dataset(str(lake / "curated" / "segment_metrics_5m"), partitioning="hive").to_table()
    assert curated.num_rows > 0
    assert {"window_start", "avg_speed_mph", "congestion_level", "flow_vphpl"} <= set(curated.column_names)

    assert (lake / "quarantine" / "vehicle_events" / "_spark_metadata").exists()

    alerted = {i["segment_id"] for i in items}
    assert "I95-SB-0018" in alerted
    assert all(i["congestion_level"] in ("HEAVY", "SEVERE") for i in items)
