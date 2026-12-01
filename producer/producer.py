"""
Streams simulated vehicle events to Kafka (default) or Kinesis.

    python -m producer.producer --sink kafka --rate-scale 0.2
    python -m producer.producer --sink kinesis --stream traffic-events
    python -m producer.producer --sink files --out ./data/incoming --minutes 30   # offline backfill

Kafka / Kinesis records are keyed by segment_id so all events for one
segment land on the same partition / shard and stay in order.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .simulator import CorridorSimulator, FeedSettings, utcnow

log = logging.getLogger("producer")


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str):
        from kafka import KafkaProducer

        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            key_serializer=lambda k: k.encode(),
            value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode(),
            acks="all",
            linger_ms=50,
            compression_type="gzip",
            retries=5,
        )

    def send(self, events: list[dict | bytes], keys: list[str]) -> None:
        for key, ev in zip(keys, events):
            self.producer.send(self.topic, key=key, value=ev)

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()


class KinesisSink:
    MAX_BATCH = 500  # PutRecords limit

    def __init__(self, stream: str, region: str, endpoint_url: str | None = None):
        import boto3

        self.stream = stream
        self.client = boto3.client("kinesis", region_name=region, endpoint_url=endpoint_url)

    def send(self, events: list[dict | bytes], keys: list[str]) -> None:
        records = [
            {"Data": ev if isinstance(ev, bytes) else json.dumps(ev).encode(), "PartitionKey": key}
            for key, ev in zip(keys, events)
        ]
        for i in range(0, len(records), self.MAX_BATCH):
            batch = records[i:i + self.MAX_BATCH]
            for attempt in range(5):
                resp = self.client.put_records(StreamName=self.stream, Records=batch)
                if resp["FailedRecordCount"] == 0:
                    break
                # retry only the throttled records
                batch = [r for r, res in zip(batch, resp["Records"]) if "ErrorCode" in res]
                time.sleep(0.2 * 2 ** attempt)
            else:
                log.error("dropping %d records after retries", len(batch))

    def close(self) -> None:
        pass


class FileSink:
    """Writes newline-delimited JSON files, one per flush. Used for offline runs and tests."""

    def __init__(self, out_dir: str):
        self.out = Path(out_dir)
        self.out.mkdir(parents=True, exist_ok=True)
        self.n = 0

    def send(self, events: list[dict | bytes], keys: list[str]) -> None:
        if not events:
            return
        path = self.out / f"events_{int(time.time() * 1000)}_{self.n:06d}.json"
        tmp = path.with_suffix(".tmp")
        with open(tmp, "w") as fh:
            for ev in events:
                fh.write((ev.decode() if isinstance(ev, bytes) else json.dumps(ev)) + "\n")
        tmp.rename(path)  # streaming file source must never see a half-written file
        self.n += 1

    def close(self) -> None:
        pass


def build_sink(args):
    if args.sink == "kafka":
        return KafkaSink(args.bootstrap, args.topic)
    if args.sink == "kinesis":
        return KinesisSink(args.stream, args.region, os.getenv("AWS_ENDPOINT_URL"))
    return FileSink(args.out)


def encode(sim: CorridorSimulator, events: list[dict]) -> tuple[list, list[str]]:
    payloads, keys = [], []
    for ev in events:
        keys.append(ev["segment_id"])
        if sim.malformed():
            payloads.append(b'{"event_id": "' + ev["event_id"].encode() + b'", "speed_mph": "fast"')
        else:
            payloads.append(ev)
    return payloads, keys


def main(argv=None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--sink", choices=["kafka", "kinesis", "files"], default="kafka")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "traffic.vehicle-events"))
    p.add_argument("--stream", default=os.getenv("KINESIS_STREAM", "traffic-vehicle-events"))
    p.add_argument("--region", default=os.getenv("AWS_REGION", "us-east-1"))
    p.add_argument("--out", default="./data/incoming")
    p.add_argument("--rate-scale", type=float, default=0.25, help="volume multiplier")
    p.add_argument("--tick", type=float, default=1.0, help="seconds per tick")
    p.add_argument("--minutes", type=int, default=0,
                   help="files sink only: generate this many minutes of history and exit")
    p.add_argument("--incident", metavar="SEGMENT_ID", help="force an incident on this segment at start")
    p.add_argument("--seed", type=int)
    args = p.parse_args(argv)

    sim = CorridorSimulator.from_file(settings=FeedSettings(volume_scale=args.rate_scale), seed=args.seed)
    sink = build_sink(args)

    if args.sink == "files" and args.minutes:
        start = utcnow().replace(second=0, microsecond=0) - timedelta(minutes=args.minutes)
        if args.incident:
            sim.add_incident(args.incident, start + timedelta(minutes=args.minutes // 3), minutes=20)
        batch, total = [], 0
        for ev in sim.simulate(start, args.minutes, args.tick):
            batch.append(ev)
            if len(batch) >= 5000:
                sink.send(*encode(sim, batch))
                total += len(batch)
                batch = []
        sink.send(*encode(sim, batch))
        log.info("wrote %d events covering %d minutes to %s", total + len(batch), args.minutes, args.out)
        return

    if args.incident:
        sim.add_incident(args.incident, utcnow() + timedelta(seconds=30), minutes=20)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    sent, last_log = 0, time.monotonic()
    while running:
        t0 = time.monotonic()
        events = sim.tick(datetime.now(timezone.utc), args.tick)
        sink.send(*encode(sim, events))
        sent += len(events)
        if time.monotonic() - last_log > 10:
            log.info("sent %d events (%d active incidents)", sent,
                     sum(1 for i in sim.incidents if i.factor(utcnow()) < 1))
            last_log = time.monotonic()
        time.sleep(max(0.0, args.tick - (time.monotonic() - t0)))

    sink.close()
    log.info("stopped after %d events", sent)


if __name__ == "__main__":
    main()
