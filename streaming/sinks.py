"""foreachBatch writers used by the streaming job."""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import DataFrame

from .transforms import alerts_only

log = logging.getLogger(__name__)

ALERT_TTL_DAYS = 7


def _ddb_value(v):
    if isinstance(v, float):
        return Decimal(str(v))
    if isinstance(v, datetime):
        return v.replace(tzinfo=timezone.utc).isoformat() if v.tzinfo is None else v.isoformat()
    return v


def alert_item(row: dict, batch_id: int) -> dict:
    """
    One item per (segment, window). The key is deterministic, so replaying a
    micro-batch after a failure overwrites the same item instead of creating
    a second alert.
    """
    window_start = _ddb_value(row["window_start"])
    item = {
        "segment_id": row["segment_id"],
        "window_start": window_start,
        "window_end": _ddb_value(row["window_end"]),
        "direction": row.get("direction"),
        "congestion_level": row["congestion_level"],
        "vehicle_count": row["vehicle_count"],
        "avg_speed_mph": row["avg_speed_mph"],
        "p85_speed_mph": row.get("p85_speed_mph"),
        "speed_index": row["speed_index"],
        "flow_vphpl": row.get("flow_vphpl"),
        "free_flow_mph": row.get("free_flow_mph"),
        "spark_batch_id": batch_id,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "expires_at": int(time.time()) + ALERT_TTL_DAYS * 86400,
    }
    return {k: _ddb_value(v) for k, v in item.items() if v is not None}


class DynamoDBAlertWriter:
    def __init__(self, table_name: str, region: str | None = None, endpoint_url: str | None = None):
        self.table_name = table_name
        self.region = region or os.getenv("AWS_REGION", "us-east-1")
        self.endpoint_url = endpoint_url or os.getenv("AWS_ENDPOINT_URL")

    def _table(self):
        import boto3

        ddb = boto3.resource("dynamodb", region_name=self.region, endpoint_url=self.endpoint_url)
        return ddb.Table(self.table_name)

    def write_rows(self, rows: list[dict], batch_id: int) -> int:
        if not rows:
            return 0
        table = self._table()
        # batch_writer chunks into 25-item requests and retries unprocessed items
        with table.batch_writer(overwrite_by_pkeys=["segment_id", "window_start"]) as bw:
            for r in rows:
                bw.put_item(Item=alert_item(r, batch_id))
        return len(rows)

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        # alerts are a handful of rows per batch, so collecting to the driver is fine
        rows = [r.asDict() for r in alerts_only(batch_df).collect()]
        n = self.write_rows(rows, batch_id)
        if n:
            log.info("batch %s: wrote %d alert(s) to %s", batch_id, n, self.table_name)


class ConsoleAlertWriter:
    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        alerts = alerts_only(batch_df)
        if not alerts.isEmpty():
            print(f"--- batch {batch_id} alerts ---")
            alerts.select("segment_id", "window_start", "vehicle_count", "avg_speed_mph",
                          "speed_index", "congestion_level").orderBy("segment_id", "window_start").show(50, False)
