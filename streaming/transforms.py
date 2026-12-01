"""
Transformations shared by the streaming job and the tests. Everything here
works on both batch and streaming DataFrames.
"""
from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schemas import SEGMENT, VEHICLE_EVENT

HEAVY_CLASSES = ["BUS", "TRUCK_2AX", "TRUCK_3AX", "TRUCK_5AX"]

# speed index = observed avg speed / free-flow speed for the segment
CONGESTION_THRESHOLDS = [
    (0.85, "FREE_FLOW"),
    (0.65, "MODERATE"),
    (0.40, "HEAVY"),
]
ALERT_LEVELS = ("HEAVY", "SEVERE")


def load_segments(spark: SparkSession, path: str | Path) -> DataFrame:
    cfg = json.loads(Path(path).read_text())
    return spark.createDataFrame(cfg["segments"], schema=SEGMENT)


def parse_events(raw: DataFrame, value_col: str = "value") -> tuple[DataFrame, DataFrame]:
    """
    Split raw payloads into parsed events and rejects.
    A record is rejected if it isn't valid JSON or is missing a field we
    can't do anything without (id, timestamp, segment, speed).
    """
    parsed = (
        raw.select(
            F.col(value_col).cast("string").alias("payload"),
            F.from_json(F.col(value_col).cast("string"), VEHICLE_EVENT).alias("e"),
        )
        .select("payload", "e.*")
        .withColumn("event_time", F.to_timestamp("event_ts"))
    )

    valid = (
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("segment_id").isNotNull()
        & F.col("speed_mph").isNotNull()
        & F.col("speed_mph").between(0, 200)
    )

    good = (
        parsed.filter(valid)
        .drop("payload", "event_ts")
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("event_hour", F.hour("event_time"))
        .withColumn("is_heavy_vehicle", F.col("vehicle_class").isin(HEAVY_CLASSES))
    )
    bad = (
        parsed.filter(~valid)
        .select("payload")
        .withColumn("rejected_at", F.current_timestamp())
    )
    return good, bad


def deduplicate(events: DataFrame, watermark: str) -> DataFrame:
    """Drop re-sent events. State for an event_id is kept until the watermark passes it."""
    if not events.isStreaming:
        return events.dropDuplicates(["event_id"])
    return events.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(["event_id"])


def segment_metrics(
    events: DataFrame,
    segments: DataFrame,
    window_duration: str = "5 minutes",
    slide_duration: str = "1 minute",
    watermark: str | None = None,
) -> DataFrame:
    """
    Rolling per-segment traffic metrics. Segment attributes are joined
    before the aggregation (stream-static join, stateless) and carried as
    grouping keys, so nothing has to happen after the stateful step.
    """
    seg = F.broadcast(segments.select("segment_id", "lanes", "free_flow_mph"))
    enriched = events.join(seg, "segment_id", "inner")
    if watermark:
        enriched = enriched.withWatermark("event_time", watermark)

    window_minutes = _minutes(window_duration)

    agg = (
        enriched.groupBy(
            F.window("event_time", window_duration, slide_duration).alias("w"),
            "segment_id",
            "direction",
            "lanes",
            "free_flow_mph",
        )
        .agg(
            F.count("*").alias("vehicle_count"),
            F.round(F.avg("speed_mph"), 1).alias("avg_speed_mph"),
            F.round(F.percentile_approx("speed_mph", 0.85, 1000), 1).alias("p85_speed_mph"),
            F.round(F.min("speed_mph"), 1).alias("min_speed_mph"),
            F.round(F.stddev("speed_mph"), 2).alias("speed_stddev"),
            F.sum(F.col("is_heavy_vehicle").cast("int")).alias("heavy_vehicle_count"),
            F.round(F.sum("toll_amount"), 2).alias("toll_revenue"),
            F.sum((F.col("payment_method") == "PLATE").cast("int")).alias("plate_toll_count"),
        )
    )

    return add_congestion_level(
        agg.select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "*",
        )
        .drop("w")
        .withColumn("window_date", F.to_date("window_start"))
        .withColumn("speed_index", F.round(F.col("avg_speed_mph") / F.col("free_flow_mph"), 3))
        .withColumn(
            "flow_vphpl",  # vehicles per hour per lane, the usual capacity measure
            F.round(F.col("vehicle_count") * (60.0 / window_minutes) / F.col("lanes"), 0).cast("int"),
        )
        .withColumn("heavy_vehicle_pct", F.round(F.col("heavy_vehicle_count") / F.col("vehicle_count"), 3))
    )


def add_congestion_level(df: DataFrame, min_vehicles: int = 5) -> DataFrame:
    level = F.when(F.col("vehicle_count") < min_vehicles, F.lit("INSUFFICIENT_DATA"))
    for threshold, name in CONGESTION_THRESHOLDS:
        level = level.when(F.col("speed_index") >= threshold, F.lit(name))
    return df.withColumn("congestion_level", level.otherwise(F.lit("SEVERE")))


def alerts_only(metrics: DataFrame) -> DataFrame:
    return metrics.filter(F.col("congestion_level").isin(*ALERT_LEVELS))


def _minutes(duration: str) -> float:
    n, unit = duration.split()
    n = float(n)
    if unit.startswith("second"):
        return n / 60
    if unit.startswith("hour"):
        return n * 60
    return n
