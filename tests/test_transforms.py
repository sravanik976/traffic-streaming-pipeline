import json
from datetime import datetime, timedelta

import pytest

from streaming.transforms import (
    add_congestion_level,
    alerts_only,
    deduplicate,
    load_segments,
    parse_events,
    segment_metrics,
)
from producer.simulator import DEFAULT_CONFIG

T0 = datetime(2024, 5, 14, 8, 0, 0)


def event(i, seg="I95-NB-0010", speed=60.0, secs=0, vclass="CAR"):
    return json.dumps({
        "event_id": f"e{i}",
        "event_ts": (T0 + timedelta(seconds=secs)).isoformat() + "Z",
        "segment_id": seg,
        "direction": "NB",
        "lane": 1,
        "vehicle_class": vclass,
        "axle_count": 2,
        "speed_mph": speed,
        "toll_plaza": "PLZ-11",
        "toll_amount": 4.5,
        "payment_method": "ETC",
    })


@pytest.fixture
def segments(spark):
    return load_segments(spark, DEFAULT_CONFIG)


def raw(spark, payloads):
    return spark.createDataFrame([(p,) for p in payloads], ["value"])


def test_parse_splits_good_and_bad(spark):
    good, bad = parse_events(raw(spark, [
        event(1),
        '{"event_id": "x", "speed_mph": "fast"',                 # truncated json
        json.dumps({"event_id": "y", "segment_id": "S"}),       # no timestamp / speed
        event(2, speed=-5),                                     # impossible speed
    ]))
    assert [r.event_id for r in good.collect()] == ["e1"]
    assert bad.count() == 3


def test_dedup_drops_resent_events(spark):
    good, _ = parse_events(raw(spark, [event(1), event(1), event(2, secs=5)]))
    assert deduplicate(good, "10 minutes").count() == 2


def test_metrics_per_window(spark, segments):
    payloads = [event(i, speed=50.0 + i % 3, secs=i * 10) for i in range(20)]
    payloads += [event(100 + i, vclass="TRUCK_5AX", speed=45.0, secs=i * 30) for i in range(4)]
    good, _ = parse_events(raw(spark, payloads))

    m = segment_metrics(good, segments, "5 minutes", "5 minutes").orderBy("window_start").collect()
    first = m[0]
    assert first.segment_id == "I95-NB-0010"
    assert first.window_start == T0
    assert first.vehicle_count == 20 + 4  # 20 cars at 10s spacing span 0..190s, trucks 0..90s
    assert first.heavy_vehicle_count == 4
    assert first.flow_vphpl == round(24 * 12 / 4)  # 4 lanes on this segment
    assert first.congestion_level in {"FREE_FLOW", "MODERATE"}


def test_congestion_levels(spark):
    df = spark.createDataFrame(
        [(30, 0.95), (30, 0.70), (30, 0.50), (30, 0.20), (2, 0.20)],
        ["vehicle_count", "speed_index"],
    )
    levels = [r.congestion_level for r in add_congestion_level(df).collect()]
    assert levels == ["FREE_FLOW", "MODERATE", "HEAVY", "SEVERE", "INSUFFICIENT_DATA"]
    assert alerts_only(add_congestion_level(df)).count() == 2


def test_unknown_segment_is_dropped_from_metrics(spark, segments):
    good, _ = parse_events(raw(spark, [event(1, seg="NOT-A-SEGMENT")]))
    assert segment_metrics(good, segments).count() == 0
