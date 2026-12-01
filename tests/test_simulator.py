from datetime import datetime, timezone
from statistics import mean

from producer.simulator import CorridorSimulator, FeedSettings

START = datetime(2024, 5, 14, 7, 0, tzinfo=timezone.utc)  # weekday AM peak


def sim(**kw):
    settings = FeedSettings(incident_rate_per_hour=0, **kw)
    return CorridorSimulator.from_file(settings=settings, seed=42)


def test_events_have_required_fields():
    events = list(sim().simulate(START, minutes=2))
    assert events
    required = {"event_id", "event_ts", "segment_id", "speed_mph", "vehicle_class", "lane"}
    assert all(required <= e.keys() for e in events)
    assert all(e["event_ts"].endswith("Z") for e in events)


def test_toll_only_charged_at_plazas():
    events = list(sim().simulate(START, minutes=2))
    for e in events:
        if e["toll_plaza"] is None:
            assert e["toll_amount"] is None
        else:
            assert e["toll_amount"] > 0


def test_same_seed_same_output():
    a = [e["event_id"] for e in sim().simulate(START, minutes=1)]
    b = [e["event_id"] for e in sim().simulate(START, minutes=1)]
    assert a == b


def test_incident_slows_segment_and_upstream():
    s = sim(late_rate=0, duplicate_rate=0)
    s.add_incident("I95-NB-0015", START, minutes=20, severity=0.8)
    events = list(s.simulate(START, minutes=12))

    def avg(seg):
        return mean(e["speed_mph"] for e in events if e["segment_id"] == seg)

    incident, upstream, downstream = avg("I95-NB-0015"), avg("I95-NB-0012"), avg("I95-NB-0018")
    assert incident < upstream < downstream


def test_late_events_are_delivered_out_of_order():
    s = sim(late_rate=0.2, duplicate_rate=0)
    events = list(s.simulate(START, minutes=5))
    ts = [e["event_ts"] for e in events]
    assert ts != sorted(ts)


def test_duplicates_reuse_event_id():
    s = sim(duplicate_rate=0.2, late_rate=0)
    ids = [e["event_id"] for e in s.simulate(START, minutes=2)]
    assert len(ids) > len(set(ids))
