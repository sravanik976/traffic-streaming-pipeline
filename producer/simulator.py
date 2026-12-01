"""
Generates vehicle detection events for a highway corridor: one event per
vehicle passing a segment's detector (and toll gantry, where there is one).

Traffic volume follows a weekday time-of-day profile. Incidents are injected
at random: speeds on the affected segment collapse for a while and recover,
and the upstream segment slows down a bit as the queue backs up.

The feed is deliberately imperfect, like a real one:
  - a share of events arrive late (event time minutes behind wall clock)
  - a share are re-sent (same event_id twice)
  - a few are malformed
"""
from __future__ import annotations

import hashlib
import json
import math
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "config" / "segments.json"

# relative volume by hour of day, weekday
HOURLY_PROFILE = [
    0.18, 0.12, 0.10, 0.10, 0.16, 0.40, 0.78, 1.00, 0.95, 0.75, 0.68, 0.70,
    0.72, 0.72, 0.78, 0.88, 0.98, 1.00, 0.85, 0.62, 0.48, 0.40, 0.32, 0.24,
]


@dataclass
class Incident:
    segment_id: str
    start: datetime
    duration: timedelta
    severity: float  # 0..1, share of free-flow speed that is lost at the peak

    def factor(self, ts: datetime) -> float:
        """Speed multiplier from the incident at time ts (1.0 = no effect)."""
        if ts < self.start or ts > self.start + self.duration:
            return 1.0
        # speeds drop over the first 20%, stay low until 60%, then recover
        progress = (ts - self.start) / self.duration
        if progress < 0.2:
            shape = progress / 0.2
        elif progress < 0.6:
            shape = 1.0
        else:
            shape = (1.0 - progress) / 0.4
        return 1.0 - self.severity * shape


@dataclass
class FeedSettings:
    late_rate: float = 0.03          # share of events delivered late
    max_late_seconds: int = 240
    duplicate_rate: float = 0.005
    malformed_rate: float = 0.001
    incident_rate_per_hour: float = 0.6
    volume_scale: float = 1.0        # 1.0 = realistic volume; lower it for a laptop


@dataclass
class CorridorSimulator:
    config: dict
    settings: FeedSettings = field(default_factory=FeedSettings)
    seed: int | None = None

    def __post_init__(self):
        self.rng = random.Random(self.seed)
        self.segments = self.config["segments"]
        self.by_id = {s["segment_id"]: s for s in self.segments}
        self.classes = self.config["vehicle_classes"]
        self.class_weights = [c["share"] for c in self.classes]
        self.incidents: list[Incident] = []
        self._late_buffer: list[tuple[datetime, dict]] = []

    @classmethod
    def from_file(cls, path: str | Path = DEFAULT_CONFIG, **kw) -> "CorridorSimulator":
        return cls(json.loads(Path(path).read_text()), **kw)

    # --- incidents ---------------------------------------------------------

    def add_incident(self, segment_id: str, start: datetime, minutes: int = 25, severity: float = 0.75) -> Incident:
        inc = Incident(segment_id, start, timedelta(minutes=minutes), severity)
        self.incidents.append(inc)
        return inc

    def _maybe_start_incident(self, now: datetime, tick_seconds: float) -> None:
        p = self.settings.incident_rate_per_hour * tick_seconds / 3600
        if self.rng.random() < p:
            seg = self.rng.choice(self.segments)["segment_id"]
            self.add_incident(seg, now, minutes=self.rng.randint(15, 45), severity=self.rng.uniform(0.55, 0.85))

    def _upstream(self, segment_id: str) -> str | None:
        seg = self.by_id[segment_id]
        same_dir = [s for s in self.segments if s["direction"] == seg["direction"]]
        idx = same_dir.index(seg)
        return same_dir[idx - 1]["segment_id"] if idx > 0 else None

    def speed_factor(self, segment_id: str, ts: datetime) -> float:
        f = 1.0
        for inc in self.incidents:
            if inc.segment_id == segment_id:
                f = min(f, inc.factor(ts))
            elif self._upstream(inc.segment_id) == segment_id:
                # queue spill-back: upstream loses about half as much speed
                f = min(f, 1 - (1 - inc.factor(ts)) * 0.5)
        return f

    # --- events ------------------------------------------------------------

    def _vehicle_event(self, seg: dict, ts: datetime) -> dict:
        vclass = self.rng.choices(self.classes, weights=self.class_weights)[0]
        hour = ts.hour
        # recurring peak-hour slowdown on top of any incident
        peak = 0.82 if HOURLY_PROFILE[hour] > 0.9 else 1.0
        heavy_penalty = 0.92 if vclass["vehicle_class"].startswith("TRUCK") or vclass["vehicle_class"] == "BUS" else 1.0
        mean = seg["free_flow_mph"] * peak * heavy_penalty * self.speed_factor(seg["segment_id"], ts)
        speed = max(2.0, self.rng.gauss(mean, max(2.5, mean * 0.08)))

        plate = f"{self.rng.randint(0, 9_999_999):07d}"
        event = {
            "event_id": str(uuid.UUID(int=self.rng.getrandbits(128))),
            "event_ts": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "sensor_id": f"{seg['segment_id']}-D{self.rng.randint(1, 2)}",
            "segment_id": seg["segment_id"],
            "corridor": self.config.get("corridor", "UNKNOWN"),
            "direction": seg["direction"],
            "lane": self.rng.randint(1, seg["lanes"]),
            "vehicle_class": vclass["vehicle_class"],
            "axle_count": vclass["axles"],
            "speed_mph": round(speed, 1),
            # plate numbers never leave the roadside unit in clear text
            "vehicle_hash": hashlib.sha256(plate.encode()).hexdigest()[:16],
            "toll_plaza": seg["toll_plaza"],
            "toll_amount": vclass["toll"] if seg["toll_plaza"] else None,
            "payment_method": (self.rng.choices(["ETC", "PLATE"], weights=[0.91, 0.09])[0]
                               if seg["toll_plaza"] else None),
        }
        return event

    def tick(self, now: datetime, tick_seconds: float = 1.0) -> list[dict]:
        """All events that should be *delivered* during this tick."""
        self._maybe_start_incident(now, tick_seconds)
        hour_profile = HOURLY_PROFILE[now.hour]
        out: list[dict] = []

        for seg in self.segments:
            vph = seg["base_volume_vph"] * hour_profile * self.settings.volume_scale
            # incidents cut throughput as well as speed
            vph *= 0.5 + 0.5 * self.speed_factor(seg["segment_id"], now)
            n = self._poisson(vph * tick_seconds / 3600)
            for _ in range(n):
                ts = now - timedelta(seconds=self.rng.uniform(0, tick_seconds))
                ev = self._vehicle_event(seg, ts)
                if self.rng.random() < self.settings.late_rate:
                    deliver_at = now + timedelta(seconds=self.rng.uniform(30, self.settings.max_late_seconds))
                    self._late_buffer.append((deliver_at, ev))
                    continue
                out.append(ev)
                if self.rng.random() < self.settings.duplicate_rate:
                    out.append(dict(ev))

        due = [e for t, e in self._late_buffer if t <= now]
        self._late_buffer = [(t, e) for t, e in self._late_buffer if t > now]
        out.extend(due)
        return out

    def malformed(self) -> bool:
        return self.rng.random() < self.settings.malformed_rate

    def _poisson(self, lam: float) -> int:
        if lam <= 0:
            return 0
        if lam > 30:  # normal approximation, keeps it fast at high volume
            return max(0, int(round(self.rng.gauss(lam, math.sqrt(lam)))))
        limit, k, p = math.exp(-lam), 0, 1.0
        while True:
            p *= self.rng.random()
            if p <= limit:
                return k
            k += 1

    def simulate(self, start: datetime, minutes: int, tick_seconds: float = 1.0):
        """Generate a historical window in one go (used for backfills and tests)."""
        now = start
        end = start + timedelta(minutes=minutes)
        while now < end:
            yield from self.tick(now, tick_seconds)
            now += timedelta(seconds=tick_seconds)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)
